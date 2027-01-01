use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant as MonotonicInstant};

use futures_util::future::join_all;
use hubuum_domain::PrincipalIdentity;
use hubuum_storage_core::{
    ApplicationFence, ControlCheckpointCapture, ControlKeyFingerprint, DeletionCheckpointIdentity,
    DeletionControlStorage, ProtectedReceiptExpiry, ProtectedTaskAdmission, ProtectedTaskPurge,
    ReceiptExpiryBatch, ReceiptExpirySelection, StorageTaskKind, TaskActivationOutcome,
    TaskAdmissionTicket, TaskControlCheckpoint, TaskControlRevision, TaskLegacyReceiptBinding,
    TaskLegacyReceiptCandidate, TaskPurgeBudget, TaskPurgeProgress, TaskPurgeScope,
    TaskPurgeSelection, TaskPurgeTicket, TaskQueueStorage, TaskReceiptActivation,
    TaskReceiptBinding, TaskRequestFingerprint, TaskRetentionStorage, TaskSubmissionIdentity,
    TaskSubmissionLookup, TaskSubmissionResolution,
};
use hubuum_task_core::IdempotencyKey;
use serde::Serialize;
use tokio::sync::{Mutex, oneshot};
use tokio::time::{Instant, sleep_until};

mod admission_queue;
mod admission_timing;
use admission_queue::{AdmissionQueue, BatchSelection};
use admission_timing::{GroupClock, GroupSource, TicketObservation, TicketOutcome};

use super::repository::{
    AuthenticatedPayloadCache, CheckpointRepository, CheckpointSession, DurableCheckpoint,
    SessionRequest, repository_busy,
};
use super::task_key::{ReceiptInput, TaskReceiptKey};
use super::{invalid_control, unavailable};
use crate::config::ControlRecoveryOptions;
use crate::errors::ApiError;
use crate::observability::metrics::{
    CheckpointOperation, CheckpointTimer, checkpoint_admission_timeouts,
};
use crate::storage::{StorageContext, StorageHandle, storage_handle};

const MAX_PENDING_ADMISSIONS_PER_PASS: u32 = 8;
const MAX_WAITING_ADMISSIONS_PER_BATCH: usize = 32;
const ADMISSION_COALESCING_WINDOW: Duration = Duration::from_millis(10);
const MAX_PURGE_BATCHES_PER_PASS: u32 = 8;
const MAX_SELECTED_TASKS: u32 = 64;
const DETAIL_BATCH_WINDOW: Duration = Duration::from_secs(3);

#[derive(Clone, Copy, Eq, PartialEq)]
enum SweepSource {
    Worker(Duration),
    Administrator,
}

/// Measure adjacent phases from the instant the repository lock was taken.
/// Round cumulative time so the phases add up to the measured hold.
struct SessionClock {
    acquired: MonotonicInstant,
    elapsed_us: u64,
}

impl SessionClock {
    fn new(session: &CheckpointSession) -> Self {
        Self {
            acquired: session.acquired_at(),
            elapsed_us: 0,
        }
    }

    fn mark(&mut self) -> u64 {
        let elapsed = u64::try_from(self.acquired.elapsed().as_micros()).unwrap_or(u64::MAX);
        let previous = std::mem::replace(&mut self.elapsed_us, elapsed);
        elapsed.saturating_sub(previous)
    }
}

/// A partially filled manifest consumed a whole slot in the recovery authority.
/// Let new detail expirations accumulate before reserving another slot. This
/// process-local hint never authorizes deletion or changes a stored deadline.
#[derive(Default)]
struct DetailBatchSchedule {
    resume_at: Option<Instant>,
}

impl DetailBatchSchedule {
    fn deferred(&self, source: SweepSource, now: Instant) -> bool {
        matches!(source, SweepSource::Worker(_))
            && self.resume_at.is_some_and(|resume| now < resume)
    }

    fn prepared(&mut self, ticket: &TaskPurgeTicket, selection: TaskPurgeSelection, now: Instant) {
        let manifest = ticket.manifest();
        if manifest.scope() == TaskPurgeScope::TaskDetails {
            let capacity = selection.max_tasks().min(selection.budget().max_rows());
            self.resume_at =
                (manifest.tasks().len() < capacity as usize).then(|| now + DETAIL_BATCH_WINDOW);
        }
    }
}

#[derive(Clone, Default)]
pub(crate) struct TaskReceiptService {
    configured: Option<Arc<Configuration>>,
}

struct Configuration {
    directory: PathBuf,
    key_file: PathBuf,
    key: TaskReceiptKey,
    // Coalesce work within this process. The owned repository session supplies
    // cross-process exclusion and survives cancellation during blocking IO.
    publication: Mutex<DetailBatchSchedule>,
    admissions: AdmissionQueue,
    payload_cache: Arc<AuthenticatedPayloadCache>,
}

struct WaitingAdmission {
    storage: StorageHandle,
    ticket: TaskAdmissionTicket,
    result: oneshot::Sender<Result<TaskActivationOutcome, ApiError>>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RetentionPoll {
    Idle,
    Prompt,
    Grouping,
}

impl RetentionPoll {
    pub(crate) fn pause(self, poll_interval: Duration) -> Duration {
        match self {
            Self::Idle => poll_interval,
            Self::Prompt => poll_interval.min(Duration::from_millis(100)),
            // Let light work accumulate between detail selections.
            Self::Grouping => poll_interval.min(Duration::from_millis(300)),
        }
    }

    pub(crate) fn more(self) -> bool {
        self != Self::Idle
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum TaskRetentionSweep {
    Disabled,
    Protected {
        rows: u32,
        bytes: u64,
        next: RetentionPoll,
    },
}

/// The verified publication returned by this exact cleanup operation. The
/// administrator must not reacquire a repository session or combine this proof
/// with a newer, independently unacknowledged database snapshot.
pub(crate) struct TaskRetentionOutcome {
    completion: TaskRetentionCompletion,
}

pub(super) enum TaskRetentionCompletion {
    Disabled,
    Protected {
        rows: u32,
        bytes: u64,
        next: RetentionPoll,
        checkpoint: DurableCheckpoint,
    },
}

impl TaskRetentionOutcome {
    pub(super) fn into_completion(self) -> TaskRetentionCompletion {
        self.completion
    }

    pub(crate) fn progress(&self) -> TaskRetentionSweep {
        match &self.completion {
            TaskRetentionCompletion::Disabled => TaskRetentionSweep::Disabled,
            TaskRetentionCompletion::Protected {
                rows, bytes, next, ..
            } => TaskRetentionSweep::Protected {
                rows: *rows,
                bytes: *bytes,
                next: *next,
            },
        }
    }
}

impl TaskReceiptService {
    pub(crate) async fn configured(options: &ControlRecoveryOptions) -> Result<Self, ApiError> {
        let Some((directory, key_file)) = options.paths()? else {
            return Ok(Self::default());
        };
        let directory = directory.to_owned();
        let key_file = key_file.to_owned();
        let configured = tokio::task::spawn_blocking(move || {
            let repository = CheckpointRepository::open(&directory, &key_file)?;
            Ok::<_, ApiError>(Configuration {
                directory,
                key_file,
                key: repository.task_receipt_key()?,
                publication: Mutex::new(DetailBatchSchedule::default()),
                admissions: AdmissionQueue::default(),
                payload_cache: Arc::new(AuthenticatedPayloadCache::default()),
            })
        })
        .await
        .map_err(|_| unavailable("Task receipt configuration worker failed"))??;
        Ok(Self {
            configured: Some(Arc::new(configured)),
        })
    }

    pub(super) async fn status_session(&self) -> Result<CheckpointSession, ApiError> {
        wait_for_session(self.configuration()?, SessionRequest::Status)
            .await?
            .ok_or_else(repository_busy)
    }

    pub(crate) fn is_configured(&self) -> bool {
        self.configured.is_some()
    }

    pub(crate) fn track_reservation(&self) -> Option<impl Drop + '_> {
        self.configured
            .as_ref()
            .map(|configuration| configuration.admissions.track_reservation())
    }

    pub(super) async fn sweeps_repository(
        &self,
        context: &impl StorageContext,
        options: &ControlRecoveryOptions,
    ) -> Result<bool, ApiError> {
        let Some(configuration) = &self.configured else {
            return Ok(false);
        };
        if options.paths()?
            != Some((
                configuration.directory.as_path(),
                configuration.key_file.as_path(),
            ))
        {
            return Ok(false);
        }
        let activation = storage_handle(context)
            .read_task_receipt_activation()
            .await?;
        Ok(
            matches!(activation, TaskReceiptActivation::Protected { key_fingerprint }
            if key_fingerprint == configuration.key.fingerprint()?),
        )
    }

    pub(crate) fn key_fingerprint(&self) -> Result<ControlKeyFingerprint, ApiError> {
        self.configuration()?.key.fingerprint()
    }

    pub(crate) fn protected_legacy_binding(
        &self,
        candidate: &TaskLegacyReceiptCandidate,
    ) -> Result<TaskLegacyReceiptBinding, ApiError> {
        let raw = candidate.task().idempotency_key().ok_or_else(|| {
            unavailable("Legacy task candidate lacks its original idempotency key")
        })?;
        let key = IdempotencyKey::new(raw)
            .map_err(|_| unavailable("Legacy task candidate has an invalid idempotency key"))?;
        Ok(TaskLegacyReceiptBinding::new(
            candidate.identity(),
            TaskSubmissionIdentity::new(
                candidate.principal(),
                self.configuration()?
                    .key
                    .protected_key(candidate.principal(), &key)?,
            ),
            crate::services::tasks::legacy_task_fingerprint(self, candidate.task())?,
        ))
    }

    fn configuration(&self) -> Result<&Arc<Configuration>, ApiError> {
        self.configured.as_ref().ok_or_else(|| {
            unavailable(
                "Protected task admission requires the configured independent control repository",
            )
        })
    }

    fn validate_activation(&self, activation: &TaskReceiptActivation) -> Result<(), ApiError> {
        if let Some(expected) = activation.key_fingerprint()
            && expected != &self.key_fingerprint()?
        {
            return Err(unavailable(
                "Task control key does not match protected receipt authority",
            ));
        }
        Ok(())
    }

    pub(crate) fn prepare_submission(
        &self,
        principal: PrincipalIdentity,
        key: &IdempotencyKey,
        kind: StorageTaskKind,
        operation: &str,
        original: impl ReceiptInput,
        legacy_digest: Option<&str>,
    ) -> Result<Option<TaskReceiptBinding>, ApiError> {
        self.configured
            .as_ref()
            .map(|configuration| {
                configuration
                    .key
                    .binding(principal, key, kind, operation, original, legacy_digest)
            })
            .transpose()
    }

    pub(crate) fn fingerprint<T: Serialize + ?Sized>(
        &self,
        kind: StorageTaskKind,
        operation: &str,
        original: &T,
    ) -> Result<TaskRequestFingerprint, ApiError> {
        self.configuration()?
            .key
            .request_fingerprint(kind, operation, original)
    }

    pub(crate) fn legacy_fingerprint(
        &self,
        kind: StorageTaskKind,
        digest: &str,
    ) -> Result<TaskRequestFingerprint, ApiError> {
        self.configuration()?.key.legacy_fingerprint(kind, digest)
    }

    pub(crate) async fn resolve_submission(
        &self,
        context: &impl StorageContext,
        lookup: TaskSubmissionLookup,
    ) -> Result<TaskSubmissionResolution, ApiError> {
        let storage = storage_handle(context);
        // A different key must never select a different namespace and look like
        // a fresh submission. Storage rechecks activation atomically on create.
        self.validate_activation(&storage.read_task_receipt_activation().await?)?;
        let result = storage.lookup_task_submission(lookup.clone()).await?;
        if !matches!(
            result,
            TaskSubmissionResolution::ExpiryProtectionRequired(_)
        ) {
            return Ok(result);
        }
        let configuration = self.configuration()?;
        let wait = CheckpointTimer::start(CheckpointOperation::CoalescingWait);
        let _coalescing = configuration.publication.lock().await;
        wait.finish(true);
        let session = open_session(configuration).await?;
        let (expiry, _) = select_expiry(context).await?;
        let _session = match expiry {
            Some(batch) => expire_batch(context, session, batch).await?,
            None => session,
        };
        // Pending protection is intentionally returned to the application for
        // current receipt authorization before it may help activate the task.
        Ok(storage.lookup_task_submission(lookup).await?)
    }

    pub(crate) async fn protect_admission(
        &self,
        context: &impl StorageContext,
        ticket: TaskAdmissionTicket,
    ) -> Result<TaskActivationOutcome, ApiError> {
        let configuration = self.configuration()?;
        let storage = storage_handle(context);
        self.validate_activation(&storage.read_task_receipt_activation().await?)?;
        let (result, mut received) = oneshot::channel();
        configuration
            .admissions
            .enqueue(WaitingAdmission {
                storage,
                ticket,
                result,
            })
            .await;
        let wait = CheckpointTimer::start(CheckpointOperation::CoalescingWait);
        loop {
            tokio::select! {
                biased;
                result = &mut received => {
                    let result = result.unwrap_or_else(|_| Err(unavailable(
                        "Task admission protection was interrupted; retry the same submission",
                    )));
                    wait.finish(result.is_ok());
                    return result;
                }
                _coalescing = configuration.publication.lock() => {
                    protect_waiting_admissions(configuration).await;
                }
            }
        }
    }

    pub(crate) async fn sweep_task_retention(
        &self,
        context: &impl StorageContext,
    ) -> Result<TaskRetentionOutcome, ApiError> {
        self.try_sweep_with_checkpoint(context, SweepSource::Administrator)
            .await?
            .ok_or_else(repository_busy)
    }

    /// None means publication is busy or a peer just finished a sweep.
    /// Neither deferral mutates retention state or acknowledges work.
    pub(crate) async fn try_sweep_task_retention(
        &self,
        context: &impl StorageContext,
        poll_interval: Duration,
    ) -> Result<Option<TaskRetentionSweep>, ApiError> {
        Ok(self
            .try_sweep_with_checkpoint(context, SweepSource::Worker(poll_interval))
            .await?
            .map(|outcome| outcome.progress()))
    }

    async fn try_sweep_with_checkpoint(
        &self,
        context: &impl StorageContext,
        source: SweepSource,
    ) -> Result<Option<TaskRetentionOutcome>, ApiError> {
        let storage = storage_handle(context);
        let activation = storage.read_task_receipt_activation().await?;
        if matches!(activation, TaskReceiptActivation::Disabled) {
            return Ok(Some(TaskRetentionOutcome {
                completion: TaskRetentionCompletion::Disabled,
            }));
        }
        self.validate_activation(&activation)?;
        let configuration = self.configuration()?;
        if !matches!(activation, TaskReceiptActivation::Protected { .. }) {
            return Err(unavailable(
                "Task receipt backfill must finish before retention runs",
            ));
        }
        let wait = CheckpointTimer::start(CheckpointOperation::CoalescingWait);
        let mut schedule = configuration.publication.lock().await;
        wait.finish(true);
        let request = match source {
            SweepSource::Administrator => SessionRequest::Publisher,
            SweepSource::Worker(interval) => {
                SessionRequest::WorkerSweep(RetentionPoll::Prompt.pause(interval))
            }
        };
        let (request, Some(session)) = try_requested_session(configuration, request).await? else {
            return Ok(None);
        };
        let mut clock = SessionClock::new(&session);
        let open_us = clock.mark();
        // Freeze the two bounded selections before the initial capture. New
        // arrivals need not force another full snapshot of the same authority.
        // Both selections are read-only. A lost acknowledgement must still be
        // repaired before either selection can change primary state.
        let pending_admissions = storage
            .list_pending_task_admissions(MAX_PENDING_ADMISSIONS_PER_PASS)
            .await?;
        let (expiry, selection) = select_expiry(context).await?;
        let caught_up = pending_admissions.is_empty()
            && expiry.as_ref().is_none_or(|batch| {
                batch.receipts().len() + batch.reservations().len() < selection.limit() as usize
            });
        let admissions = pending_admissions.len();
        let expirations = expiry.as_ref().map_or(0, |batch| {
            batch.receipts().len() + batch.reservations().len()
        });
        let select_us = clock.mark();
        let mut session = publish_current(context, session).await?;
        let initial_us = clock.mark();
        let activated = activate_pending(context, &session, pending_admissions).await?;
        let activate_us = clock.mark();
        // Preparation records intents only. The post-expiry publication can
        // protect those tickets as it acknowledges the exact retired receipts.
        // Defer any preparation error so it cannot starve receipt expiry.
        let purges = prepare_purges(&storage, source, &mut schedule).await;
        let prepare_us = clock.mark();
        let expired = expiry.is_some();
        if let Some(batch) = expiry {
            session = expire_batch(context, session, batch).await?;
        }
        let PreparedPurges {
            budget,
            pending,
            deferred_details,
        } = purges?;
        if !expired && !pending.is_empty() {
            session = publish_current(context, session).await?;
        }
        let protect_us = clock.mark();
        let manifests = pending.len();
        let mut rows = 0;
        let mut bytes = 0;
        // Keep polling through a grouping window without sleeping under the
        // lock. Pending manifests, admissions, outputs and receipts still run.
        let mut next = if deferred_details && caught_up && pending.is_empty() {
            RetentionPoll::Grouping
        } else if expired || activated || deferred_details {
            RetentionPoll::Prompt
        } else {
            RetentionPoll::Idle
        };
        let mut completed = Vec::new();
        for ticket in pending {
            if rows == budget.max_rows() || bytes == budget.max_bytes() {
                next = RetentionPoll::Prompt;
                break;
            }
            let remaining =
                TaskPurgeBudget::new(budget.max_rows() - rows, budget.max_bytes() - bytes)
                    .map_err(invalid_control)?;
            require_captured_purge(&session, &ticket)?;
            let protected = ProtectedTaskPurge::new(ticket.clone(), checkpoint_identity(&session)?)
                .map_err(invalid_control)?;
            match storage
                .purge_task_details_batch(protected, remaining)
                .await?
            {
                TaskPurgeProgress::More {
                    rows: removed_rows,
                    bytes: removed_bytes,
                } => {
                    charge_progress(&mut rows, &mut bytes, removed_rows, removed_bytes, budget)?;
                    next = RetentionPoll::Prompt;
                }
                // Persisted attempt ordering rotates blocked manifests behind
                // other candidates. A blocked-only pass uses normal cadence.
                TaskPurgeProgress::Blocked(_) => {}
                TaskPurgeProgress::Removed {
                    revision,
                    rows: removed_rows,
                    bytes: removed_bytes,
                } => {
                    charge_progress(&mut rows, &mut bytes, removed_rows, removed_bytes, budget)?;
                    completed.push((ticket, revision));
                    next = RetentionPoll::Prompt;
                }
            }
        }
        let purge_us = clock.mark();
        let removed = completed.len();
        if !completed.is_empty() {
            // No completion is acknowledged until this publication covers every
            // exact removal. A crash beforehand is repaired by the next pass's
            // initial publication; the independently protected intents remain.
            session = publish_current(context, session).await?;
            for (ticket, revision) in completed {
                require_purge_completion(&session, &ticket, revision)?;
            }
        }
        // Mark only fully protected passes, after all required read-backs.
        // Keep filesystem work and lock ownership together on cancellation.
        // Stop the clock on the thread that closes LOCK, before waking the caller.
        let mut finish = move |checkpoint| (checkpoint, clock.mark(), clock.elapsed_us);
        let (checkpoint, complete_us, hold_us) = match request {
            SessionRequest::WorkerSweep(pause) if !pause.is_zero() => {
                tokio::task::spawn_blocking(move || finish(session.finish_worker_sweep()))
                    .await
                    .map_err(|_| unavailable("Task control repository worker failed"))?
            }
            _ => finish(session.into_checkpoint()),
        };
        // Emit only after closing LOCK. Stage durations include blocking I/O,
        // storage calls and scheduling. No task or repository identities.
        if matches!(source, SweepSource::Worker(_)) {
            tracing::debug!(
                target: "hubuum::task_sweep",
                message = "Task retention sweep completed",
                hold_us,
                open_us,
                select_us,
                initial_us,
                activate_us,
                prepare_us,
                protect_us,
                purge_us,
                complete_us,
                admissions,
                expirations,
                manifests,
                removed,
                rows,
                bytes,
            );
        }
        Ok(Some(TaskRetentionOutcome {
            completion: TaskRetentionCompletion::Protected {
                rows,
                bytes,
                next,
                checkpoint,
            },
        }))
    }
}

struct PreparedPurges {
    budget: TaskPurgeBudget,
    pending: Vec<TaskPurgeTicket>,
    deferred_details: bool,
}

async fn prepare_purges(
    storage: &StorageHandle,
    source: SweepSource,
    schedule: &mut DetailBatchSchedule,
) -> Result<PreparedPurges, ApiError> {
    let budget = storage.read_task_retention_policy().await?.cleanup_budget();
    let selection = TaskPurgeSelection::new(MAX_SELECTED_TASKS, budget).map_err(invalid_control)?;
    let existing = storage
        .list_pending_task_purges(MAX_PURGE_BATCHES_PER_PASS)
        .await?;
    // Fill the bounded pass before publishing its intents. Still admit new
    // eligible work behind held manifests, and give output-only work a turn.
    let preparation_limit = MAX_PURGE_BATCHES_PER_PASS
        .saturating_sub(existing.len() as u32)
        .max(2)
        .min(budget.max_rows().max(2));
    let mut deferred_details = false;
    for index in 0..preparation_limit {
        // Details already cover their owned outputs, so try them first.
        let scopes = if index == 1 {
            [TaskPurgeScope::ExpiredOutputs, TaskPurgeScope::TaskDetails]
        } else {
            [TaskPurgeScope::TaskDetails, TaskPurgeScope::ExpiredOutputs]
        };
        let mut prepared = false;
        for scope in scopes {
            let ticket = match scope {
                TaskPurgeScope::TaskDetails => {
                    if schedule.deferred(source, Instant::now()) {
                        deferred_details = true;
                        continue;
                    }
                    storage.prepare_task_details_purge(selection).await?
                }
                TaskPurgeScope::ExpiredOutputs => {
                    storage.prepare_expired_task_outputs(selection).await?
                }
            };
            if let Some(ticket) = ticket {
                schedule.prepared(&ticket, selection, Instant::now());
                prepared = true;
                break;
            }
        }
        if !prepared {
            break;
        }
    }
    let pending = storage
        .list_pending_task_purges(MAX_PURGE_BATCHES_PER_PASS)
        .await?;
    Ok(PreparedPurges {
        budget,
        pending,
        deferred_details,
    })
}

/// Share a freshly verified, exclusively held repository session, never a
/// cached activation proof. Each ticket still crosses its own storage CAS with
/// a current application fence. Release publication ownership between bounded
/// batches so retention and recovery can make progress.
async fn protect_waiting_admissions(configuration: &Arc<Configuration>) {
    let waiting = configuration.admissions.len().await;
    if waiting == 0 {
        return;
    }
    // Concurrent requests still finish their database reservations separately.
    // Give those arrivals a bounded chance to join before taking the independent
    // publication lock; otherwise a fast first request publishes a tiny group.
    // The absolute ticket deadlines and the maximum group size remain unchanged.
    let gather = CheckpointTimer::start(CheckpointOperation::AdmissionGather);
    configuration.admissions.gather(waiting).await;
    gather.finish(true);
    // Include requests that arrive while another process owns publication or
    // while this session verifies its checkpoint. Selecting first strands those
    // waiters in another session even when the capture already includes them.
    let wait_started = Instant::now();
    let acquisition = CheckpointTimer::start(CheckpointOperation::AdmissionSession);
    let session = wait_for_session(configuration, SessionRequest::Publisher).await;
    acquisition.finish(matches!(session, Ok(Some(_))));
    let session = match session {
        Ok(Some(session)) => session,
        Ok(None) => {
            let expired = configuration
                .admissions
                .take_batch(BatchSelection::TimedOut { wait_started })
                .await;
            checkpoint_admission_timeouts(refuse_admissions(expired, repository_busy()));
            return;
        }
        Err(error) => {
            let batch = configuration
                .admissions
                .take_batch(BatchSelection::Waiting)
                .await;
            refuse_admissions(batch, error);
            return;
        }
    };
    let mut clock = SessionClock::new(&session);
    let open_us = clock.mark();
    // Select once. Neither phase may add arrivals or reset the session's
    // ticket budget while other processes wait for the repository.
    let mut batch = configuration
        .admissions
        .take_batch(BatchSelection::Waiting)
        .await;
    let Some(first) = batch.first() else {
        return;
    };
    let storage = first.storage.clone();
    let selected = batch.len();
    let covered = batch
        .iter()
        .take_while(|admission| admission_is_captured(&session, &admission.ticket))
        .count();
    let select_us = clock.mark();
    if covered > 0 {
        // Another publisher already captured the queue prefix. Deliver those
        // results even if publishing the remaining reservations later fails.
        let mut remaining = batch.split_off(covered);
        activate_waiting(&storage, &session, batch, GroupSource::Covered).await;
        remaining.retain(|admission| !admission.result.is_closed());
        batch = remaining;
    }
    let covered_us = clock.mark();
    let published = batch.len();
    let mut capture_us = 0;
    let mut publish_us = 0;
    let mut published_us = 0;
    let session = if batch.is_empty() {
        session
    } else {
        let publication = CheckpointTimer::start(CheckpointOperation::AdmissionPublish);
        let result = async {
            let capture = storage.capture_control_checkpoint().await?;
            capture_us = clock.mark();
            publish_captured(session, capture).await
        }
        .await;
        publication.finish(result.is_ok());
        let session = match result {
            Ok(session) => session,
            Err(error) => {
                refuse_admissions(batch, error);
                return;
            }
        };
        publish_us = clock.mark();
        activate_waiting(&storage, &session, batch, GroupSource::Published).await;
        published_us = clock.mark();
        session
    };
    drop(session);
    let close_us = clock.mark();
    tracing::debug!(
        target: "hubuum::task_admission",
        message = "Task admission session completed",
        hold_us = clock.elapsed_us,
        open_us, select_us, covered_us, capture_us, publish_us, published_us, close_us,
        selected, covered, published,
    );
}

async fn activate_waiting(
    storage: &StorageHandle,
    session: &CheckpointSession,
    batch: Vec<WaitingAdmission>,
    source: GroupSource,
) {
    let activation = CheckpointTimer::start(CheckpointOperation::AdmissionActivate);
    let started = tracing::event_enabled!(target: "hubuum::task_admission", tracing::Level::DEBUG)
        .then(MonotonicInstant::now);
    let group = match AdmissionGroup::new(storage, session).await {
        Ok(group) => group,
        Err(error) => {
            refuse_admissions(batch, error);
            return;
        }
    };
    // Every waiter keeps its own transaction and result. Cancellation drops
    // the senders and leaves durable pending admissions recoverable.
    let dispatch = started.map(GroupClock::at_dispatch);
    let outcomes = join_all(batch.into_iter().map(|admission| {
        let group = &group;
        async move {
            let timing = dispatch.map(|group| (group, MonotonicInstant::now()));
            let result = group.activate(admission.ticket).await;
            let observation = TicketObservation::complete(&result, timing);
            let _ = admission.result.send(result);
            observation
        }
    }))
    .await;
    activation.finish(
        outcomes
            .iter()
            .all(|ticket| ticket.outcome != TicketOutcome::Failed),
    );
    if let Some(dispatch) = dispatch {
        dispatch.report(source, &outcomes);
    }
}

fn refuse_admissions(batch: Vec<WaitingAdmission>, error: ApiError) -> u64 {
    let mut refused = 0;
    for admission in batch {
        if admission.result.send(Err(error.clone())).is_ok() {
            refused += 1;
        }
    }
    refused
}

fn admission_is_captured(session: &CheckpointSession, ticket: &TaskAdmissionTicket) -> bool {
    session
        .checkpoint()
        .task_control()
        .and_then(|control| control.receipt(ticket.receipt().submission()))
        .is_some_and(|receipt| receipt.ticket() == ticket)
}

/// A single checkpoint and application fence for one same-storage group.
/// Borrow the session through every activation. Each adapter still compares
/// the fence and exact ticket inside its own activation transaction.
struct AdmissionGroup<'a> {
    storage: &'a StorageHandle,
    session: &'a CheckpointSession,
    checkpoint: TaskControlCheckpoint,
    fence: ApplicationFence,
}

impl<'a> AdmissionGroup<'a> {
    async fn new(
        storage: &'a StorageHandle,
        session: &'a CheckpointSession,
    ) -> Result<Self, ApiError> {
        Ok(Self {
            storage,
            session,
            checkpoint: checkpoint_identity(session)?,
            fence: storage.read_application_control().await?.fence(),
        })
    }

    async fn activate(
        &self,
        ticket: TaskAdmissionTicket,
    ) -> Result<TaskActivationOutcome, ApiError> {
        if !admission_is_captured(self.session, &ticket) {
            return Err(unavailable(
                "Task admission generation changed before protection",
            ));
        }
        let protected = ProtectedTaskAdmission::new(ticket, self.checkpoint.clone(), self.fence)
            .map_err(invalid_control)?;
        Ok(self.storage.activate_task_submission(protected).await?)
    }
}

async fn activate_pending(
    context: &impl StorageContext,
    session: &CheckpointSession,
    pending: Vec<TaskAdmissionTicket>,
) -> Result<bool, ApiError> {
    // Deadline-expired admissions are excluded by the adapters and settled by
    // the worker's preceding bounded lease recovery. Remaining tickets retain
    // their original admission provenance; this helper cannot invent it.
    if pending.is_empty() {
        return Ok(false);
    }
    let storage = storage_handle(context);
    let group = AdmissionGroup::new(&storage, session).await?;
    let mut activated = false;
    for ticket in pending {
        match group.activate(ticket).await {
            Ok(TaskActivationOutcome::Activated(_)) => activated = true,
            Ok(
                TaskActivationOutcome::AlreadyActive(_) | TaskActivationOutcome::DetailsExpired(_),
            ) => {}
            // A cancellation or deadline can win after selection. The next
            // recovery/expiry pass settles that original generation.
            Err(ApiError::Conflict(_)) => {}
            Err(error) => return Err(error),
        }
    }
    Ok(activated)
}

fn require_captured_purge(
    session: &CheckpointSession,
    ticket: &TaskPurgeTicket,
) -> Result<(), ApiError> {
    if !session.checkpoint().task_control().is_some_and(|control| {
        control
            .purge_batches()
            .get(&ticket.manifest().id())
            .is_some_and(|batch| batch.ticket() == ticket)
    }) {
        return Err(unavailable(
            "Independent checkpoint does not contain the exact purge manifest",
        ));
    }
    Ok(())
}

fn require_purge_completion(
    session: &CheckpointSession,
    ticket: &TaskPurgeTicket,
    revision: TaskControlRevision,
) -> Result<(), ApiError> {
    require_captured_purge(session, ticket)?;
    if !session.checkpoint().task_control().is_some_and(|control| {
        control.revision() >= revision
            && control
                .purge_batches()
                .get(&ticket.manifest().id())
                .is_some_and(|batch| batch.removed().is_some())
    }) {
        return Err(unavailable(
            "Independent checkpoint does not acknowledge exact purge completion",
        ));
    }
    Ok(())
}

fn charge_progress(
    rows: &mut u32,
    bytes: &mut u64,
    removed_rows: u32,
    removed_bytes: u64,
    budget: TaskPurgeBudget,
) -> Result<(), ApiError> {
    *rows = rows
        .checked_add(removed_rows)
        .filter(|value| *value <= budget.max_rows())
        .ok_or_else(|| unavailable("Task cleanup exceeded its row budget"))?;
    *bytes = bytes
        .checked_add(removed_bytes)
        .filter(|value| *value <= budget.max_bytes())
        .ok_or_else(|| unavailable("Task cleanup exceeded its byte budget"))?;
    Ok(())
}

async fn open_session(configuration: &Arc<Configuration>) -> Result<CheckpointSession, ApiError> {
    try_open_session(configuration)
        .await?
        .ok_or_else(repository_busy)
}

async fn wait_for_session(
    configuration: &Arc<Configuration>,
    mut request: SessionRequest,
) -> Result<Option<CheckpointSession>, ApiError> {
    // Contention between replicas must not turn one pending admission into a
    // storm of fully authenticated HTTP retries. Only a busy lock is retried;
    // every attempt still opens and verifies the independent repository.
    let deadline = Instant::now() + Duration::from_secs(1);
    while Instant::now() < deadline {
        let attempt = std::time::Instant::now();
        let session;
        (request, session) = try_requested_session(configuration, request).await?;
        if let Some(session) = session {
            // Measure only the successful attempt of an admission leader.
            // Previous busy attempts and sleeps remain in admission_session.
            if matches!(request, SessionRequest::Publisher) {
                CheckpointOperation::AdmissionOpen.record_success_since(attempt);
            }
            return Ok(Some(session));
        }
        sleep_until(deadline.min(Instant::now() + Duration::from_millis(10))).await;
    }
    Ok(None)
}

async fn try_open_session(
    configuration: &Arc<Configuration>,
) -> Result<Option<CheckpointSession>, ApiError> {
    let (_, session) = try_requested_session(configuration, SessionRequest::Publisher).await?;
    Ok(session)
}

async fn try_requested_session(
    configuration: &Arc<Configuration>,
    mut request: SessionRequest,
) -> Result<(SessionRequest, Option<CheckpointSession>), ApiError> {
    let configuration = Arc::clone(configuration);
    tokio::task::spawn_blocking(move || {
        let repository =
            CheckpointRepository::open(&configuration.directory, &configuration.key_file)?;
        if repository.task_receipt_key()?.fingerprint()? != configuration.key.fingerprint()? {
            return Err(unavailable(
                "Control authentication key changed while waiting for task control",
            ));
        }
        let session = repository
            .with_payload_cache(Arc::clone(&configuration.payload_cache))
            .try_requested_session(&mut request)?;
        Ok((request, session))
    })
    .await
    .map_err(|_| unavailable("Task control repository worker failed"))?
}

fn checkpoint_identity(session: &CheckpointSession) -> Result<TaskControlCheckpoint, ApiError> {
    let control = session
        .checkpoint()
        .task_control()
        .ok_or_else(|| unavailable("Missing protected task authority"))?;
    TaskControlCheckpoint::new(
        control.lineage(),
        control.epoch(),
        control.revision(),
        DeletionCheckpointIdentity::new(session.checkpoint().identity().to_owned())
            .map_err(invalid_control)?,
    )
    .map_err(invalid_control)
}

async fn publish_current(
    context: &impl StorageContext,
    session: CheckpointSession,
) -> Result<CheckpointSession, ApiError> {
    let capture = storage_handle(context).capture_control_checkpoint().await?;
    publish_captured(session, capture).await
}

async fn publish_captured(
    mut session: CheckpointSession,
    capture: ControlCheckpointCapture,
) -> Result<CheckpointSession, ApiError> {
    tokio::task::spawn_blocking(move || {
        session.publish_control(&capture)?;
        Ok(session)
    })
    .await
    .map_err(|_| unavailable("Task checkpoint publication worker failed"))?
}

fn receipt_expiry_is_covered(session: &CheckpointSession, batch: &ReceiptExpiryBatch) -> bool {
    session.checkpoint().task_control().is_some_and(|captured| {
        captured.revision() >= batch.expected_revision()
            && batch.reservations().iter().all(|(key, reservation)| {
                captured.reserved_keys().get(key) == Some(reservation)
                    && reservation.expires_at() <= batch.floor()
            })
            && batch.receipts().iter().all(|reference| {
                captured
                    .receipt(reference.submission())
                    .is_some_and(|receipt| {
                        receipt.reference() == reference
                            && receipt
                                .expires_at()
                                .is_some_and(|expiry| expiry <= batch.floor())
                    })
            })
    })
}

async fn select_expiry(
    context: &impl StorageContext,
) -> Result<(Option<ReceiptExpiryBatch>, ReceiptExpirySelection), ApiError> {
    let storage = storage_handle(context);
    let limit = storage
        .read_task_retention_policy()
        .await?
        .cleanup_budget()
        .max_rows()
        .min(ReceiptExpirySelection::MAX_RECEIPTS);
    let selection = ReceiptExpirySelection::new(limit).map_err(invalid_control)?;
    let batch = storage.select_expired_task_receipts(selection).await?;
    Ok((batch, selection))
}

async fn expire_batch(
    context: &impl StorageContext,
    mut session: CheckpointSession,
    batch: ReceiptExpiryBatch,
) -> Result<CheckpointSession, ApiError> {
    let storage = storage_handle(context);
    // Publish terminal anchors before forgetting their matching fields. A last
    // independent MayExecute record cannot be silently expired by a timestamp.
    // The initial sweep publication can already cover this selection. Reuse
    // it only when its revision and every exact terminal anchor are sufficient.
    // Concurrent settlements or admissions force a fresh authenticated capture.
    if !receipt_expiry_is_covered(&session, &batch) {
        session = publish_current(context, session).await?;
    }
    if !receipt_expiry_is_covered(&session, &batch) {
        return Err(unavailable(
            "Independent checkpoint does not protect the selected revision and exact terminal expiry anchors",
        ));
    }
    let revision = storage
        .expire_task_receipts(
            ProtectedReceiptExpiry::new(batch.clone(), checkpoint_identity(&session)?)
                .map_err(invalid_control)?,
        )
        .await?;
    session = publish_current(context, session).await?;
    if !session.checkpoint().task_control().is_some_and(|control| {
        control.revision() >= revision
            && control.receipt_expiry_floor() >= batch.floor()
            && batch.reservations().iter().all(|(key, reservation)| {
                control
                    .reserved_keys()
                    .get(key)
                    .is_none_or(|current| current.generation() != reservation.generation())
            })
            && batch.receipts().iter().all(|reference| {
                control
                    .receipt(reference.submission())
                    .is_none_or(|receipt| receipt.reference() != reference)
            })
    }) {
        return Err(unavailable(
            "Independent checkpoint does not acknowledge exact receipt expiry",
        ));
    }
    Ok(session)
}

#[cfg(all(test, unix))]
mod tests;
