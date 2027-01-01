use crate::models::task::task_kind_from_db;
use crate::services::artifacts::TaskPublication;
use hubuum_storage_core::HistoryPublicationKind;
use hubuum_storage_core::artifacts::ArtifactCleanupBatch;
use hubuum_storage_core::{
    StorageBackupBudget, StorageTaskClaimRequest, StorageTaskLeaseDuration, TaskExecutionStorage,
    TaskWorkerId, TaskWorkerKinds,
};
use std::future::Future;
use std::sync::{Mutex, Once, OnceLock};
use std::time::{Duration, Instant};

use actix_rt::time::{Instant as TokioInstant, sleep, sleep_until};
use chrono::Utc;
use rand::random_range;
use tokio::sync::{Notify, oneshot, watch};
use tracing::{Instrument, error, field, info, info_span, warn};

use crate::backups::{BackupSettings, execute_backup_task};
use crate::config::{
    DEFAULT_BACKUP_MAX_CAPTURE_ROWS, DEFAULT_BACKUP_MAX_OUTPUT_BYTES,
    DEFAULT_BACKUP_OUTPUT_RETENTION_HOURS, DEFAULT_EXPORT_OUTPUT_CLEANUP_INTERVAL_SECONDS,
    DEFAULT_TASK_HEARTBEAT_SECONDS, DEFAULT_TASK_LEASE_SECONDS, DEFAULT_TASK_POLL_INTERVAL_MS,
    DEFAULT_TASK_RECOVERY_INTERVAL_SECONDS, get_config,
};
use crate::errors::ApiError;
use crate::lifecycle::{ShutdownSignal, spawn_background_worker};
use crate::models::{NewTaskEventRecord, PrincipalID, TaskKind, TaskStatus};
use crate::observability::{metrics, tracing as telemetry};
use crate::permissions::AppContext;
#[cfg(test)]
use crate::permissions::LocalPermissionBackend;
use crate::restores::{MaintenanceActivityGuard, track_application_completion};
use crate::services::authentication::ExecutionPrincipal;
use crate::services::deletion_recovery::{RetentionPoll, TaskRetentionSweep};
use crate::services::exports::execute_export_task;
use crate::services::tasks::{
    ClaimedTask, claim_next_task, fail_task, purge_expired_backup_outputs,
    purge_expired_export_outputs, recover_expired_task_leases, renew_task_lease,
};
use crate::storage::{
    ExecutionStorage, StorageCallSite, StorageNotification, spawn_storage_notification_listener,
    storage_handle, with_mutation_provenance, with_storage_call_site, with_storage_call_site_send,
    with_storage_execution_scope_send,
};

use super::TaskWorkerSettings;
use super::execution::execute_import_task;
use super::helpers::sanitize_error_for_storage;
use super::remote_call::execute_remote_call_task;
use super::types::WorkerLoopAction;

mod cleanup;

static TASK_WORKER: Once = Once::new();
static TASK_WORKER_LISTENER: Once = Once::new();
static TASK_WORKER_NOTIFY: OnceLock<Notify> = OnceLock::new();
static TASK_RECOVERY_STATE: OnceLock<Mutex<Option<Instant>>> = OnceLock::new();
static TASK_WORKER_SETTINGS: OnceLock<TaskWorkerSettings> = OnceLock::new();

pub fn initialize_task_worker_settings(settings: TaskWorkerSettings) -> Result<(), String> {
    TASK_WORKER_SETTINGS
        .set(settings)
        .map_err(|_| "task worker settings were already initialized".to_string())?;
    metrics::task_worker_config(settings.worker_count(), settings.poll_interval());
    Ok(())
}

fn get_task_worker_notify() -> &'static Notify {
    TASK_WORKER_NOTIFY.get_or_init(Notify::new)
}

fn wake_task_worker_from_storage() {
    get_task_worker_notify().notify_one();
}

fn recovery_state() -> &'static Mutex<Option<Instant>> {
    TASK_RECOVERY_STATE.get_or_init(|| Mutex::new(None))
}

fn task_worker_settings() -> TaskWorkerSettings {
    if let Some(config) = crate::config::runtime::scoped() {
        return config
            .task_worker_settings()
            .expect("validated runtime task settings");
    }
    TASK_WORKER_SETTINGS.get().copied().unwrap_or_else(|| {
        TaskWorkerSettings::builder()
            .worker_count(1)
            .poll_interval(Duration::from_millis(DEFAULT_TASK_POLL_INTERVAL_MS))
            .lease_duration(Duration::from_secs(DEFAULT_TASK_LEASE_SECONDS))
            .heartbeat_interval(Duration::from_secs(DEFAULT_TASK_HEARTBEAT_SECONDS))
            .recovery_interval(Duration::from_secs(DEFAULT_TASK_RECOVERY_INTERVAL_SECONDS))
            .export_output_cleanup_interval(Duration::from_secs(
                DEFAULT_EXPORT_OUTPUT_CLEANUP_INTERVAL_SECONDS,
            ))
            .build()
            .expect("default task worker settings must be valid")
    })
}

fn configured_task_worker_count() -> usize {
    // Worker counts belong to process startup, even inside a runtime policy scope.
    if let Some(settings) = TASK_WORKER_SETTINGS.get() {
        return settings.worker_count();
    }
    // Library fixtures drive their own claims. A lazy worker would poll the
    // shared PostgreSQL queue even when the submitting fixture uses memory.
    if cfg!(test) {
        0
    } else {
        task_worker_settings().worker_count()
    }
}

fn configured_task_poll_interval() -> Duration {
    task_worker_settings().poll_interval()
}

pub(super) fn background_worker_action(result: &Result<bool, ApiError>) -> WorkerLoopAction {
    match result {
        Ok(true) => WorkerLoopAction::Continue,
        Ok(false) => WorkerLoopAction::Sleep,
        Err(err) => {
            error!(message = "Task worker iteration failed", error = %err);
            WorkerLoopAction::Sleep
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WorkerWake {
    Poll,
    Notification,
}

impl WorkerWake {
    // Each process hears the same commit. Only space retries when a
    // notification already woke this slot and the poll found no work.
    // Stagger those retries so peers do not all re-enter capacity together.
    fn retry_delay(self, result: &Result<bool, ApiError>) -> Duration {
        match (self, result) {
            (Self::Notification, Ok(false)) => Duration::from_millis(random_range(25..=75)),
            _ => Duration::ZERO,
        }
    }
}

async fn wait_for_task_worker_wakeup(
    notifications: &Notify,
    changes: &mut watch::Receiver<()>,
    shutdown: &ShutdownSignal,
    poll_interval: Duration,
    retry_delay: Duration,
) -> Option<WorkerWake> {
    let earliest = TokioInstant::now() + retry_delay;
    tokio::select! {
        biased;
        _ = shutdown.requested() => None,
        Ok(()) = changes.changed() => Some(WorkerWake::Poll),
        _ = sleep(poll_interval) => Some(WorkerWake::Poll),
        _ = async {
            // Register immediately so separate notifications can wake separate
            // local slots. A single wake guarantees a retry, even if the queue
            // then goes quiet. More notifications cannot extend the deadline.
            notifications.notified().await;
            if TokioInstant::now() < earliest {
                sleep_until(earliest).await;
            }
        } => Some(WorkerWake::Notification),
    }
}

async fn task_worker_loop(
    context: AppContext,
    poll_interval: Duration,
    backup_settings: BackupSettings,
    shutdown: ShutdownSignal,
) {
    let worker = TaskWorkerId::generate();
    let mut changes = context.backend().subscribe_runtime_settings();
    let mut wake = WorkerWake::Poll;
    loop {
        if shutdown.is_requested() {
            break;
        }
        // Task execution dispatches several large async implementations. Keep
        // that future behind a pointer so the task-local attribution wrapper
        // does not push the worker thread's stack frame over its default size.
        let iteration = Box::pin(process_one_task_with_settings(
            &context,
            worker,
            Some(&shutdown),
            &backup_settings,
        ));
        let result = with_storage_call_site(&context, StorageCallSite::TaskWorker, iteration).await;
        if shutdown.is_requested() {
            break;
        }
        match background_worker_action(&result) {
            WorkerLoopAction::Continue => wake = WorkerWake::Poll,
            WorkerLoopAction::Sleep => {
                let poll_interval = crate::config::runtime::for_storage(context.backend())
                    .map(|config| Duration::from_millis(config.task_poll_interval_ms))
                    .unwrap_or(poll_interval);
                let Some(next) = wait_for_task_worker_wakeup(
                    get_task_worker_notify(),
                    &mut changes,
                    &shutdown,
                    poll_interval,
                    wake.retry_delay(&result),
                )
                .await
                else {
                    break;
                };
                wake = next;
            }
        }
    }
}

fn spawn_task_worker_loop(
    context: AppContext,
    poll_interval: Duration,
    worker_index: usize,
    backup_settings: BackupSettings,
) {
    spawn_background_worker(format!("task-worker-{worker_index}"), move |shutdown| {
        info!(
            message = "Starting task worker loop",
            worker_index = worker_index,
            poll_interval = ?poll_interval
        );
        let system = actix_rt::System::new();
        system.block_on(async move {
            let context = task_worker_context(context);
            task_worker_loop(context, poll_interval, backup_settings, shutdown).await;
        });
    });
}

#[cfg(not(any(test, feature = "integration-test-support")))]
fn task_worker_context(context: AppContext) -> AppContext {
    context
}

/// Async Postgres connections are tied to the runtime that established them.
/// Test cases each own a short-lived Actix runtime, while the background worker
/// thread is process-global. Build the test worker's pool on its own long-lived
/// runtime so it never inherits connections driven by a completed test runtime.
#[cfg(any(test, feature = "integration-test-support"))]
fn task_worker_context(context: AppContext) -> AppContext {
    drop(context);
    crate::tests::background_worker_app_context()
}

fn configured_backup_settings() -> BackupSettings {
    let config = get_config().ok();
    BackupSettings::new(
        config
            .as_ref()
            .map(|value| value.backup_output_retention_hours)
            .unwrap_or(DEFAULT_BACKUP_OUTPUT_RETENTION_HOURS),
        config
            .as_ref()
            .map(|value| value.backup_budget().expect("validated configuration"))
            .unwrap_or_else(|| {
                StorageBackupBudget::new(
                    DEFAULT_BACKUP_MAX_OUTPUT_BYTES,
                    DEFAULT_BACKUP_MAX_CAPTURE_ROWS,
                )
                .expect("valid defaults")
            }),
    )
    .expect("default backup settings are valid")
}

pub fn ensure_task_worker_running_with_settings(
    context: AppContext,
    backup_settings: BackupSettings,
) {
    let worker_count = configured_task_worker_count();
    if worker_count == 0 {
        return;
    }
    let poll_interval = configured_task_poll_interval();
    TASK_WORKER_LISTENER.call_once(|| {
        spawn_storage_notification_listener(
            context.backend().clone(),
            StorageNotification::TaskQueue,
            "task-worker-storage-listener",
            wake_task_worker_from_storage,
        );
    });
    TASK_WORKER.call_once(move || {
        info!(
            message = "Initializing task workers",
            worker_count = worker_count,
            poll_interval = ?poll_interval
        );
        cleanup::spawn(context.clone(), poll_interval);
        for worker_index in 0..worker_count {
            spawn_task_worker_loop(
                context.clone(),
                poll_interval,
                worker_index,
                backup_settings.clone(),
            );
        }
    });
}

pub fn ensure_task_worker_running(context: AppContext) {
    ensure_task_worker_running_with_settings(context, configured_backup_settings());
}

pub fn kick_task_worker(context: AppContext) {
    ensure_task_worker_running(context);
    get_task_worker_notify().notify_one();
}

#[cfg(test)]
pub(super) async fn process_claimed_task_for_test(
    storage: &impl crate::storage::StorageContext,
    task: &ClaimedTask,
) -> Result<(), ApiError> {
    let admin_groupname = get_config()
        .map(|config| config.admin_groupname.clone())
        .unwrap_or_else(|_| "admin".to_string());
    let storage = crate::storage::storage_handle(storage);
    let permissions = std::sync::Arc::new(LocalPermissionBackend::new(
        storage.clone(),
        admin_groupname,
    ));
    let context = AppContext::new(storage, permissions);

    if let Err(error) = process_claimed_task(&context, task, &configured_backup_settings()).await {
        mark_claimed_task_failed(&context, task, &error).await?;
    }
    Ok(())
}

/// Qualification follows production claim, heartbeat, dispatch and finalization.
/// This hook cannot enable the eighth kind in the standard worker loop.
#[cfg(feature = "integration-test-support")]
pub(crate) async fn qualify_history_expiry_iteration(
    context: &AppContext,
) -> Result<bool, ApiError> {
    process_one_task_with_kinds(
        context,
        TaskWorkerId::generate(),
        None,
        &configured_backup_settings(),
        TaskWorkerKinds::new(&[crate::models::TaskKind::HistoryExpiry])
            .expect("qualification kind"),
    )
    .await
}

#[cfg(all(test, feature = "integration-test-support"))]
pub(crate) async fn run_standard_iteration_for_test(
    context: &AppContext,
    worker: TaskWorkerId,
) -> Result<bool, ApiError> {
    process_one_task_with_settings(context, worker, None, &configured_backup_settings()).await
}

async fn process_one_task_with_settings(
    context: &AppContext,
    worker: TaskWorkerId,
    shutdown: Option<&ShutdownSignal>,
    backup_settings: &BackupSettings,
) -> Result<bool, ApiError> {
    process_one_task_with_kinds(
        context,
        worker,
        shutdown,
        backup_settings,
        TaskWorkerKinds::STANDARD,
    )
    .await
}

async fn process_one_task_with_kinds(
    context: &AppContext,
    worker: TaskWorkerId,
    shutdown: Option<&ShutdownSignal>,
    backup_settings: &BackupSettings,
    kinds: TaskWorkerKinds,
) -> Result<bool, ApiError> {
    context
        .backend()
        .applied_runtime_settings()
        .ensure_security_current()?;
    let config = crate::config::runtime::for_storage(context.backend())?;
    let backup_settings = backup_settings.with_runtime(&config)?;
    // Task execution has a large future; keep the policy scope from embedding it
    // in another worker-thread stack frame.
    crate::config::runtime::scope(
        config,
        Box::pin(process_one_task_snapshot(
            context,
            worker,
            shutdown,
            &backup_settings,
            kinds,
        )),
    )
    .await
}

async fn process_one_task_snapshot(
    context: &AppContext,
    worker: TaskWorkerId,
    shutdown: Option<&ShutdownSignal>,
    backup_settings: &BackupSettings,
    kinds: TaskWorkerKinds,
) -> Result<bool, ApiError> {
    let storage = context.backend();
    let _activity = MaintenanceActivityGuard::begin();
    let (permit, maintenance) = storage
        .admit_application_work_with_maintenance()
        .await?
        .into_parts();
    if !maintenance.is_normal() {
        metrics::task_worker_iteration("idle");
        return Ok(false);
    }
    let scope = storage
        .current_execution_scope()
        .with_application_access(permit);
    // Keep dispatch boxed before completion/scope wrappers: its full future
    // exceeds a normal worker stack even when the queue is empty.
    let work = Box::pin(process_admitted_task(
        context,
        worker,
        shutdown,
        backup_settings,
        kinds,
    ));
    storage
        .run_in_scope(scope, track_application_completion(work))
        .await
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum WorkerInterruption {
    Shutdown,
    LeaseLost,
}

async fn process_admitted_task(
    context: &AppContext,
    worker: TaskWorkerId,
    shutdown: Option<&ShutdownSignal>,
    backup_settings: &BackupSettings,
    kinds: TaskWorkerKinds,
) -> Result<bool, ApiError> {
    maybe_recover_expired_task_leases(context, kinds).await?;
    let mut observed = false;
    if kinds.contains(hubuum_storage_core::StorageTaskKind::ArchiveQuery) {
        match crate::services::archive::poll_provider(context).await {
            Ok(worked) => observed = worked,
            Err(error) => warn!(message = "Archive provider observation failed", error = %error),
        }
    }

    let settings = task_worker_settings();
    let claim_started_at = TokioInstant::now();
    let request = StorageTaskClaimRequest::new(
        worker,
        StorageTaskLeaseDuration::from_milliseconds(settings.lease_duration().as_millis() as i64)
            .expect("validated worker lease"),
    )
    .with_kinds(kinds)
    .with_warm_archive_destination(context.history_archive_readers().filesystem_destination());
    let request = if kinds.contains(TaskKind::HistoryExpiry)
        && let Some(source) = context.history_archive_readers().next_migration_source()
    {
        request.with_warm_migration_source(source)
    } else {
        request
    };
    let task = match super::history::retry_control(context.backend(), || {
        claim_next_task(context, request)
    })
    .await
    {
        Ok(task) => task,
        Err(error) => {
            metrics::task_worker_iteration("error");
            return Err(error);
        }
    };

    let Some(task) = task else {
        metrics::task_worker_iteration("idle");
        return Ok(observed);
    };
    metrics::task_worker_iteration("claimed");
    metrics::task_claimed(&task.kind, duration_since(task.created_at));

    let execution_span = info_span!(
        "task.execute",
        otel.kind = "consumer",
        task.kind = task.kind.as_str(),
        task.outcome = field::Empty,
        task.attempt = task.attempt_count,
    );
    telemetry::add_link(&execution_span, task.trace_link.as_ref());
    async {
        info!(
            message = "Task picked up by worker",
            task_id = task.id,
            task_kind = task.kind.as_str(),
            status = task.status.as_str(),
            worker = std::thread::current().name().unwrap_or("task-worker")
        );

        let provenance = task
            .worker_provenance()
            .with_trace_link(telemetry::current_trace_link());
        with_mutation_provenance(context, Some(provenance), async {
            let mut heartbeat = start_task_lease_heartbeat(
                context.backend().clone(),
                &task,
                claim_started_at + settings.lease_duration(),
            );
            let mut interruption = None;
            let stopped = async {
                match shutdown {
                    Some(shutdown) => tokio::select! {
                        biased;
                        _ = shutdown.requested() => interruption = Some(WorkerInterruption::Shutdown),
                        _ = wait_for_lost_task_lease(&mut heartbeat) => interruption = Some(WorkerInterruption::LeaseLost),
                    },
                    None => {
                        wait_for_lost_task_lease(&mut heartbeat).await;
                        interruption = Some(WorkerInterruption::LeaseLost);
                    }
                }
            };
            let result =
                execute_with_control(context, &task, backup_settings, settings, stopped).await;
            let ownership_lost = interruption == Some(WorkerInterruption::LeaseLost);
            let result = match interruption {
                Some(WorkerInterruption::LeaseLost) => Err(ApiError::ServiceUnavailable(
                    "Task execution stopped because its worker lease was lost".into(),
                )),
                Some(WorkerInterruption::Shutdown) => Err(ApiError::ServiceUnavailable(
                    "Task interrupted by graceful server shutdown".into(),
                )),
                None => result,
            };
            let persisted_terminal = super::history::retry_control(
                context.backend(),
                || crate::services::tasks::find_task(context, task.lease().task_id()),
            )
            .await
            .ok()
            .and_then(|task| TaskStatus::from_db(&task.status).ok())
            .filter(|status| status.is_terminal());
            let mut terminal_status = persisted_terminal.or(result.as_ref().ok().copied());
            if persisted_terminal.is_none()
                && matches!(&result, Err(ApiError::TaskStopped(_)))
                && !ownership_lost
            {
                let finished =
                    crate::services::tasks::acknowledge_task_stop(context, &task).await?;
                terminal_status = Some(TaskStatus::from_db(&finished.status)?);
            } else if let Err(err) = &result
                && persisted_terminal.is_none()
                && !ownership_lost
            {
                let finalized = finalize_failure_while_lease_owned(
                    &mut heartbeat,
                    mark_claimed_task_failed(context, &task, err),
                )
                .await?;
                if finalized {
                    let finished = super::history::retry_control(
                        context.backend(),
                        || crate::services::tasks::find_task(context, task.lease().task_id()),
                    )
                    .await?;
                    terminal_status = Some(TaskStatus::from_db(&finished.status)?);
                } else {
                    warn!(
                        message =
                            "Task failure finalization stopped because its worker lease was lost",
                        task_id = task.id,
                    );
                }
            }
            if let Some(heartbeat) = heartbeat {
                heartbeat.stop().await;
            }

            tracing::Span::current().record("task.outcome", task_span_outcome(terminal_status));

            Ok(true)
        })
        .await
    }
    .instrument(execution_span)
    .await
}

#[derive(Debug, Default)]
struct CleanupSchedule {
    last_completed_at: Option<Instant>,
    in_progress: bool,
}

impl CleanupSchedule {
    fn is_due(&self, interval: Duration) -> bool {
        !self.in_progress
            && self
                .last_completed_at
                .is_none_or(|last_run| last_run.elapsed() >= interval)
    }
}

struct CleanupReservation<'a> {
    state: &'a Mutex<CleanupSchedule>,
    finished: bool,
}

impl<'a> CleanupReservation<'a> {
    fn reserve(
        state: &'a Mutex<CleanupSchedule>,
        interval: Duration,
    ) -> Result<Option<Self>, ApiError> {
        let mut schedule = state.lock().map_err(|_| {
            ApiError::InternalServerError("Cleanup state lock poisoned".to_string())
        })?;
        if !schedule.is_due(interval) {
            return Ok(None);
        }
        schedule.in_progress = true;
        Ok(Some(Self {
            state,
            finished: false,
        }))
    }

    fn commit(mut self, more: bool) -> Result<(), ApiError> {
        let mut schedule = self.state.lock().map_err(|_| {
            ApiError::InternalServerError("Cleanup state lock poisoned".to_string())
        })?;
        schedule.last_completed_at = (!more).then(Instant::now);
        schedule.in_progress = false;
        self.finished = true;
        Ok(())
    }
}

impl Drop for CleanupReservation<'_> {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        match self.state.lock() {
            Ok(mut schedule) => schedule.in_progress = false,
            Err(_) => error!(message = "Failed to release poisoned cleanup schedule"),
        }
    }
}

struct TaskLeaseHeartbeat {
    stop: oneshot::Sender<()>,
    handle: tokio::task::JoinHandle<()>,
    lost: oneshot::Receiver<()>,
}

impl TaskLeaseHeartbeat {
    async fn stop(self) {
        let _ = self.stop.send(());
        let _ = self.handle.await;
    }
}

fn start_task_lease_heartbeat(
    storage: crate::storage::StorageHandle,
    task: &ClaimedTask,
    initial_confirmed_expiry: TokioInstant,
) -> Option<TaskLeaseHeartbeat> {
    let settings = task_worker_settings();
    let task_id = task.id;
    let lease = task.lease().clone();
    // The heartbeat runs on a separate runtime, whose task locals do not inherit
    // the claim's captured authority and application incarnation.
    let execution_scope = storage.current_execution_scope();
    Some(spawn_task_lease_monitor(
        task_id,
        settings,
        initial_confirmed_expiry,
        move || {
            let storage = storage.clone();
            let lease = lease.clone();
            let execution_scope = execution_scope.clone();
            async move {
                with_storage_execution_scope_send(
                    &storage,
                    execution_scope,
                    with_storage_call_site_send(
                        &storage,
                        StorageCallSite::TaskLease,
                        renew_task_lease(&storage, lease, settings.lease_duration()),
                    ),
                )
                .await
            }
        },
    ))
}

fn spawn_task_lease_monitor<F, Fut>(
    task_id: i32,
    settings: TaskWorkerSettings,
    initial_confirmed_expiry: TokioInstant,
    renew: F,
) -> TaskLeaseHeartbeat
where
    F: FnMut() -> Fut + Send + 'static,
    Fut: Future<Output = Result<bool, ApiError>> + Send + 'static,
{
    let (stop_tx, mut stop_rx) = oneshot::channel();
    let (lost_tx, lost_rx) = oneshot::channel();
    // Task execution runs on a current-thread Actix runtime and may spend long
    // stretches in synchronous validation or rendering. Drive lease renewal on
    // a dedicated runtime thread so that work cannot starve its own heartbeat.
    let handle = super::control::spawn_lease_monitor(async move {
        let lost = monitor_task_lease(
            task_id,
            settings,
            initial_confirmed_expiry,
            renew,
            &mut stop_rx,
        )
        .await;
        if lost {
            let _ = lost_tx.send(());
        }
    });
    TaskLeaseHeartbeat {
        stop: stop_tx,
        handle,
        lost: lost_rx,
    }
}

async fn monitor_task_lease<F, Fut>(
    task_id: i32,
    settings: TaskWorkerSettings,
    mut confirmed_expiry: TokioInstant,
    mut renew: F,
    stop_rx: &mut oneshot::Receiver<()>,
) -> bool
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<bool, ApiError>>,
{
    let mut next_heartbeat = TokioInstant::now() + settings.heartbeat_interval();
    loop {
        tokio::select! {
            biased;
            _ = &mut *stop_rx => return false,
            _ = sleep_until(confirmed_expiry) => {
                warn!(
                    message = "Task lease renewal deadline expired",
                    task_id,
                );
                return true;
            }
            _ = sleep_until(next_heartbeat) => {
                let renewal_started_at = TokioInstant::now();
                let renewal = renew();
                let result = tokio::select! {
                    biased;
                    _ = &mut *stop_rx => return false,
                    _ = sleep_until(confirmed_expiry) => {
                        warn!(
                            message = "Task lease renewal did not complete before the lease expired",
                            task_id,
                        );
                        return true;
                    }
                    result = renewal => result,
                };
                match result {
                    Ok(true) => {
                        // PostgreSQL extends the lease after this request starts, so anchoring the
                        // new deadline at request start is conservative even if the response is
                        // delayed in transit.
                        confirmed_expiry = renewal_started_at + settings.lease_duration();
                    }
                    Ok(false) => {
                        warn!(
                            message = "Task lease is no longer owned by this worker",
                            task_id,
                        );
                        return true;
                    }
                    Err(error) => {
                        warn!(
                            message = "Failed to renew task worker lease",
                            task_id,
                            error = %error,
                        );
                    }
                }
                next_heartbeat = TokioInstant::now() + settings.heartbeat_interval();
            }
        }
    }
}

async fn wait_for_lost_task_lease(heartbeat: &mut Option<TaskLeaseHeartbeat>) {
    match heartbeat {
        Some(heartbeat) => {
            let _ = (&mut heartbeat.lost).await;
        }
        None => std::future::pending().await,
    }
}

async fn finalize_failure_while_lease_owned<Fut>(
    heartbeat: &mut Option<TaskLeaseHeartbeat>,
    finalization: Fut,
) -> Result<bool, ApiError>
where
    Fut: Future<Output = Result<(), ApiError>>,
{
    tokio::select! {
        biased;
        result = finalization => {
            result?;
            Ok(true)
        }
        _ = wait_for_lost_task_lease(heartbeat) => Ok(false),
    }
}

async fn maybe_recover_expired_task_leases(
    backend: &AppContext,
    kinds: TaskWorkerKinds,
) -> Result<(), ApiError> {
    let recovery_interval = task_worker_settings().recovery_interval();
    let previous_last_run = {
        let mut state = recovery_state().lock().map_err(|_| {
            ApiError::InternalServerError("Task recovery state lock poisoned".to_string())
        })?;
        match *state {
            Some(last_run) if last_run.elapsed() < recovery_interval => return Ok(()),
            previous_last_run => {
                *state = Some(Instant::now());
                previous_last_run
            }
        }
    };

    match recover_expired_task_leases(backend, 100).await {
        Ok(recovered) => {
            if kinds.contains(TaskKind::HistoryExpiry) {
                crate::services::deletion_recovery::history_expiry::recover_pending(backend)
                    .await?;
                crate::services::deletion_recovery::history_expiry::submit_periodic(backend)
                    .await?;
            }
            for task in recovered {
                metrics::task_lease_recovered(&task.kind);
                warn!(
                    message = "Recovered task after worker lease expiry",
                    task_id = task.id,
                    task_kind = task.kind,
                    attempt_count = task.attempt_count,
                    recovery_status = task.status,
                );
            }
            Ok(())
        }
        Err(error) => {
            let mut state = recovery_state().lock().map_err(|_| {
                ApiError::InternalServerError("Task recovery state lock poisoned".to_string())
            })?;
            *state = previous_last_run;
            Err(error)
        }
    }
}

async fn maybe_cleanup_expired_task_outputs(
    backend: &AppContext,
    schedule: &Mutex<CleanupSchedule>,
    artifacts: &Mutex<CleanupSchedule>,
    poll_interval: Duration,
) -> Result<RetentionPoll, ApiError> {
    let cleanup_interval = task_worker_settings().export_output_cleanup_interval();
    cleanup_artifacts_when_due(artifacts, cleanup_interval, async {
        storage_handle(backend)
            .artifact_store()
            .cleanup_batch()
            .await
            .map_err(crate::services::artifacts::error)
    })
    .await?;
    let Some(sweep) = backend
        .task_receipts()
        .try_sweep_task_retention(backend, poll_interval)
        .await?
    else {
        // A deferred sweep says nothing about remaining work. Retry after
        // the bounded publisher pause even if another worker just finished.
        // Independent task claimants never await this maintenance loop.
        return Ok(RetentionPoll::Prompt);
    };
    match sweep {
        TaskRetentionSweep::Disabled => {}
        TaskRetentionSweep::Protected { next, .. } => {
            // Productive passes retry after a bounded publisher pause; idle and
            // blocked-only passes retain the ordinary worker poll interval.
            if next.more() {
                // A maintenance pass can activate protected admissions. Queue
                // claimants have their own wakeup and never await this loop.
                get_task_worker_notify().notify_one();
            }
            return Ok(next);
        }
    }

    let Some(reservation) = CleanupReservation::reserve(schedule, cleanup_interval)? else {
        return Ok(RetentionPoll::Idle);
    };

    metrics::task_output_cleanup_run(metrics::TaskOutputKind::Export);
    let deleted_exports = match purge_expired_export_outputs(backend).await {
        Ok(deleted) => deleted,
        Err(error) => {
            metrics::task_output_cleanup_failed(metrics::TaskOutputKind::Export);
            return Err(error);
        }
    };
    metrics::task_output_cleanup_deleted(metrics::TaskOutputKind::Export, deleted_exports);

    metrics::task_output_cleanup_run(metrics::TaskOutputKind::Backup);
    let deleted_backups = match purge_expired_backup_outputs(backend).await {
        Ok(deleted) => deleted,
        Err(error) => {
            metrics::task_output_cleanup_failed(metrics::TaskOutputKind::Backup);
            return Err(error);
        }
    };
    metrics::task_output_cleanup_deleted(metrics::TaskOutputKind::Backup, deleted_backups);
    metrics::task_output_cleanup_run(metrics::TaskOutputKind::SchemaProfiling);
    match storage_handle(backend)
        .purge_expired_schema_profile_outputs()
        .await
    {
        Ok(count) => {
            metrics::task_output_cleanup_deleted(metrics::TaskOutputKind::SchemaProfiling, count)
        }
        Err(error) => {
            metrics::task_output_cleanup_failed(metrics::TaskOutputKind::SchemaProfiling);
            return Err(error.into());
        }
    }
    reservation.commit(false)?;

    Ok(RetentionPoll::Idle)
}

async fn cleanup_artifacts_when_due(
    state: &Mutex<CleanupSchedule>,
    interval: Duration,
    cleanup: impl Future<Output = Result<ArtifactCleanupBatch, ApiError>>,
) -> Result<(), ApiError> {
    let Some(reservation) = CleanupReservation::reserve(state, interval)? else {
        return Ok(());
    };
    // Drain one bounded batch per worker tick. Once empty, avoid a database
    // acquisition on every idle poll; failures remain eligible for retry.
    if cleanup.await? == ArtifactCleanupBatch::Idle {
        reservation.commit(false)?;
    }
    Ok(())
}

#[cfg(all(test, unix))]
pub(crate) async fn run_task_maintenance_for_test(
    context: AppContext,
    poll_interval: Duration,
    shutdown: ShutdownSignal,
) {
    cleanup::run(context, poll_interval, shutdown).await;
}

#[cfg(all(test, unix))]
pub(crate) async fn cleanup_task_outputs_for_test(backend: &AppContext) -> Result<(), ApiError> {
    let schedule = Mutex::new(CleanupSchedule::default());
    let artifacts = Mutex::new(CleanupSchedule::default());
    maybe_cleanup_expired_task_outputs(backend, &schedule, &artifacts, Duration::ZERO).await?;
    Ok(())
}

fn duration_since(timestamp: chrono::NaiveDateTime) -> Option<Duration> {
    let elapsed = Utc::now()
        .naive_utc()
        .signed_duration_since(timestamp)
        .num_milliseconds();
    (elapsed >= 0).then(|| Duration::from_millis(elapsed as u64))
}

async fn execute_with_control<S: Future<Output = ()>>(
    context: &AppContext,
    task: &ClaimedTask,
    backup_settings: &BackupSettings,
    settings: TaskWorkerSettings,
    stopped: S,
) -> Result<TaskStatus, ApiError> {
    super::control::execute(
        context,
        task,
        settings.execution_limit(task_kind_from_db(&task.kind)?),
        // Keep the dispatch state on the heap before control adds its own
        // admission, cancellation tracking and task-local scope wrappers.
        Box::pin(process_claimed_task(context, task, backup_settings)),
        stopped,
    )
    .await
}

async fn process_claimed_task(
    context: &AppContext,
    task: &ClaimedTask,
    backup_settings: &BackupSettings,
) -> Result<TaskStatus, ApiError> {
    let task_kind = task_kind_from_db(&task.kind)?;
    if task_kind == TaskKind::HistoryExpiry {
        return crate::services::deletion_recovery::history_expiry::execute(context, task).await;
    }
    if task.checkpoint.is_some() && task_kind != TaskKind::ArchiveQuery {
        return Err(ApiError::BadRequest(
            "This worker does not support the task's stored checkpoint".to_string(),
        ));
    }
    if task_kind == TaskKind::SchemaValidation {
        return crate::services::tasks::execute_schema_validation(context, task).await;
    }
    if task_kind == TaskKind::Reindex {
        let completed =
            crate::services::tasks::execute_computed_field_rebuild(context, task).await?;
        return TaskStatus::from_db(&completed.status);
    }
    let kind = match task_kind {
        TaskKind::Export => Some(HistoryPublicationKind::Export),
        TaskKind::Backup => Some(HistoryPublicationKind::Backup),
        _ => None,
    };
    let mut publication = TaskPublication::admit(context.backend(), kind).await?;
    let result = context
        .backend()
        .run_in_scope(
            publication.scope(),
            Box::pin(dispatch_claimed_task(
                context,
                task,
                backup_settings,
                task_kind,
                &mut publication,
            )),
        )
        .await;
    publication.settle(result).await
}

async fn dispatch_claimed_task(
    context: &AppContext,
    task: &ClaimedTask,
    backup_settings: &BackupSettings,
    task_kind: TaskKind,
    publication: &mut TaskPublication,
) -> Result<TaskStatus, ApiError> {
    let submitted_by = task.submitted_by.ok_or_else(|| {
        ApiError::BadRequest(
            "Submitting principal is no longer available for this task".to_string(),
        )
    })?;
    // Reconstruct the submitting token's scope boundary from the snapshot,
    // failing closed on any unknown permission or resource entry. Import,
    // export, and remote-call workers enforce the persisted boundary.
    let snapshot_scope = if task.submitted_token_scoped {
        Some(crate::models::TokenScope::from_snapshot_json(
            &task.submitted_token_scopes,
        )?)
    } else {
        None
    };
    let scopes = snapshot_scope.as_ref();

    info!(
        message = "Dispatching task execution",
        task_id = task.id,
        task_kind = task.kind.as_str(),
        status = task.status.as_str(),
        submitted_by,
        scoped = task.submitted_token_scoped
    );

    if task_kind == TaskKind::ArchiveQuery {
        return Box::pin(crate::services::archive::execute_task(
            context,
            PrincipalID::new(submitted_by)?,
            scopes,
            task,
        ))
        .await;
    }

    let principal = ExecutionPrincipal::resolve(context, submitted_by).await?;
    match task_kind {
        TaskKind::SchemaProfiling => {
            crate::services::schema_profiling::execute(context, task, &principal, scopes).await
        }
        TaskKind::Import => execute_import_task(context, task, &principal, scopes).await,
        TaskKind::Export => {
            execute_export_task(context, task, &principal, scopes, publication).await
        }
        TaskKind::Backup => {
            execute_backup_task(context, task, &principal, backup_settings, publication).await
        }
        TaskKind::RemoteCall => execute_remote_call_task(context, task, &principal, scopes).await,
        TaskKind::Reindex
        | TaskKind::SchemaValidation
        | TaskKind::HistoryExpiry
        | TaskKind::ArchiveQuery => {
            unreachable!("task kind dispatched separately")
        }
    }
}

fn task_span_outcome(terminal_status: Option<TaskStatus>) -> &'static str {
    terminal_status.map(TaskStatus::as_str).unwrap_or("error")
}

#[cfg(test)]
mod worker_future_tests {
    use std::mem::size_of;
    use std::sync::Arc;

    use crate::storage::StorageHandle;

    use super::*;

    fn future_size<F: Future>(_: impl FnOnce() -> F) -> usize {
        size_of::<F>()
    }

    fn execution_future_size<'a, F: Future>(_: impl FnOnce(&'a ClaimedTask) -> F) -> usize {
        size_of::<F>()
    }

    #[test]
    fn submitting_from_a_library_fixture_leaves_its_tasks_for_explicit_workers() {
        let storage = StorageHandle::memory();
        let context = AppContext::new(
            storage.clone(),
            Arc::new(LocalPermissionBackend::new(storage, "admin".into())),
        );
        kick_task_worker(context);
        assert!(!TASK_WORKER.is_completed());
        assert!(!TASK_WORKER_LISTENER.is_completed());
    }

    #[test]
    fn idle_iteration_runs_on_a_standard_worker_stack() {
        let storage = StorageHandle::memory();
        let context = AppContext::new(
            storage.clone(),
            Arc::new(LocalPermissionBackend::new(storage, "admin".into())),
        );
        let settings =
            BackupSettings::new(1, StorageBackupBudget::new(1024 * 1024, 100).unwrap()).unwrap();
        let iteration = future_size(|| {
            process_one_task_with_settings(&context, TaskWorkerId::generate(), None, &settings)
        });
        assert!(
            iteration < 16 * 1024,
            "worker iteration exceeds its future-size budget: {iteration} bytes"
        );
        let execution = execution_future_size(|task| {
            execute_with_control(
                &context,
                task,
                &settings,
                task_worker_settings(),
                std::future::pending(),
            )
        });
        assert!(
            execution < 16 * 1024,
            "controlled execution exceeds its future-size budget: {execution} bytes"
        );
        let claimed = std::thread::Builder::new()
            .name("task-worker-stack-regression".into())
            .stack_size(2 * 1024 * 1024)
            .spawn(move || {
                actix_rt::System::new().block_on(process_one_task_with_settings(
                    &context,
                    TaskWorkerId::generate(),
                    None,
                    &settings,
                ))
            })
            .unwrap()
            .join()
            .unwrap()
            .unwrap();
        assert!(!claimed, "the isolated queue is empty");
    }
}

#[cfg(test)]
mod worker_wakeup_tests {
    use super::{
        ApiError, Duration, Notify, ShutdownSignal, WorkerWake, wait_for_task_worker_wakeup, watch,
    };
    use futures_util::{FutureExt, poll};
    use rstest::rstest;
    use std::pin::pin;
    use tokio::time::timeout;

    const LONG: Duration = Duration::from_secs(30);

    #[rstest]
    #[case(WorkerWake::Poll, Ok(false), 0..=0)]
    #[case(WorkerWake::Notification, Ok(true), 0..=0)]
    #[case(WorkerWake::Notification, Err(ApiError::ServiceUnavailable("error".into())), 0..=0)]
    #[case(WorkerWake::Notification, Ok(false), 25..=75)]
    fn only_an_empty_notified_iteration_spaces_retries(
        #[case] wake: WorkerWake,
        #[case] result: Result<bool, ApiError>,
        #[case] delay_ms: std::ops::RangeInclusive<u128>,
    ) {
        assert!(delay_ms.contains(&wake.retry_delay(&result).as_millis()));
    }

    #[tokio::test]
    async fn a_single_notification_survives_the_retry_delay() {
        let notify = Notify::new();
        let (_sender, mut changes) = watch::channel(());
        let shutdown = ShutdownSignal::new();
        notify.notify_one();
        let wait = wait_for_task_worker_wakeup(
            &notify,
            &mut changes,
            &shutdown,
            LONG,
            Duration::from_millis(20),
        );
        assert_eq!(
            timeout(Duration::from_secs(2), wait).await.unwrap(),
            Some(WorkerWake::Notification)
        );
    }

    #[tokio::test]
    async fn a_delayed_slot_leaves_the_next_notification_for_a_peer() {
        let notify = Notify::new();
        let (sender, mut changes) = watch::channel(());
        let mut peer = sender.subscribe();
        let shutdown = ShutdownSignal::new();
        let mut wait = pin!(wait_for_task_worker_wakeup(
            &notify,
            &mut changes,
            &shutdown,
            LONG,
            LONG
        ));
        let mut peer_wait = pin!(wait_for_task_worker_wakeup(
            &notify,
            &mut peer,
            &shutdown,
            LONG,
            Duration::ZERO,
        ));
        assert!(poll!(wait.as_mut()).is_pending());
        assert!(poll!(peer_wait.as_mut()).is_pending());
        notify.notify_one();
        assert!(poll!(wait.as_mut()).is_pending());
        assert!(poll!(peer_wait.as_mut()).is_pending());
        notify.notify_one();
        assert_eq!(
            peer_wait.now_or_never(),
            Some(Some(WorkerWake::Notification))
        );
    }

    #[rstest]
    #[case(true, None)]
    #[case(false, Some(WorkerWake::Poll))]
    #[tokio::test]
    async fn control_events_interrupt_a_delayed_retry(
        #[case] stop: bool,
        #[case] expected: Option<WorkerWake>,
    ) {
        let notify = Notify::new();
        let (sender, mut changes) = watch::channel(());
        let shutdown = ShutdownSignal::new();
        notify.notify_one();
        let mut wait = pin!(wait_for_task_worker_wakeup(
            &notify,
            &mut changes,
            &shutdown,
            LONG,
            LONG
        ));
        assert!(poll!(wait.as_mut()).is_pending());
        if stop {
            shutdown.request();
        } else {
            sender.send_replace(());
        }
        assert_eq!(wait.now_or_never(), Some(expected));
    }

    #[tokio::test]
    async fn a_short_poll_interval_caps_the_notification_delay() {
        let notify = Notify::new();
        let (_sender, mut changes) = watch::channel(());
        let shutdown = ShutdownSignal::new();
        notify.notify_one();
        let wait = wait_for_task_worker_wakeup(
            &notify,
            &mut changes,
            &shutdown,
            Duration::from_millis(5),
            LONG,
        );
        assert_eq!(
            timeout(Duration::from_secs(2), wait).await.unwrap(),
            Some(WorkerWake::Poll)
        );
    }

    #[tokio::test]
    async fn a_closed_settings_channel_and_no_notification_leave_the_slot_asleep() {
        let notify = Notify::new();
        let (_, mut changes) = watch::channel(());
        let shutdown = ShutdownSignal::new();
        let wait =
            wait_for_task_worker_wakeup(&notify, &mut changes, &shutdown, LONG, Duration::ZERO);
        assert!(wait.now_or_never().is_none());
    }
}

#[cfg(test)]
mod task_span_outcome_tests {
    use std::future::Future;
    use std::mem::size_of;

    use rstest::rstest;

    use super::{
        AppContext, BackupSettings, ShutdownSignal, TaskStatus, TaskWorkerId, TaskWorkerKinds,
        process_one_task_snapshot, task_span_outcome,
    };

    #[test]
    fn task_supervision_future_fits_worker_stack_budget() {
        fn future_size<F: Future>(
            _: impl FnOnce(
                &'static AppContext,
                TaskWorkerId,
                Option<&'static ShutdownSignal>,
                &'static BackupSettings,
                TaskWorkerKinds,
            ) -> F,
        ) -> usize {
            size_of::<F>()
        }

        // Nested cancellation/provenance scopes poll this on a default-size
        // worker stack. Task implementations must not inflate every scope.
        let bytes = future_size(process_one_task_snapshot);
        assert!(
            bytes <= 32 * 1024,
            "task supervision future uses {bytes} bytes"
        );
    }

    #[rstest]
    #[case::succeeded(Some(TaskStatus::Succeeded), "succeeded")]
    #[case::failed(Some(TaskStatus::Failed), "failed")]
    #[case::partially_succeeded(Some(TaskStatus::PartiallySucceeded), "partially_succeeded")]
    #[case::not_persisted(None, "error")]
    fn span_outcome_reports_the_persisted_terminal_status(
        #[case] status: Option<TaskStatus>,
        #[case] expected: &str,
    ) {
        assert_eq!(task_span_outcome(status), expected);
    }
}

pub(super) async fn mark_claimed_task_failed(
    backend: &impl crate::storage::StorageContext,
    task: &ClaimedTask,
    err: &ApiError,
) -> Result<(), ApiError> {
    let summary = sanitize_error_for_storage(err);

    warn!(
        message = "Claimed task failed",
        task_id = task.id,
        task_kind = task.kind.as_str(),
        status = task.status.as_str(),
        error = %err
    );

    fail_task(
        backend,
        task,
        summary.clone(),
        NewTaskEventRecord {
            event_type: "failed".to_string(),
            message: "Task failed".to_string(),
            data: Some(serde_json::json!({ "error": summary })),
        },
    )
    .await?;
    Ok(())
}

#[cfg(test)]
mod checkpoint_tests {
    use std::sync::Arc;

    use hubuum_domain::TaskId;
    use hubuum_storage_core::{
        StorageTask, StorageTaskCheckpoint, StorageTaskClaim, StorageTaskClaimToken,
        StorageTaskControl, StorageTaskKind, StorageTaskLease, StorageTaskStatus,
    };
    use hubuum_storage_memory::MemoryStorage;
    use rstest::rstest;

    use super::*;
    use crate::storage::StorageHandle;

    #[rstest]
    #[case::export(StorageTaskKind::Export)]
    #[case::backup(StorageTaskKind::Backup)]
    #[actix_web::test]
    async fn unsupported_checkpoint_is_rejected_before_normal_execution(
        #[case] kind: StorageTaskKind,
    ) {
        let now = Utc::now();
        let deadline = now + chrono::Duration::minutes(1);
        let id = TaskId::new(1).unwrap();
        let mut control = StorageTaskControl::new(kind);
        control.admit_deadline(deadline);
        let task = StorageTask::builder(id, kind, StorageTaskStatus::Validating, now, now)
            .control(control)
            .checkpoint(Some(
                StorageTaskCheckpoint::try_new(
                    "future.provider",
                    1,
                    serde_json::json!({"secret": "provider checkpoint"}),
                )
                .unwrap(),
            ))
            .started_at(Some(now))
            .lease_expires_at(Some(deadline))
            .attempt_count(2)
            .try_build()
            .unwrap();
        let lease = StorageTaskLease::new(id, StorageTaskClaimToken::new("opaque lease"));
        let task =
            ClaimedTask::from_storage(StorageTaskClaim::try_new(task, lease).unwrap()).unwrap();
        let storage = StorageHandle::from_registered_backend(MemoryStorage::new());
        let permissions = Arc::new(LocalPermissionBackend::new(storage.clone(), "admin".into()));
        let context = AppContext::new(storage, permissions);
        let error = process_claimed_task(&context, &task, &configured_backup_settings())
            .await
            .unwrap_err();
        assert!(
            matches!(error, ApiError::BadRequest(message) if message == "This worker does not support the task's stored checkpoint")
        );
    }
}

#[cfg(test)]
mod cleanup_tests {
    use std::cell::Cell;
    use std::sync::Mutex;
    use std::time::{Duration, Instant};

    use rstest::rstest;

    use super::{
        ArtifactCleanupBatch, CleanupReservation, CleanupSchedule, cleanup_artifacts_when_due,
    };
    use crate::errors::ApiError;

    #[rstest]
    #[case::drained(Some(ArtifactCleanupBatch::Idle), 1)]
    #[case::empty_attempt(Some(ArtifactCleanupBatch::Progress { removed_blocks: 0 }), 2)]
    #[case::more_work(Some(ArtifactCleanupBatch::Progress { removed_blocks: 16 }), 2)]
    #[case::failure(None, 2)]
    #[actix_web::test]
    async fn artifact_cleanup_backs_off_only_after_an_empty_batch(
        #[case] first_batch: Option<ArtifactCleanupBatch>,
        #[case] expected_calls: u32,
    ) {
        let state = Mutex::new(CleanupSchedule::default());
        let calls = Cell::new(0);
        let interval = Duration::from_secs(300);
        let first = cleanup_artifacts_when_due(&state, interval, async {
            calls.set(calls.get() + 1);
            first_batch.ok_or_else(|| ApiError::InternalServerError("cleanup failed".into()))
        })
        .await;
        assert_eq!(first.is_ok(), first_batch.is_some());

        cleanup_artifacts_when_due(&state, interval, async {
            calls.set(calls.get() + 1);
            Ok(ArtifactCleanupBatch::Idle)
        })
        .await
        .unwrap();

        assert_eq!(calls.get(), expected_calls);
    }

    #[rstest]
    #[case::failure(false, false, false)]
    #[case::success(true, false, true)]
    #[case::continuation(true, true, false)]
    fn cleanup_reservation_updates_schedule_only_after_commit(
        #[case] commit: bool,
        #[case] more: bool,
        #[case] expected_scheduled: bool,
    ) {
        let state = Mutex::new(CleanupSchedule::default());
        let reservation = CleanupReservation::reserve(&state, Duration::from_secs(300))
            .expect("cleanup reservation")
            .expect("cleanup is due");
        if commit {
            reservation
                .commit(more)
                .expect("commit cleanup reservation");
        } else {
            drop(reservation);
        }

        let schedule = state.lock().expect("cleanup schedule");
        assert_eq!(
            (schedule.last_completed_at.is_some(), schedule.in_progress),
            (expected_scheduled, false)
        );
    }

    #[rstest]
    #[case::recent(false, Some(Instant::now()))]
    #[case::in_progress(true, None)]
    fn unavailable_cleanup_schedule_is_not_reserved_again(
        #[case] in_progress: bool,
        #[case] last_completed_at: Option<Instant>,
    ) {
        let state = Mutex::new(CleanupSchedule {
            last_completed_at,
            in_progress,
        });

        assert!(
            CleanupReservation::reserve(&state, Duration::from_secs(300))
                .expect("cleanup reservation")
                .is_none()
        );
    }
}

#[cfg(test)]
mod lease_heartbeat_tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use actix_rt::time::timeout;

    use super::*;

    #[test]
    fn lease_diagnostics_do_not_log_claim_tokens() {
        let source = include_str!("worker.rs");
        let direct_token_field = ["claim_", "token = %"].concat();
        let optional_token_field = ["claim_", "token = ?task.lease_token"].concat();

        assert!(!source.contains(&direct_token_field));
        assert!(!source.contains(&optional_token_field));
    }

    fn lease_test_settings(
        lease_duration: Duration,
        heartbeat_interval: Duration,
    ) -> TaskWorkerSettings {
        TaskWorkerSettings::builder()
            .worker_count(1)
            .poll_interval(Duration::from_millis(10))
            .lease_duration(lease_duration)
            .heartbeat_interval(heartbeat_interval)
            .recovery_interval(Duration::from_secs(1))
            .export_output_cleanup_interval(Duration::from_secs(1))
            .build()
            .unwrap()
    }

    #[test]
    fn heartbeat_progresses_while_task_runtime_thread_is_blocked() {
        let renewal_attempts = Arc::new(AtomicUsize::new(0));
        let attempts = renewal_attempts.clone();
        let settings = lease_test_settings(Duration::from_millis(500), Duration::from_millis(10));

        actix_rt::System::new().block_on(async move {
            let heartbeat = spawn_task_lease_monitor(
                1,
                settings,
                TokioInstant::now() + settings.lease_duration(),
                move || {
                    attempts.fetch_add(1, Ordering::Relaxed);
                    async { Ok(true) }
                },
            );

            // This blocks the same current-thread runtime used by task
            // execution. A heartbeat spawned with `tokio::spawn` here cannot
            // make progress until the sleep finishes.
            std::thread::sleep(Duration::from_millis(100));

            assert!(renewal_attempts.load(Ordering::Relaxed) > 0);
            heartbeat.stop().await;
        });
    }

    #[test]
    fn lease_loss_is_detected_while_task_runtime_thread_is_blocked() {
        let settings = lease_test_settings(Duration::from_millis(75), Duration::from_millis(10));

        actix_rt::System::new().block_on(async move {
            let mut heartbeat = spawn_task_lease_monitor(
                1,
                settings,
                TokioInstant::now() + settings.lease_duration(),
                || async {
                    Err(ApiError::DbConnectionError(
                        "database unavailable".to_string(),
                    ))
                },
            );

            std::thread::sleep(Duration::from_millis(150));

            heartbeat
                .lost
                .try_recv()
                .expect("lease loss should be signalled by the dedicated runtime");
            heartbeat.stop().await;
        });
    }

    #[tokio::test]
    async fn heartbeat_stays_running_until_failure_finalization_completes() {
        let stopped = Arc::new(AtomicBool::new(false));
        let stopped_by_handle = stopped.clone();
        let (stop_tx, stop_rx) = oneshot::channel();
        let (_lost_tx, lost_rx) = oneshot::channel();
        let handle = tokio::spawn(async move {
            let _ = stop_rx.await;
            stopped_by_handle.store(true, Ordering::Release);
        });
        let mut heartbeat = Some(TaskLeaseHeartbeat {
            stop: stop_tx,
            handle,
            lost: lost_rx,
        });

        let finalized = finalize_failure_while_lease_owned(&mut heartbeat, async {
            tokio::time::sleep(Duration::from_millis(20)).await;
            assert!(!stopped.load(Ordering::Acquire));
            Ok(())
        })
        .await
        .unwrap();

        assert!(finalized);
        heartbeat.unwrap().stop().await;
        assert!(stopped.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn renewal_errors_signal_loss_at_the_confirmed_expiry() {
        let settings = lease_test_settings(Duration::from_millis(60), Duration::from_millis(10));
        let renewal_attempts = AtomicUsize::new(0);
        let (_stop_tx, mut stop_rx) = oneshot::channel();
        let confirmed_expiry = TokioInstant::now() + settings.lease_duration();

        let lost = timeout(
            Duration::from_millis(250),
            monitor_task_lease(
                1,
                settings,
                confirmed_expiry,
                || {
                    renewal_attempts.fetch_add(1, Ordering::Relaxed);
                    async {
                        Err(ApiError::DbConnectionError(
                            "database unavailable".to_string(),
                        ))
                    }
                },
                &mut stop_rx,
            ),
        )
        .await
        .expect("heartbeat must stop no later than the confirmed lease expiry");

        assert!(lost);
        assert!(renewal_attempts.load(Ordering::Relaxed) > 0);
    }
}

#[cfg(test)]
mod publication_tests;
