//! Gated expiry task execution. Admission and exact removal receipts are
//! independently protected before removal and task completion respectively.
use std::future::Future;
use std::iter::once;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use hubuum_domain::{PrincipalId, PrincipalIdentity};
use hubuum_storage_core::{
    ApplicationFence, HistoryExpiryOrigin, HistoryExpiryTaskAdmission,
    HistoryExpiryTaskAuthorization, HistoryExpiryTaskCheckpoint, HistoryExpiryTaskPayload,
    HistoryExpiryTaskRequest, HistoryExpiryTaskSubmission, HistoryExposureProtection,
    HistoryLifecycleScan, HistoryLifecycleStorage, HistoryPolicyBinding, HistoryPolicyReference,
    HistoryWarmArchiveBinding, HistoryWarmArchiveSubmission, HistoryWarmArchiveTask,
    HistoryWarmMigrationTask, LogicalIdentityStorage, StorageIdentitySubject,
    StorageIdentityTarget, StorageRecordIdentity, StorageTaskCompletionPayload,
    StorageTaskWaitRequest, TaskExecutionStorage,
};
use hubuum_task_core::TaskExecutionContext;

use crate::errors::ApiError;
use crate::extractors::AdminAccess;
use crate::models::{NewTaskEventRecord, TaskResultCounts, TaskStatus};
use crate::permissions::{AppContext, require_unscoped_runtime_admin};
use crate::services::authentication::ExecutionPrincipal;
use crate::services::tasks::{ClaimedTask, TaskStateChange, complete_task};
use crate::storage::storage_handle;

/// Authorization is evaluated before either creation or coalescing. This path
/// requires original OnlineV1 admission just like the executor.
pub(crate) async fn submit_manual(
    context: &AppContext,
    admin: &AdminAccess,
    scan: HistoryLifecycleScan,
) -> Result<HistoryExpiryTaskAdmission, ApiError> {
    let storage = storage_handle(context);
    let (principal, snapshot) = crate::tasks::history::run(&storage, async {
        let principal = super::history_policy::principal(context, admin).await?;
        Ok((principal, storage.capture_history_lifecycle().await?))
    })
    .await?;
    let request = HistoryExpiryTaskSubmission::manual(
        scan,
        ApplicationFence::new(
            snapshot.fence().incarnation(),
            snapshot.fence().deletion_revision().value() as i64,
        )
        .map_err(|error| ApiError::BadRequest(error.to_string()))?,
        PrincipalId::new(admin.user.id)?,
        principal,
    );
    Ok(storage.submit_history_expiry_task(request).await?)
}

pub(crate) async fn submit_manual_archive(
    context: &AppContext,
    admin: &AdminAccess,
    target: StorageRecordIdentity,
) -> Result<HistoryExpiryTaskAdmission, ApiError> {
    let storage = storage_handle(context);
    crate::tasks::history::run(&storage, async {
        let principal = super::history_policy::principal(context, admin).await?;
        let destination = context
            .history_archive_readers()
            .filesystem_destination()
            .ok_or_else(|| {
                ApiError::ServiceUnavailable(
                    "A registered warm archive destination is required".into(),
                )
            })?;
        let request = HistoryWarmArchiveSubmission::manual(
            target,
            destination,
            PrincipalId::new(admin.user.id)?,
            principal,
        );
        Ok(storage.submit_history_warm_archive_task(request).await?)
    })
    .await
}

const PER_PASS: usize = 16;

/// Application-local polling hints only. The adapters still own admission,
/// coalescing, and recovery, including across workers and restarts.
#[derive(Default)]
pub(crate) struct HistoryExpiryRotation {
    preferred_root: AtomicUsize,
    other_roots: AtomicUsize,
    retained_batches: AtomicUsize,
}

impl HistoryExpiryRotation {
    fn policy_pass(&self, count: usize) -> impl Iterator<Item = usize> {
        // Scheduled roots share one outstanding slot by default. Keep the next
        // turn across polls that only coalesce or encounter full capacity, while
        // still checking other scopes if the preferred root is busy.
        let preferred = self.preferred_root.load(Ordering::Relaxed) % count.max(1);
        // Rotate the remaining positions separately so the preferred root
        // neither takes a second turn nor displaces the last item in a pass.
        let others = bounded_pass(count.saturating_sub(1), &self.other_roots, PER_PASS - 1)
            .map(move |index| if index < preferred { index } else { index + 1 });
        once(preferred).take(count).chain(others)
    }
}

/// Bounded round-robin admission over retained expiry policy roots. A newer
/// prospective override does not erase an older closure's governing rule.
/// The shared adapter path coalesces with manual work and retained cleanup.
pub(crate) async fn submit_periodic(context: &AppContext) -> Result<(), ApiError> {
    use std::collections::BTreeMap;
    let storage = storage_handle(context);
    let snapshot = crate::tasks::history::run(&storage, async {
        Ok(storage.capture_history_lifecycle().await?)
    })
    .await?;
    if let Some(destination) = context.history_archive_readers().filesystem_destination()
        && HistoryWarmArchiveSubmission::has_policy(&snapshot, destination)
    {
        let movement = crate::tasks::history::run(&storage, async {
            let requests = storage.discover_history_warm_archive_tasks(destination).await?;
            for request in requests {
                crate::tasks::control::checkpoint()?;
                let target = request.target();
                if let Err(error) = storage.submit_history_warm_archive_task(request).await {
                    match error.kind() {
                        hubuum_storage_core::StorageErrorKind::Conflict => tracing::debug!(
                            message = "Scheduled archive version is already owned or no longer eligible", ?target, %error
                        ),
                        _ => tracing::warn!(message = "Scheduled archive admission remains pending", ?target, %error),
                    }
                }
            }
            Ok(())
        }).await;
        if let Err(error) = movement {
            tracing::warn!(message = "Scheduled archive discovery remains pending", %error);
        }
    }
    let mut roots = BTreeMap::new();
    for record in snapshot.control().authority().policies().records() {
        if matches!(
            record.proposal().binding(),
            HistoryPolicyBinding::Expire { .. }
        ) {
            roots.insert(record.proposal().key(), record);
        }
    }
    let roots: Vec<_> = roots.into_values().collect();
    if roots.is_empty() {
        return Ok(());
    }
    let application = ApplicationFence::new(
        snapshot.fence().incarnation(),
        snapshot.fence().deletion_revision().value() as i64,
    )
    .map_err(|error| ApiError::InternalServerError(error.to_string()))?;
    let rotation = context.history_expiry_rotation();
    for index in rotation.policy_pass(roots.len()) {
        crate::tasks::control::checkpoint()?;
        let root = roots[index];
        let scan = HistoryLifecycleScan::new(root.proposal().key(), 1000)
            .map_err(|error| ApiError::InternalServerError(error.to_string()))?;
        let request = HistoryExpiryTaskSubmission::periodic(scan, application, root)
            .map_err(|error| ApiError::InternalServerError(error.to_string()))?;
        match storage.submit_history_expiry_task(request).await {
            Ok(admission) if admission.created() => {
                rotation.preferred_root.store(index + 1, Ordering::Relaxed);
            }
            Ok(_) => {}
            Err(error) => {
                tracing::warn!(message = "Periodic history admission remains pending", key = ?root.proposal().key(), error = %error)
            }
        }
    }
    Ok(())
}

/// Keep producer/recovery maintenance from monopolizing a queue poll. Rotation
/// advances even when a particular retained owner is busy or capacity is full.
fn bounded_pass(count: usize, next: &AtomicUsize, limit: usize) -> impl Iterator<Item = usize> {
    let start = if count == 0 {
        0
    } else {
        // After visiting a whole sweep, shift its first position by one.
        // A fixed stride of 16 would give only positions 0 and 16 the first
        // attempt with 32 entries and a single available slot.
        next.update(Ordering::Relaxed, Ordering::Relaxed, |cursor| {
            let start = cursor % count;
            if count - start > limit {
                start + limit
            } else {
                (start + 1) % limit.min(count)
            }
        }) % count
    };
    (start..count).chain(0..start).take(limit)
}

/// Called only by an expiry-capable qualified worker. The retained journal is
/// bounded (256 batches), and each adapter serializes one batch with its owner.
pub(crate) async fn recover_pending(context: &AppContext) -> Result<(), ApiError> {
    let storage = storage_handle(context);
    let snapshot = crate::tasks::history::run(&storage, async {
        Ok(storage.capture_history_lifecycle().await?)
    })
    .await?;
    let intents = snapshot.control().authority().expiry().intents();
    for index in bounded_pass(
        intents.len(),
        &context.history_expiry_rotation().retained_batches,
        PER_PASS,
    ) {
        crate::tasks::control::checkpoint()?;
        let intent = &intents[index];
        if let Err(error) = storage
            .recover_history_expiry_task(intent.manifest().identity())
            .await
        {
            tracing::warn!(message = "History expiry recovery remains pending", batch = %intent.manifest().identity(), error = %error);
        }
    }
    Ok(())
}

pub(crate) async fn execute(
    context: &AppContext,
    task: &ClaimedTask,
) -> Result<TaskStatus, ApiError> {
    let storage = storage_handle(context);
    let input = task
        .request_payload
        .as_ref()
        .ok_or_else(|| ApiError::BadRequest("History lifecycle task payload is absent".into()))?;
    if let Some(work) = HistoryWarmMigrationTask::decode(input)? {
        return execute_migration(context, task, work).await;
    }
    if let Some(work) = HistoryWarmArchiveTask::decode(input)? {
        return execute_warm(context, task, &work).await;
    }
    let payload = HistoryExpiryTaskPayload::decode(input)
        .map_err(|error| ApiError::BadRequest(error.to_string()))?;
    let execution = crate::tasks::control::execution_context().ok_or_else(|| {
        ApiError::InternalServerError("History expiry requires admitted task execution".into())
    })?;
    let mut resumed = None;
    let mut membership = None;
    loop {
        crate::tasks::control::checkpoint()?;
        let checkpoint = if let Some(checkpoint) = resumed.take() {
            checkpoint
        } else {
            checkpoint_with_retry(&execution, || async {
                let approval = crate::tasks::history::run(
                    &storage,
                    authorize_selection(context, task, &payload),
                )
                .await;
                let request = HistoryExpiryTaskRequest::new(
                    task.lease().clone(),
                    approval.as_ref().ok().cloned(),
                );
                storage
                    .process_history_expiry_task(request)
                    .await
                    .map_err(|error| approval.err().unwrap_or_else(|| error.into()))
            })
            .await?
        };
        if checkpoint.admitted() {
            let encoded = checkpoint
                .encode()
                .map_err(|error| ApiError::InternalServerError(error.to_string()))?;
            let protected =
                protection_for_step(context, &checkpoint, membership.as_ref(), &execution).await;
            let result = match protected {
                Ok(protection) => {
                    membership = Some(protection.clone());
                    storage
                        .process_history_expiry_task(
                            HistoryExpiryTaskRequest::new(task.lease().clone(), None)
                                .with_protection(protection),
                        )
                        .await
                        .map_err(ApiError::from)
                }
                Err(error) => Err(error),
            };
            match result {
                Ok(next) => {
                    resumed = Some(next);
                    tokio::task::yield_now().await;
                    continue;
                }
                Err(error) => {
                    tracing::warn!(message = "History expiry batch remains pending", task_id = task.id, error = %error)
                }
            }
            return crate::tasks::history::retry_control(&storage, || async {
                storage
                    .wait_task(StorageTaskWaitRequest::new(
                        task.lease().clone(),
                        encoded.clone(),
                    ))
                    .await?;
                Ok(TaskStatus::Waiting)
            })
            .await;
        }
        if checkpoint.finished() {
            if checkpoint.removed_count() == 0 {
                checkpoint_with_retry(&execution, || {
                    super::history_policy::protect_expiry_observation(context, &execution)
                })
                .await?;
            }
            let summary = if checkpoint.removed_count() == 0 {
                "History expiry scan pass finished without an admitted batch"
            } else {
                "History expiry bounded batch completed with independently protected receipts"
            };
            let finished = crate::tasks::history::retry_control(&storage, || async {
                complete_task(
                    context,
                    task,
                    TaskStateChange::new(
                        TaskStatus::Succeeded,
                        TaskResultCounts::from_outcomes(checkpoint.removed_count(), 0)?,
                    )
                    .summary(summary),
                    NewTaskEventRecord {
                        event_type: "succeeded".into(),
                        message: summary.into(),
                        data: None,
                    },
                    StorageTaskCompletionPayload::HistoryExpiry,
                )
                .await
            })
            .await?;
            return TaskStatus::from_db(&finished.status);
        }
        tokio::task::yield_now().await;
    }
}

/// The catalog handoff commits its checkpoint before the original archive can
/// be retired. A recovered lease resumes that checkpoint under the same human.
async fn execute_migration(
    context: &AppContext,
    task: &ClaimedTask,
    work: HistoryWarmMigrationTask,
) -> Result<TaskStatus, ApiError> {
    let storage = storage_handle(context);
    let administrator = ManualHistoryAdministrator::from_task(task, work.principal())?;
    crate::tasks::history::run(&storage, administrator.authorize(context)).await?;
    let checkpoint = work.publication_checkpoint()?;
    if let Some(prior) = &task.checkpoint {
        if prior != &checkpoint {
            return Err(ApiError::Conflict(
                "Migration checkpoint differs from the reviewed transfer".into(),
            ));
        }
    } else {
        #[cfg(unix)]
        {
            let run = task.identity.ok_or_else(|| {
                ApiError::Conflict("Warm migration needs its original task identity".into())
            })?;
            publish_migration(context.clone(), run, work, administrator).await?;
        }
        #[cfg(not(unix))]
        return Err(ApiError::ServiceUnavailable(
            "Warm migration requires registered Unix archive filesystems".into(),
        ));
    }
    crate::tasks::history::retry_control(&storage, || async {
        storage
            .wait_task(StorageTaskWaitRequest::new(
                task.lease().clone(),
                checkpoint.clone(),
            ))
            .await?;
        Ok(TaskStatus::Waiting)
    })
    .await
}

#[cfg(unix)]
async fn publish_migration(
    context: AppContext,
    run: hubuum_domain::TaskIdentity,
    work: HistoryWarmMigrationTask,
    administrator: ManualHistoryAdministrator,
) -> Result<(), ApiError> {
    use hubuum_storage_core::{ExecutionStorage, HistoryArchiveStorage};
    let storage = storage_handle(&context);
    let owner = storage.admit_history_archive_execution().await?;
    let permit = owner.permit().clone();
    // The provider and publication owner live on the same task. Dropping the
    // worker's join handle cannot settle an in-flight filesystem operation.
    tokio::spawn(async move {
        let outcome = storage
            .run_in_scope_send(permit.execution_scope().clone(), async {
                administrator.authorize(&context).await?;
                let reserved = context
                    .history_archive_readers()
                    .reserve_warm_migration(&storage, run, &work, &permit)
                    .await?;
                administrator.authorize(&context).await?;
                let verified = reserved.publish(&context).await?;
                administrator.authorize(&context).await?;
                storage.handoff_history_warm_migration(&verified).await?;
                Ok::<_, ApiError>(())
            })
            .await;
        let drained = owner
            .after_drained(std::future::ready(Ok(())), std::future::ready(Ok(())))
            .await?;
        storage.settle_history_producer(drained.producer()).await?;
        storage
            .settle_history_publication(drained.into_publication())
            .await?;
        outcome
    })
    .await
    .map_err(|e| ApiError::InternalServerError(format!("Archive migration worker stopped: {e}")))?
}

/// Retire a verified source under the original lease when its readers have drained.
/// A later lease resumes the committed publication without creating another artifact.
async fn execute_warm(
    context: &AppContext,
    task: &ClaimedTask,
    work: &HistoryWarmArchiveTask,
) -> Result<TaskStatus, ApiError> {
    let storage = storage_handle(context);
    crate::tasks::history::run(
        &storage,
        authorize_origin(context, task, work.origin(), true),
    )
    .await?;
    if task.lease().retired_warm_source() == Some(work.sample().target()) {
        return complete_warm_retirement(context, task).await;
    }
    #[cfg(unix)]
    let run = task
        .identity
        .ok_or_else(|| ApiError::Conflict("Warm archive task identity is unresolved".into()))?;
    let published = work.publication_checkpoint()?;
    if let Some(current) = &task.checkpoint {
        if current != &published {
            return Err(ApiError::Conflict(
                "Warm archive task has an unrelated checkpoint".into(),
            ));
        }
    } else {
        #[cfg(unix)]
        context
            .history_archive_readers()
            .publish_selected(&storage, work, run)
            .await?;
        #[cfg(not(unix))]
        return Err(ApiError::ServiceUnavailable(
            "Warm archive publication requires a registered Unix filesystem".into(),
        ));
    }

    // Settling the handoff also commits the task checkpoint. The original lease
    // can now enter the same fenced retirement path used after a durable wait.
    #[cfg(unix)]
    match context
        .history_archive_readers()
        .retire_selected(&storage, work, run)
        .await
    {
        Ok(true) => return complete_warm_retirement(context, task).await,
        Ok(false) => {}
        Err(error) => {
            // A lost commit response may leave a physical receipt. The next
            // lease checks it before starting another retirement attempt.
            tracing::warn!(message = "Warm archive retirement will be rechecked", task_id = task.id, error = %error);
        }
    }
    crate::tasks::history::retry_control(&storage, || async {
        storage
            .wait_task(StorageTaskWaitRequest::new(
                task.lease().clone(),
                published.clone(),
            ))
            .await?;
        Ok(TaskStatus::Waiting)
    })
    .await
}

async fn complete_warm_retirement(
    context: &AppContext,
    task: &ClaimedTask,
) -> Result<TaskStatus, ApiError> {
    let storage = storage_handle(context);
    let summary = "Verified archive retained and its closed hot source removed";
    let finished = crate::tasks::history::retry_control(&storage, || async {
        complete_task(
            context,
            task,
            TaskStateChange::new(
                TaskStatus::Succeeded,
                TaskResultCounts::from_outcomes(1, 0)?,
            )
            .summary(summary),
            NewTaskEventRecord {
                event_type: "succeeded".into(),
                message: summary.into(),
                data: None,
            },
            StorageTaskCompletionPayload::HistoryExpiry,
        )
        .await
    })
    .await?;
    TaskStatus::from_db(&finished.status)
}

/// Membership is immutable and independently protected before the first copy.
/// Native steps still check current policy, holds, dependencies and ownership.
/// A transient adapter request triggers fresh receipt protection: the native
/// completion transition remains the authority for accepting that proof.
async fn protection_for_step(
    context: &AppContext,
    checkpoint: &HistoryExpiryTaskCheckpoint,
    membership: Option<&HistoryExposureProtection>,
    execution: &TaskExecutionContext,
) -> Result<HistoryExposureProtection, ApiError> {
    let storage = storage_handle(context);
    if let Some(protection) = membership
        && !checkpoint.needs_receipt_protection()
    {
        return Ok(protection.clone());
    }
    crate::tasks::history::run(
        &storage,
        super::history_policy::protect_expiry(context, checkpoint, execution),
    )
    .await
}

/// Contention and publication fencing can invalidate an otherwise valid turn.
/// Retry the entire authorization/checkpoint attempt under the original deadline.
async fn checkpoint_with_retry<T, F, Fut>(
    execution: &TaskExecutionContext,
    mut attempt: F,
) -> Result<T, ApiError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, ApiError>>,
{
    loop {
        execution.check()?;
        match attempt().await {
            Err(error @ (ApiError::Conflict(_) | ApiError::ServiceUnavailable(_))) => {
                tracing::warn!(message = "History expiry checkpoint remains pending", error = %error);
                tokio::time::sleep(execution.remaining().min(Duration::from_millis(25))).await;
            }
            result => return result,
        }
    }
}

async fn authorize_selection(
    context: &AppContext,
    task: &ClaimedTask,
    payload: &HistoryExpiryTaskPayload,
) -> Result<HistoryExpiryTaskAuthorization, ApiError> {
    authorize_origin(context, task, payload.origin(), false).await
}

#[derive(Clone, Copy)]
struct ManualHistoryAdministrator {
    submitter: PrincipalId,
    original: PrincipalIdentity,
}

impl ManualHistoryAdministrator {
    fn from_task(task: &ClaimedTask, original: PrincipalIdentity) -> Result<Self, ApiError> {
        if task.submitted_token_scoped {
            return Err(ApiError::Forbidden(
                "History lifecycle administration requires an unscoped credential".into(),
            ));
        }
        let id = task.submitted_by.ok_or_else(|| {
            ApiError::Forbidden("History lifecycle initiating principal is unavailable".into())
        })?;
        Ok(Self {
            submitter: PrincipalId::new(id)?,
            original,
        })
    }

    async fn authorize(self, context: &AppContext) -> Result<(), ApiError> {
        let principal = ExecutionPrincipal::resolve(context, self.submitter.id()).await?;
        principal.require_human()?;
        require_unscoped_runtime_admin(context, &principal, false).await?;
        let evidence = storage_handle(context)
            .resolve_logical_identity(StorageIdentityTarget::Principal(self.submitter))
            .await?;
        if !matches!(evidence.subject(), Some(StorageIdentitySubject::Principal { identity }) if identity.known_identity() == Some(self.original))
        {
            return Err(ApiError::Forbidden(
                "History lifecycle initiating principal changed".into(),
            ));
        }
        Ok(())
    }
}

async fn authorize_origin(
    context: &AppContext,
    task: &ClaimedTask,
    origin: &HistoryExpiryOrigin,
    warm: bool,
) -> Result<HistoryExpiryTaskAuthorization, ApiError> {
    match origin {
        HistoryExpiryOrigin::Manual { principal } => {
            ManualHistoryAdministrator::from_task(task, *principal)?
                .authorize(context)
                .await?;
            Ok(HistoryExpiryTaskAuthorization::manual(*principal))
        }
        HistoryExpiryOrigin::Scheduled { .. } if task.submitted_token_scoped => Err(
            ApiError::Forbidden("History expiry requires unscoped authority".into()),
        ),
        HistoryExpiryOrigin::Scheduled {
            policy: Some(root),
            initiator,
        } => {
            let snapshot = storage_handle(context).capture_history_lifecycle().await?;
            if !snapshot
                .control()
                .authority()
                .policies()
                .records()
                .iter()
                .any(|record| {
                    HistoryPolicyReference::from(record) == *root
                        && Some(record.principal()) == *initiator
                        && if warm {
                            task.submitted_by.is_none()
                                && matches!(
                                    record.proposal().warm_archive(),
                                    Some(HistoryWarmArchiveBinding::Archive { .. })
                                )
                        } else {
                            matches!(
                                record.proposal().binding(),
                                HistoryPolicyBinding::Expire { .. }
                            )
                        }
                })
            {
                return Err(ApiError::Forbidden(
                    "Periodic expiry policy root is unavailable".into(),
                ));
            }
            Ok(HistoryExpiryTaskAuthorization::periodic(root.clone()))
        }
        HistoryExpiryOrigin::Scheduled { policy: None, .. } => {
            Ok(HistoryExpiryTaskAuthorization::scheduled())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;
    use std::future::ready;
    use std::sync::Arc;

    use chrono::Utc;
    use hubuum_domain::{PrincipalIdentity, TaskId};
    use hubuum_storage_core::{
        ApplicationFence, HistoryLifecycleScan, HistoryPolicyKey, HistoryPolicyScope,
        StorageIdentityHistoryKind, StorageTask, StorageTaskClaim, StorageTaskClaimToken,
        StorageTaskKind, StorageTaskLease, StorageTaskScopeSnapshot, StorageTaskStatus,
    };
    use hubuum_task_core::TaskStopReason;
    use rstest::rstest;
    use uuid::Uuid;

    #[rstest]
    #[case::empty(0)]
    #[case::single(1)]
    #[case::one_pass(16)]
    #[case::wrap(17)]
    #[case::full_journal(256)]
    fn maintenance_passes_are_bounded_and_revisit_every_retained_entry(#[case] count: usize) {
        let next = AtomicUsize::new(0);
        let mut visited = BTreeSet::new();
        for _ in 0..count.div_ceil(16).max(1) {
            let pass = bounded_pass(count, &next, PER_PASS).collect::<Vec<_>>();
            assert!(pass.len() <= 16);
            assert_eq!(pass.iter().collect::<BTreeSet<_>>().len(), pass.len());
            visited.extend(pass);
        }
        assert_eq!(visited, (0..count).collect());
    }

    #[rstest]
    #[case::two_scopes(2)]
    #[case::full_pass(16)]
    #[case::partial_second_pass(18)]
    #[case::two_full_passes(32)]
    #[case::full_journal(256)]
    fn every_entry_gets_first_chance_at_a_single_free_slot(#[case] count: usize) {
        let next = AtomicUsize::new(0);
        let leaders = (0..count)
            .map(|_| bounded_pass(count, &next, PER_PASS).next().unwrap())
            .collect::<BTreeSet<_>>();
        assert_eq!(leaders.len(), count);
    }

    #[rstest]
    #[case::just_over_one_pass(17, 0)]
    #[case::two_passes(31, 16)]
    #[case::large_catalog(256, 255)]
    fn a_busy_preferred_root_still_allows_a_bounded_sweep(
        #[case] count: usize,
        #[case] preferred: usize,
    ) {
        let rotation = HistoryExpiryRotation::default();
        rotation.preferred_root.store(preferred, Ordering::Relaxed);
        let mut visited = BTreeSet::new();
        for _ in 0..(count - 1).div_ceil(PER_PASS - 1) {
            let pass: Vec<_> = rotation.policy_pass(count).collect();
            assert_eq!(pass[0], preferred);
            assert_eq!(pass.len(), PER_PASS);
            assert_eq!(pass.iter().collect::<BTreeSet<_>>().len(), PER_PASS);
            visited.extend(pass);
        }
        assert_eq!(visited, (0..count).collect());
    }

    #[test]
    fn maintenance_rotation_remains_bounded_when_the_process_cursor_wraps() {
        let next = AtomicUsize::new(usize::MAX);
        let pass = bounded_pass(17, &next, PER_PASS).collect::<BTreeSet<_>>();
        assert_eq!(pass.len(), 16);
        assert!(pass.into_iter().all(|index| index < 17));
    }

    #[rstest]
    #[case::busy(false)]
    #[case::unavailable(true)]
    #[tokio::test]
    async fn transient_checkpoint_failure_repeats_the_attempt_until_it_succeeds(
        #[case] unavailable: bool,
    ) {
        let (execution, _) = TaskExecutionContext::new(Duration::from_secs(10)).unwrap();
        let mut attempts = 0;
        let completed = checkpoint_with_retry(&execution, || {
            attempts += 1;
            ready(if attempts < 3 {
                Err(if unavailable {
                    ApiError::ServiceUnavailable("publication changed".into())
                } else {
                    ApiError::Conflict("task row is busy".into())
                })
            } else {
                Ok(attempts)
            })
        })
        .await
        .unwrap();
        assert_eq!(completed, 3);
    }

    #[tokio::test]
    async fn checkpoint_retries_cannot_extend_the_original_execution_deadline() {
        let (execution, _) = TaskExecutionContext::new(Duration::from_millis(50)).unwrap();
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            checkpoint_with_retry::<(), _, _>(&execution, || {
                ready(Err(ApiError::Conflict("task row is busy".into())))
            }),
        )
        .await
        .expect("Retries must stop at their original deadline");
        assert!(matches!(
            result,
            Err(ApiError::TaskStopped(TaskStopReason::DeadlineExceeded))
        ));
    }

    #[tokio::test]
    async fn cancellation_stops_checkpoint_retry_before_another_attempt() {
        let (execution, stop) = TaskExecutionContext::new(Duration::from_secs(10)).unwrap();
        let mut attempts = 0;
        let result = checkpoint_with_retry::<(), _, _>(&execution, || {
            attempts += 1;
            stop.request_stop(TaskStopReason::Cancelled);
            ready(Err(ApiError::Conflict("task row is busy".into())))
        })
        .await;
        assert!(matches!(
            result,
            Err(ApiError::TaskStopped(TaskStopReason::Cancelled))
        ));
        assert_eq!(attempts, 1);
    }

    #[tokio::test]
    async fn checkpoint_authorization_denial_is_not_retried() {
        let (execution, _) = TaskExecutionContext::new(Duration::from_secs(10)).unwrap();
        let mut attempts = 0;
        let result = checkpoint_with_retry::<(), _, _>(&execution, || {
            attempts += 1;
            ready(Err(ApiError::Forbidden("administrator revoked".into())))
        })
        .await;
        assert!(matches!(result, Err(ApiError::Forbidden(_))));
        assert_eq!(attempts, 1);
    }

    use crate::permissions::LocalPermissionBackend;
    use crate::permissions::test_support::MockTreetopBackend;
    use crate::storage::StorageHandle;

    #[rstest]
    #[case::current_admin("allowed", true)]
    #[case::configured_backend_denial("denied", false)]
    #[case::different_original_principal("identity", false)]
    #[case::scoped_submission("scoped", false)]
    #[case::deleted_submitter("deleted", false)]
    #[actix_web::test]
    async fn manual_selection_requires_current_configured_authority(
        #[case] mode: &str,
        #[case] allowed: bool,
    ) {
        let storage = StorageHandle::memory();
        let context = AppContext::new(
            storage.clone(),
            Arc::new(LocalPermissionBackend::new(storage.clone(), "admin".into())),
        );
        let principal = PrincipalId::new(1).unwrap();
        let evidence = storage
            .resolve_logical_identity(StorageIdentityTarget::Principal(principal))
            .await
            .unwrap();
        let original = match evidence.subject().unwrap() {
            StorageIdentitySubject::Principal { identity } => identity.known_identity().unwrap(),
            _ => unreachable!(),
        };
        let context = if mode == "denied" {
            AppContext::new(storage, Arc::new(MockTreetopBackend::new()))
        } else {
            context
        };
        let payload = HistoryExpiryTaskPayload::new(
            HistoryLifecycleScan::new(
                HistoryPolicyKey::new(
                    StorageIdentityHistoryKind::Object,
                    HistoryPolicyScope::Deployment,
                )
                .unwrap(),
                10,
            )
            .unwrap(),
            HistoryExpiryOrigin::Manual {
                principal: if mode == "identity" {
                    PrincipalIdentity::generate()
                } else {
                    original
                },
            },
            ApplicationFence::new(Uuid::new_v4(), 0).unwrap(),
        );
        let now = Utc::now();
        let id = TaskId::new(1).unwrap();
        let stored = StorageTask::builder(
            id,
            StorageTaskKind::HistoryExpiry,
            StorageTaskStatus::Running,
            now,
            now,
        )
        .submitted_by((mode != "deleted").then_some(principal))
        .scope_snapshot(StorageTaskScopeSnapshot::new(
            None,
            mode == "scoped",
            serde_json::json!([]),
        ))
        .started_at(Some(now))
        .lease_expires_at(Some(now + chrono::Duration::minutes(1)))
        .try_build()
        .unwrap();
        let task = ClaimedTask::from_storage(
            StorageTaskClaim::try_new(
                stored,
                StorageTaskLease::new(id, StorageTaskClaimToken::new("expiry-authorization-test")),
            )
            .unwrap(),
        )
        .unwrap();
        let result = authorize_selection(&context, &task, &payload).await;
        if allowed {
            assert!(result.is_ok(), "{mode}: {result:?}");
        } else {
            assert!(
                matches!(result, Err(ApiError::Forbidden(_))),
                "{mode}: {result:?}"
            );
        }
    }
}
