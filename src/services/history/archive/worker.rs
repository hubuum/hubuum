use std::future::ready;
use std::time::Duration;

use hubuum_storage_core::{StorageTaskWaitRequest, TaskExecutionStorage};

use super::*;
use crate::models::{PrincipalID, TaskStatus};
use crate::services::authentication::ExecutionPrincipal;
use crate::services::tasks::ClaimedTask;
use crate::storage::SpawnObservationContext;

// A provider transition can race the checkpoint write. Bound immediate
// reinspection separately from the multi-day lifetime of the durable task.
const MAX_WAIT_RECHECKS: u8 = 3;

/// Perform one due metadata read under an independent registered archive owner.
/// Dropping the waiting worker cannot detach the physical read from its owner.
pub(crate) async fn poll_provider(context: &AppContext) -> Result<bool, ApiError> {
    let Some((destination, observer)) = context.archive_retrieval_provider().cloned() else {
        return Ok(false);
    };
    let storage = storage_handle(context);
    let owner = storage.admit_history_archive_execution().await?;
    let scope = owner.permit().execution_scope().clone();
    let observation = SpawnObservationContext::current();
    tokio::spawn(observation.run(async move {
        let result = storage
            .run_in_scope_send(
                scope,
                observe_due_retrieval(&storage, destination, owner.permit(), async |poll| {
                    observer.observe(poll).await
                }),
            )
            .await;
        let drained = owner.after_drained(ready(Ok(())), ready(Ok(()))).await?;
        storage.settle_history_producer(drained.producer()).await?;
        storage
            .settle_history_publication(drained.into_publication())
            .await?;
        result.map(|observed| observed.is_some())
    }))
    .await
    .map_err(|_| ApiError::ServiceUnavailable("Archive provider observation did not join".into()))?
}

pub(crate) async fn execute_task(
    context: &AppContext,
    submitted_by: PrincipalID,
    scopes: Option<&TokenScope>,
    task: &ClaimedTask,
) -> Result<TaskStatus, ApiError> {
    let stable = task.identity.ok_or_else(archive_unavailable)?;
    if let Some(checkpoint) = &task.checkpoint {
        checkpoint
            .validate_archive_retrieval(stable)
            .map_err(|error| ApiError::BadRequest(error.to_string()))?;
    }
    let storage = storage_handle(context);
    let retention = crate::config::get_config()?
        .artifacts
        .archive_result_retention_seconds;
    let mut wait_rechecks = 0;
    loop {
        crate::tasks::control::checkpoint()?;
        let owner = storage.admit_history_archive_execution().await?;
        let permit = owner.permit().clone();
        let observed = observe(
            context.clone(),
            submitted_by,
            scopes.cloned(),
            stable,
            permit.clone(),
        )
        .await?;
        if let Ok((subject, snapshot)) = &observed
            && let Some(until) = snapshot.preparation_until()
        {
            let read = HistoryArchiveQuery::prepare_retrieved(
                context, subject, scopes, owner, snapshot, until,
            )
            .await?;
            let staged = read
                .stage_task_result(context, subject, scopes, task)
                .await?;
            return staged
                .publish(context, subject, scopes, task, retention)
                .await;
        }

        // The observation task has joined. No segment or output driver was
        // started on this path. Finish the lease transition before releasing it.
        let joined = ArchiveReadTaskJoined(permit.producer().clone()).confirm(&owner);
        let driver = async {
            let outcome = match observed {
                Ok((_, snapshot)) if snapshot.state() == HistoryArchiveRetrievalState::Waiting => {
                    let request = StorageTaskWaitRequest::archive_retrieval(
                        task.lease().clone(),
                        stable,
                        snapshot.capture().principal(),
                        permit.clone(),
                    );
                    match storage
                        .run_in_scope(permit.execution_scope().clone(), storage.wait_task(request))
                        .await
                    {
                        Ok(_) => Ok(Some(TaskStatus::Waiting)),
                        Err(error)
                            if error.kind() == StorageErrorKind::Conflict
                                && wait_rechecks < MAX_WAIT_RECHECKS =>
                        {
                            Ok(None)
                        }
                        Err(error) => Err(error.into()),
                    }
                }
                Ok((_, snapshot)) => Err(observation_error(snapshot.state())),
                Err(error) => Err(error),
            };
            Ok(outcome)
        };
        let (completed, outcome) = owner
            .after_drained_with_evidence(driver, ready(joined))
            .await?;
        storage
            .settle_history_producer(completed.producer())
            .await?;
        storage
            .settle_history_publication(completed.into_publication())
            .await?;
        if let Some(status) = outcome? {
            return Ok(status);
        }
        // A provider change or competing task update won the lock. Reinspect
        // the same capture under the original task execution deadline.
        tokio::time::sleep(Duration::from_millis(50 << wait_rechecks)).await;
        wait_rechecks += 1;
    }
}

/// Keep the metadata producer alive if the worker future is cancelled while
/// a permission backend or storage driver still has an outstanding operation.
async fn observe(
    context: AppContext,
    submitted_by: PrincipalID,
    scopes: Option<TokenScope>,
    stable: TaskIdentity,
    permit: HistoryArchiveExecutionPermit,
) -> Result<Result<(ExecutionPrincipal, HistoryArchiveRetrievalSnapshot), ApiError>, ApiError> {
    let work = async move {
        let storage = storage_handle(&context);
        let scope = permit.reenter_scope(&storage.current_execution_scope())?;
        storage
            .run_in_scope_send(scope, async {
                let subject = ExecutionPrincipal::resolve(&context, submitted_by.id()).await?;
                let snapshot = HistoryArchiveQuery::authorized_retrieval(
                    &context,
                    &subject,
                    scopes.as_ref(),
                    Uuid::from_bytes(*stable.as_bytes()),
                    &permit,
                    HistoryArchiveRetrievalAccess::PrepareTask,
                )
                .await?;
                Ok((subject, snapshot))
            })
            .await
    }
    .in_current_span()
    .with_current_subscriber();
    tokio::spawn(SpawnObservationContext::current().run(work))
        .await
        .map_err(|_| ApiError::ServiceUnavailable("Archive task observation did not join".into()))
}

fn observation_error(state: HistoryArchiveRetrievalState) -> ApiError {
    use HistoryArchiveRetrievalState::*;
    match state {
        Withdrawn => archive_unavailable(),
        TemporaryCopyExpired => ApiError::Gone("Temporary archive copy expired".into()),
        SourceExpired => ApiError::Gone("Original archive source expired".into()),
        Missing => ApiError::Gone("Archive provider reported the source missing".into()),
        Corrupt => ApiError::InternalServerError("Archive provider reported corrupt data".into()),
        Unavailable => ApiError::ServiceUnavailable("Archive provider is unavailable".into()),
        Preparing | Readable { .. } | Waiting => {
            ApiError::ServiceUnavailable("Archive preparation state changed".into())
        }
    }
}
