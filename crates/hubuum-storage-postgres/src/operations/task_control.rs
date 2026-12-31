//! Durable cancellation, execution admission and stop acknowledgement.

use chrono::NaiveDateTime;
use diesel::dsl::sql;
use diesel::prelude::*;
use diesel::sql_types::{Bool, Integer, Nullable, Text, Timestamp};
use diesel_async::RunQueryDsl;
use hubuum_domain::TaskId;
use hubuum_events_core::MutationProvenance;
use hubuum_storage_core::artifacts::DestinationId;
use hubuum_storage_core::{
    HistoryArchiveRetrievalAccess, HistoryArchiveRetrievalPoll, HistoryWarmArchiveTask,
    StorageTask, StorageTaskCancellationChange, StorageTaskCancellationOutcome,
    StorageTaskCancellationRequest, StorageTaskCheckpoint, StorageTaskEventInput,
    StorageTaskExecutionAdmission, StorageTaskExecutionObservation, StorageTaskKind,
    StorageTaskLease, StorageTaskRemoteDispatch, StorageTaskResultCounts, StorageTaskResumeOutcome,
    StorageTaskResumeRequest, StorageTaskStatus, StorageTaskWait, StorageTaskWaitRequest,
    StorageTaskWaitToken, TaskWorkerKinds,
};
use hubuum_task_core::TaskStopReason;
use serde_json::json;

use super::database_now;
use super::task_execution::{
    append_task_lifecycle_event, claimed_task, import_result_counts_connection, live_claimed_task,
    maintenance_is_normal, require_claimed_execution, runnable_claimed_task, stored_task_kind,
    system_provenance, terminal_task_time, worker_provenance,
};
use super::task_rows::TaskRow;
use crate::{PostgresConnection, PostgresRuntime, PostgresStorageError};

pub async fn wait_task(
    runtime: &PostgresRuntime,
    request: StorageTaskWaitRequest,
) -> Result<StorageTaskWait, PostgresStorageError> {
    let archive = request
        .archive_source()
        .map(|(permit, actor)| (permit.clone(), actor));
    let (lease, checkpoint) = request.into_parts();
    let claimed = claimed_task(&lease)?;
    let token = uuid::Uuid::new_v4();
    let wait = async |connection: &mut PostgresConnection| {
        // Checkpoint growth acquires resident capacity. Follow the same
        // policy-before-task lock order as claim and admission.
        diesel::sql_query("SELECT public.hubuum_task_capacity_lock()")
            .execute(connection)
            .await?;
        // Existing progress/completion writers take the task row before
        // accounting's policy lock. Never wait for their row while holding
        // that policy lock: let the caller retry after the writer commits.
        use crate::schema::tasks::dsl as tasks;
        let locked = tasks::tasks
            .filter(tasks::id.eq(claimed.id))
            .for_update()
            .skip_locked()
            .select(tasks::id)
            .first::<i32>(connection)
            .await
            .optional()?;
        if locked.is_none() {
            let exists = diesel::select(diesel::dsl::exists(
                tasks::tasks.filter(tasks::id.eq(claimed.id)),
            ))
            .get_result::<bool>(connection)
            .await?;
            return Err(if exists {
                PostgresStorageError::conflict("Task is busy; retry checkpointing")
            } else {
                PostgresStorageError::not_found("Task was not found")
            });
        }
        require_claimed_execution(connection, claimed).await?;
        let row = live_claimed_task(connection, claimed).await?;
        if !matches!(
            stored_task_kind(&row)?,
            StorageTaskKind::Export
                | StorageTaskKind::Backup
                | StorageTaskKind::HistoryExpiry
                | StorageTaskKind::ArchiveQuery
        ) || row.import_effects_committed_at.is_some()
            || row.remote_dispatched_at.is_some()
        {
            return Err(PostgresStorageError::invalid_input(
                "Only uncommitted export, backup, history expiry or archive query tasks may wait",
            ));
        }
        if stored_task_kind(&row)? == StorageTaskKind::HistoryExpiry {
            let original =
                super::history_expiry_task::validated_task_checkpoint(connection, &row).await?;
            if row.task_checkpoint.as_deref() != Some(checkpoint.encoded())
                || original.as_ref() != Some(&checkpoint)
            {
                return Err(PostgresStorageError::invalid_input(
                    "History expiry wait must preserve its committed checkpoint",
                ));
            }
        }
        if (stored_task_kind(&row)? == StorageTaskKind::ArchiveQuery) != archive.is_some() {
            return Err(PostgresStorageError::invalid_input(
                "Archive wait requires its original provider subscription",
            ));
        }
        if let Some((permit, actor)) = &archive {
            let identity =
                super::task_retention::task_identity_on(connection, lease.task_id().id()).await?;
            checkpoint.validate_archive_retrieval(identity)?;
            let source = crate::backend::history_archive::resume_on(
                connection,
                uuid::Uuid::from_bytes(*identity.as_bytes()),
                *actor,
                HistoryArchiveRetrievalAccess::Inspect,
                permit,
            )
            .await?
            .ok_or_else(|| PostgresStorageError::not_found("Archive task source unavailable"))?;
            let previous = row
                .task_checkpoint
                .as_deref()
                .map(StorageTaskCheckpoint::from_persisted)
                .transpose()?;
            let at = database_now(connection).await?.and_utc();
            if let Some(event) =
                source.provider_wait_audit_event(lease.task_id(), previous.as_ref(), at)?
            {
                super::event_record::append_archive_request_event(connection, event).await?;
            }
        }
        runnable_claimed_task(connection, claimed).await?;
        if row.execution_deadline_at.is_none() {
            return Err(PostgresStorageError::conflict(
                "Task execution requires a pinned deadline before waiting",
            ));
        }
        append_task_lifecycle_event(
            connection,
            &row,
            StorageTaskEventInput::new("waiting", "Task checkpointed while awaiting external work")
                .with_data(Some(json!({
                    "checkpoint_format": checkpoint.format(),
                    "checkpoint_version": checkpoint.version(),
                    "checkpoint_bytes": checkpoint.byte_size(),
                }))),
            &worker_provenance(&row)?,
        )
        .await?;
        // Recheck the lease and stop fence after event writes/locks too.
        runnable_claimed_task(connection, claimed).await?;
        let now = database_now(connection).await?;
        diesel::update(
            tasks::tasks
                .filter(tasks::id.eq(row.id))
                .filter(tasks::lease_token.eq(Some(claimed.token)))
                .filter(tasks::lease_expires_at.gt(sql::<Nullable<Timestamp>>(
                    "clock_timestamp() AT TIME ZONE 'UTC'",
                )))
                .filter(tasks::execution_deadline_at.gt(sql::<Nullable<Timestamp>>(
                    "clock_timestamp() AT TIME ZONE 'UTC'",
                )))
                .filter(tasks::cancel_requested_at.is_null()),
        )
        .set((
            tasks::status.eq("waiting"),
            tasks::task_checkpoint.eq(Some(checkpoint.encoded())),
            tasks::wait_token.eq(Some(token)),
            tasks::lease_token.eq::<Option<uuid::Uuid>>(None),
            tasks::lease_expires_at.eq::<Option<chrono::NaiveDateTime>>(None),
            tasks::updated_at.eq(now),
        ))
        .returning(TaskRow::as_returning())
        .get_result::<TaskRow>(connection)
        .await
        .map_err(PostgresStorageError::from)
    };
    let row = match &archive {
        Some((permit, _)) => {
            runtime
                .with_history_archive_transaction(permit, wait)
                .await?
        }
        None => runtime.with_transaction(wait).await?,
    };
    let token = StorageTaskWaitToken::try_new(token.to_string())
        .map_err(|error| PostgresStorageError::invalid_persisted_value("task wait token", error))?;
    crate::validate_persisted(
        "task wait",
        StorageTaskWait::try_new(row.into_storage()?, token),
    )
}

pub async fn resume_task(
    runtime: &PostgresRuntime,
    request: StorageTaskResumeRequest,
) -> Result<StorageTaskResumeOutcome, PostgresStorageError> {
    let token = uuid::Uuid::parse_str(request.token().adapter_value()).map_err(|_| {
        PostgresStorageError::invalid_input("Task wait token is not valid for this backend")
    })?;
    runtime
        .with_transaction(async move |connection| {
            use crate::schema::tasks::dsl as tasks;
            // A stop can turn a wake into a receipt settlement. Acquire the
            // coordinator before capacity and the waiting task in that order.
            super::task_retention::lock_on(connection).await?;
            diesel::sql_query("SELECT public.hubuum_task_capacity_lock()")
                .execute(connection)
                .await?;
            let Some(row) = tasks::tasks
                .filter(tasks::id.eq(request.task_id().id()))
                .filter(tasks::status.eq("waiting"))
                .filter(tasks::wait_token.eq(Some(token)))
                .filter(tasks::deleted_at.is_null())
                .for_update()
                .skip_locked()
                .select(TaskRow::as_select())
                .first::<TaskRow>(connection)
                .await
                .optional()?
            else {
                // A locked matching wait is retryable, not a consumed token.
                // Plain reads do not block the task-first writer that may be
                // waiting for our policy lock.
                let exists = diesel::select(diesel::dsl::exists(
                    tasks::tasks
                        .filter(tasks::id.eq(request.task_id().id()))
                        .filter(tasks::status.eq("waiting"))
                        .filter(tasks::wait_token.eq(Some(token)))
                        .filter(tasks::deleted_at.is_null()),
                ))
                .get_result::<bool>(connection)
                .await?;
                if exists {
                    return Err(PostgresStorageError::conflict(
                        "Task is busy; retry resuming",
                    ));
                }
                return Ok(StorageTaskResumeOutcome::Unchanged);
            };
            resume_on(connection, row).await
        })
        .await
}

const WAITING_ARCHIVE: &str = "kind='archive_query' AND status='waiting' AND deleted_at IS NULL";

pub(super) enum LeasePoll {
    Draining,
    ResumeArchive,
    Ready,
}

/// Recheck maintenance in the fresh snapshot after acquiring capacity.
/// Do not lock or change a waiting task under a lease-only guard. A new
/// transaction must reselect it before any resume or stop decision.
pub(super) async fn lease_poll(
    connection: &mut PostgresConnection,
    kinds: TaskWorkerKinds,
    poll_at: NaiveDateTime,
) -> Result<LeasePoll, PostgresStorageError> {
    use crate::schema::system_maintenance::dsl as maintenance;
    use crate::schema::tasks::dsl as tasks;
    let cutoff = poll_at - HistoryArchiveRetrievalPoll::RECHECK_INTERVAL;
    let due = diesel::dsl::exists(
        tasks::tasks
            .filter(sql::<Bool>(WAITING_ARCHIVE))
            .filter(tasks::archive_wait_started_at.le(cutoff)),
    );
    let (normal, waiting) = maintenance::system_maintenance
        .filter(maintenance::id.eq(1_i16))
        .select((maintenance::state.eq("normal"), due))
        .first::<(bool, bool)>(connection)
        .await?;
    Ok(if !normal {
        LeasePoll::Draining
    } else if waiting && kinds.contains(StorageTaskKind::ArchiveQuery) {
        LeasePoll::ResumeArchive
    } else {
        LeasePoll::Ready
    })
}

/// Recheck one due archive consumer before scheduling. The partial index lets
/// an idle poll stop after the oldest eligible row, even with a large history.
pub(super) async fn resume_due_archive_wait(
    connection: &mut PostgresConnection,
    poll_at: NaiveDateTime,
) -> Result<(), PostgresStorageError> {
    use crate::schema::tasks::dsl as tasks;
    let cutoff = poll_at - HistoryArchiveRetrievalPoll::RECHECK_INTERVAL;
    let row = tasks::tasks
        .filter(sql::<Bool>(WAITING_ARCHIVE))
        .filter(tasks::archive_wait_started_at.le(cutoff))
        .order((tasks::archive_wait_started_at.asc(), tasks::id.asc()))
        .limit(1)
        .for_update()
        .skip_locked()
        .select(TaskRow::as_select())
        .first::<TaskRow>(connection)
        .await
        .optional()?;
    if let Some(row) = row {
        resume_on(connection, row).await?;
    }
    Ok(())
}

/// Revisit only the oldest due published assignment for the filesystem opened
/// by this worker. Its wait keeps the same reservation, checkpoint and deadline.
pub(super) async fn resume_due_warm_wait(
    connection: &mut PostgresConnection,
    destination: DestinationId,
) -> Result<(), PostgresStorageError> {
    use crate::schema::tasks::dsl as tasks;
    diesel::sql_query("SELECT public.hubuum_task_capacity_lock()")
        .execute(connection)
        .await?;
    let cutoff =
        database_now(connection).await? - HistoryWarmArchiveTask::RETIREMENT_RECHECK_INTERVAL;
    let row = tasks::tasks
        .filter(
            sql::<Bool>(
                "kind='history_expiry' AND status='waiting' AND deleted_at IS NULL
             AND request_payload->>'action'='archive_selected_warm_history'
             AND request_payload->'version'='3'::jsonb
             AND task_checkpoint::jsonb->>'format'='hubuum.history_archive_published'
             AND task_checkpoint::jsonb->'version'='1'::jsonb
             AND request_payload #>> '{sample,destination}' = ",
            )
            .bind::<Text, _>(String::from(destination)),
        )
        .filter(tasks::archive_wait_started_at.le(cutoff))
        .order((tasks::archive_wait_started_at.asc(), tasks::id.asc()))
        .limit(1)
        .for_update()
        .skip_locked()
        .select(TaskRow::as_select())
        .first::<TaskRow>(connection)
        .await
        .optional()?;
    if let Some(row) = row {
        resume_on(connection, row).await?;
    }
    Ok(())
}

/// Caller holds capacity and the matching task row; history recovery also holds
/// authority before both. Preserve the pinned deadline and original checkpoint.
pub(super) async fn resume_on(
    connection: &mut PostgresConnection,
    row: TaskRow,
) -> Result<StorageTaskResumeOutcome, PostgresStorageError> {
    use crate::schema::tasks::dsl as tasks;
    let now = database_now(connection).await?;
    if let Some(reason) = row
        .control(stored_task_kind(&row)?)?
        .stop_reason(now.and_utc())
    {
        let provenance = system_provenance(&row)?;
        let stopped = finish_stopped_on(connection, row, reason, &provenance).await?;
        return Ok(StorageTaskResumeOutcome::Stopped(stopped.into_storage()?));
    }
    if !maintenance_is_normal(connection).await? {
        return Err(PostgresStorageError::unavailable(
            "Task resumption is paused during maintenance",
        ));
    }
    append_task_lifecycle_event(
        connection,
        &row,
        StorageTaskEventInput::new("queued", "Task resumed from durable checkpoint"),
        &system_provenance(&row)?,
    )
    .await?;
    let resumed = diesel::update(tasks::tasks.filter(tasks::id.eq(row.id)))
        .set((
            tasks::status.eq("queued"),
            tasks::wait_token.eq::<Option<uuid::Uuid>>(None),
            tasks::updated_at.eq(now),
        ))
        .returning(TaskRow::as_returning())
        .get_result::<TaskRow>(connection)
        .await?;
    crate::worker_notifications::notify_task_queue(connection, row.id).await?;
    Ok(StorageTaskResumeOutcome::Queued(resumed.into_storage()?))
}

/// Take computed-class locks before task/state locks, matching definition
/// changes. A task whose active class link has disappeared needs no cleanup lock.
pub(super) async fn lock_reindex_cleanup(
    connection: &mut PostgresConnection,
    task_ids: &[i32],
) -> Result<(), PostgresStorageError> {
    use crate::schema::class_computation_state::dsl as state;
    if task_ids.is_empty() {
        return Ok(());
    }
    let classes = state::class_computation_state
        .filter(
            state::active_task_id.eq_any(task_ids.iter().copied().map(Some).collect::<Vec<_>>()),
        )
        .select(state::class_id)
        .order(state::class_id.asc())
        .load::<i32>(connection)
        .await?;
    for class in classes {
        super::computed_materialization::acquire_computed_class_shared_lock(connection, class)
            .await?;
    }
    Ok(())
}

pub async fn begin_remote_dispatch(
    runtime: &PostgresRuntime,
    request: StorageTaskRemoteDispatch,
) -> Result<(), PostgresStorageError> {
    let (lease, target) = request.into_parts();
    let claimed = claimed_task(&lease)?;
    runtime
        .with_transaction(async move |connection| {
            require_claimed_execution(connection, claimed).await?;
            let row = live_claimed_task(connection, claimed).await?;
            if stored_task_kind(&row)? != StorageTaskKind::RemoteCall {
                return Err(PostgresStorageError::invalid_input(
                    "Only remote-call tasks may dispatch HTTP requests",
                ));
            }
            let now = database_now(connection).await?;
            if let Some(reason) = row
                .control(StorageTaskKind::RemoteCall)?
                .stop_reason(now.and_utc())
            {
                return Err(PostgresStorageError::task_stopped(reason));
            }
            if row.remote_dispatched_at.is_some() {
                return Err(PostgresStorageError::conflict(
                    "Remote dispatch was already admitted; automatic replay is forbidden",
                ));
            }
            super::task_execution::persist_remote_dispatch(connection, row.id, target).await?;
            use crate::schema::tasks::dsl as tasks;
            diesel::update(tasks::tasks.filter(tasks::id.eq(row.id)))
                .set(tasks::remote_dispatched_at.eq(Some(now)))
                .execute(connection)
                .await?;
            Ok(())
        })
        .await
}

pub async fn request_task_cancellation(
    runtime: &PostgresRuntime,
    request: StorageTaskCancellationRequest,
) -> Result<StorageTaskCancellationOutcome, PostgresStorageError> {
    runtime.with_control_transaction(async move |connection| {
        super::task_retention::lock_on(connection).await?;
        use crate::schema::tasks::dsl as tasks;
        if request.kind() == StorageTaskKind::Reindex {
            lock_reindex_cleanup(connection, &[request.task_id().id()]).await?;
        }
        // A non-key lock does not conflict with import receipt foreign keys.
        // The commit fence acquires the same lock to order commit vs request.
        let row = tasks::tasks.filter(tasks::id.eq(request.task_id().id()))
            .filter(tasks::deleted_at.is_null()).for_no_key_update()
            .select(TaskRow::as_select()).first::<TaskRow>(connection).await?;
        let projected = row.clone().into_storage()?;
        if request.identity().is_some() && projected.identity() != request.identity() {
            return Err(PostgresStorageError::not_found("Task not found"));
        }
        if row.kind != request.kind().as_str()
            || row.submitted_by != request.submitted_by().map(|id| id.id()) {
            return Err(PostgresStorageError::conflict("Task ownership changed; authorize cancellation again"));
        }
        if projected.status().is_terminal() || projected.control().cancellation().is_some() {
            return Ok(StorageTaskCancellationOutcome::new(projected, StorageTaskCancellationChange::Unchanged));
        }
        if request.required_status().is_some_and(|status| status != projected.status()) {
            return Err(PostgresStorageError::conflict("Task status no longer matches expected_status"));
        }
        let now = database_now(connection).await?;
        let row = diesel::update(tasks::tasks.filter(tasks::id.eq(row.id)))
            .set((tasks::cancel_requested_at.eq(Some(now)),
                tasks::cancel_requested_by.eq(request.event_context().actor_user_id().map(|id| id.id())),
                tasks::cancel_reason.eq(request.cancellation_reason().map(|reason| reason.as_str())),
                tasks::updated_at.eq(now)))
            .returning(TaskRow::as_returning()).get_result::<TaskRow>(connection).await?;
        let provenance = request.event_context().mutation_provenance();
        if matches!(projected.status(), StorageTaskStatus::Queued | StorageTaskStatus::Waiting) {
            let reason = row.control(request.kind())?.stop_reason(now.and_utc()).expect("persisted cancellation has a cause");
            let stopped = finish_stopped_on(connection, row, reason, provenance).await?;
            let change = if projected.status() == StorageTaskStatus::Waiting {
                StorageTaskCancellationChange::CancelledWaiting
            } else {
                StorageTaskCancellationChange::CancelledQueued
            };
            return Ok(StorageTaskCancellationOutcome::new(stopped.into_storage()?, change));
        }
        append_task_lifecycle_event(connection, &row,
            StorageTaskEventInput::new("cancel_requested", "Task cancellation requested")
                .with_data(Some(json!({"reason": "cancel_requested", "cancel_requested_by": row.cancel_requested_by}))),
            provenance).await?;
        Ok(StorageTaskCancellationOutcome::new(row.into_storage()?, StorageTaskCancellationChange::Requested))
    }).await
}

pub async fn admit_task_execution(
    runtime: &PostgresRuntime,
    request: StorageTaskExecutionAdmission,
) -> Result<StorageTaskExecutionObservation, PostgresStorageError> {
    let (lease, limit) = request.into_parts();
    let claimed = claimed_task(&lease)?;
    runtime
        .with_transaction(async move |connection| {
            require_claimed_execution(connection, claimed).await?;
            let row = live_claimed_task(connection, claimed).await?;
            let kind = stored_task_kind(&row)?;
            let now = database_now(connection).await?;
            if row.execution_deadline_at.is_some() {
                return Ok::<_, PostgresStorageError>(StorageTaskExecutionObservation::new(
                    row.control(kind)?,
                    now.and_utc(),
                ));
            }
            let duration = chrono::Duration::from_std(limit.duration()).map_err(|_| {
                PostgresStorageError::invalid_input("Execution duration is out of range")
            })?;
            // Anchor to the persisted first claim, so initialization cannot extend
            // execution by waiting behind database locks.
            let started = row.started_at.unwrap_or(now);
            let deadline = started.checked_add_signed(duration).ok_or_else(|| {
                PostgresStorageError::invalid_input("Execution deadline is out of range")
            })?;
            use crate::schema::tasks::dsl as tasks;
            let row = diesel::update(tasks::tasks.filter(tasks::id.eq(row.id)))
                .set(tasks::execution_deadline_at.eq(Some(deadline)))
                .returning(TaskRow::as_returning())
                .get_result::<TaskRow>(connection)
                .await?;
            Ok(StorageTaskExecutionObservation::new(
                row.control(kind)?,
                now.and_utc(),
            ))
        })
        .await
}

pub async fn poll_task_execution(
    runtime: &PostgresRuntime,
    lease: StorageTaskLease,
) -> Result<StorageTaskExecutionObservation, PostgresStorageError> {
    let claimed = claimed_task(&lease)?;
    runtime
        .with_task_lease_connection(async move |connection| {
            use crate::schema::tasks::dsl as tasks;
            let now = database_now(connection).await?;
            let row = tasks::tasks
                .filter(tasks::id.eq(claimed.id))
                .filter(tasks::lease_token.eq(Some(claimed.token)))
                .filter(tasks::lease_expires_at.gt(Some(now)))
                .filter(tasks::status.eq_any(["validating", "running"]))
                .select(TaskRow::as_select())
                .first::<TaskRow>(connection)
                .await?;
            Ok::<_, PostgresStorageError>(StorageTaskExecutionObservation::new(
                row.control(stored_task_kind(&row)?)?,
                now.and_utc(),
            ))
        })
        .await
}

pub async fn acknowledge_task_stop(
    runtime: &PostgresRuntime,
    lease: StorageTaskLease,
) -> Result<StorageTask, PostgresStorageError> {
    let claimed = claimed_task(&lease)?;
    let row = runtime
        .with_control_transaction(async move |connection| {
            super::task_retention::lock_on(connection).await?;
            lock_reindex_cleanup(connection, &[claimed.id]).await?;
            let row = live_claimed_task(connection, claimed).await?;
            let control = row.control(stored_task_kind(&row)?)?;
            let now = database_now(connection).await?;
            let reason = control.stop_reason(now.and_utc()).ok_or_else(|| {
                PostgresStorageError::conflict(
                    "Task has no cancellation request or expired deadline",
                )
            })?;
            let provenance = system_provenance(&row)?;
            finish_stopped_on(connection, row, reason, &provenance).await
        })
        .await?;
    row.into_storage()
}

/// Caller owns the task row and (for a worker) has verified the live lease.
/// The task, domain checkpoint cleanup and lifecycle event commit together.
pub(super) async fn finish_stopped_on(
    connection: &mut PostgresConnection,
    row: TaskRow,
    reason: TaskStopReason,
    provenance: &MutationProvenance,
) -> Result<TaskRow, PostgresStorageError> {
    use crate::schema::tasks::dsl as tasks;
    let kind = stored_task_kind(&row)?;
    let counts = if kind == StorageTaskKind::Import {
        import_result_counts_connection(connection, row.id).await?
    } else {
        crate::validate_persisted(
            "stopped task counts",
            StorageTaskResultCounts::try_new(
                row.processed_items,
                row.success_items,
                row.failed_items,
            ),
        )?
    };
    let completed_import = kind == StorageTaskKind::Import
        && (row.import_effects_committed_at.is_some()
            || (counts.processed() > 0 && counts.processed() == row.total_items));
    let status = if completed_import {
        if counts.failed() == 0 {
            StorageTaskStatus::Succeeded
        } else if counts.succeeded() > 0 {
            StorageTaskStatus::PartiallySucceeded
        } else {
            StorageTaskStatus::Failed
        }
    } else {
        StorageTaskStatus::Cancelled
    };
    let unattempted = row.total_items.saturating_sub(counts.processed()).max(0);
    // A claim from an older worker has no dispatch protocol evidence. Absence
    // of that evidence must never be presented as proof of remote rollback.
    let remote_possible = kind == StorageTaskKind::RemoteCall
        && (row.remote_dispatched_at.is_some()
            || (row.execution_deadline_at.is_none()
                && (row.started_at.is_some() || row.attempt_count > 0)));
    let summary = if completed_import {
        "Import effects committed before cancellation could stop execution".to_string()
    } else if kind == StorageTaskKind::Import {
        format!(
            "Task stopped: {}; {} committed/successful items, {} failed, {} unattempted",
            reason.as_str(),
            counts.succeeded(),
            counts.failed(),
            unattempted
        )
    } else if remote_possible {
        format!(
            "Task stopped: {}; remote side effects may have occurred; do not retry without reconciliation",
            reason.as_str()
        )
    } else {
        format!("Task stopped: {}", reason.as_str())
    };

    if status == StorageTaskStatus::Cancelled {
        match kind {
            StorageTaskKind::Reindex => {
                super::task_execution::mark_recovered_reindex_failed_on_connection(
                    connection, row.id, &summary,
                )
                .await?
            }
            StorageTaskKind::SchemaValidation => {
                super::schema_evolution::mark_schema_work_cancelled_on(
                    connection,
                    TaskId::new(row.id)?,
                )
                .await?
            }
            StorageTaskKind::SchemaProfiling => {
                diesel::delete(
                    crate::schema::schema_profile_outputs::table
                        .filter(crate::schema::schema_profile_outputs::task_id.eq(row.id)),
                )
                .execute(connection)
                .await?;
            }
            StorageTaskKind::Export => {
                diesel::delete(
                    crate::schema::export_task_outputs::table
                        .filter(crate::schema::export_task_outputs::task_id.eq(row.id)),
                )
                .execute(connection)
                .await?;
            }
            StorageTaskKind::Backup => {
                diesel::delete(
                    crate::schema::backup_task_outputs::table
                        .filter(crate::schema::backup_task_outputs::task_id.eq(row.id)),
                )
                .execute(connection)
                .await?;
            }
            StorageTaskKind::RemoteCall => {
                diesel::sql_query("UPDATE remote_call_results SET error=$2, side_effect_state=CASE WHEN response_status IS NULL THEN 'possibly_sent' ELSE 'response_received' END WHERE task_id=$1")
                    .bind::<Integer,_>(row.id).bind::<Text,_>(&summary).execute(connection).await?;
            }
            StorageTaskKind::Import
            | StorageTaskKind::ArchiveQuery
            | StorageTaskKind::HistoryExpiry => {}
        }
    }
    if kind == StorageTaskKind::Import && unattempted > 0 {
        // Planning order and execution order can differ. Report an exact
        // aggregate for work with no receipt, without inventing item identities.
        diesel::sql_query("INSERT INTO import_task_results (task_id, entity_kind, action, outcome, details) VALUES ($1, 'task', 'not_attempted', 'unattempted', $2)")
            .bind::<Integer,_>(row.id).bind::<diesel::sql_types::Jsonb,_>(json!({"count": unattempted, "reason": reason.as_str()})).execute(connection).await?;
    }
    append_task_lifecycle_event(
        connection,
        &row,
        StorageTaskEventInput::new(status.as_str(), &summary).with_data(Some(json!({
            "reason": reason.as_str(), "cancel_requested_by": row.cancel_requested_by,
            "cancel_requested_at": row.cancel_requested_at,
            "processed_items": counts.processed(), "success_items": counts.succeeded(),
            "failed_items": counts.failed(), "unattempted_items": unattempted,
            "remote_side_effects_possible": remote_possible,
            "effects_committed": completed_import,
        }))),
        provenance,
    )
    .await?;
    let at = terminal_task_time(connection).await?;
    let settled = diesel::update(tasks::tasks.filter(tasks::id.eq(row.id)))
        .set((
            tasks::status.eq(status.as_str()),
            tasks::summary.eq(Some(summary)),
            tasks::terminal_reason
                .eq((status == StorageTaskStatus::Cancelled).then_some(reason.as_str())),
            tasks::processed_items.eq(counts.processed()),
            tasks::success_items.eq(counts.succeeded()),
            tasks::failed_items.eq(counts.failed()),
            tasks::finished_at.eq(Some(at)),
            tasks::updated_at.eq(at),
            tasks::request_payload.eq::<Option<serde_json::Value>>(None),
            tasks::request_redacted_at.eq(Some(at)),
            tasks::lease_token.eq::<Option<uuid::Uuid>>(None),
            tasks::lease_expires_at.eq::<Option<chrono::NaiveDateTime>>(None),
        ))
        .returning(TaskRow::as_returning())
        .get_result::<TaskRow>(connection)
        .await?;
    if kind == StorageTaskKind::ArchiveQuery {
        let evidence =
            super::task_retention::task_identity_evidence_on(connection, settled.id).await?;
        if let Some(event) =
            evidence.archive_request_stopped_event(at.and_utc(), reason, provenance.actor_kind())?
        {
            super::event_record::append_archive_request_event(connection, event).await?;
        }
    }
    super::task_retention::settle_on(connection, &settled).await?;
    Ok(settled)
}
