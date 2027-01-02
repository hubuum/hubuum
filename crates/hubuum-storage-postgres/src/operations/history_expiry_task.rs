//! Exact task ownership and native admission share one authority transaction.
mod admission;
pub(crate) use admission::{
    handoff_migration_on, reserve_migration_on, submit, submit_migration_on, submit_warm,
};
mod recovery;
pub(crate) use recovery::recover;

use diesel::dsl::sql;
use diesel::prelude::*;
use diesel::sql_types::{Nullable, Timestamp};
use diesel_async::RunQueryDsl;
use hubuum_storage_core::{
    HistoryExpiryRunTransition, HistoryExpiryTaskCheckpoint, HistoryExpiryTaskRequest,
    HistoryWarmArchiveTask, HistoryWarmMigrationTask, StorageExecutionPermit,
    StorageIdentityEvidence, StorageRecordIdentity, StorageTask, StorageTaskEventInput,
};
use uuid::Uuid;

use super::database_now;
use super::event_record::append_retained_lifecycle_event;
use super::task_execution::{
    append_task_lifecycle_event, claimed_task, require_claimed_execution, runnable_claimed_task,
    worker_provenance,
};
use crate::{PostgresRuntime, PostgresStorageError};

pub(crate) async fn process(
    runtime: &PostgresRuntime,
    scope: StorageExecutionPermit,
    request: HistoryExpiryTaskRequest,
) -> Result<HistoryExpiryTaskCheckpoint, PostgresStorageError> {
    let claimed = claimed_task(request.lease())?;
    runtime
        .with_history_control_transaction(scope, async move |connection| {
            // History authority precedes policy/accounting, task and source locks.
            // Do not wait for a writer holding the task before its accounting lock.
            diesel::sql_query("SELECT public.hubuum_task_capacity_lock()")
                .execute(connection)
                .await?;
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
                return Err(PostgresStorageError::conflict(
                    "Task is busy; retry expiry checkpointing",
                ));
            }
            require_claimed_execution(connection, claimed).await?;
            let row = runnable_claimed_task(connection, claimed).await?;
            let stored = row.clone().into_storage()?;
            if stored.control().deadline().is_none() {
                return Err(PostgresStorageError::conflict(
                    "History expiry requires a pinned task deadline",
                ));
            }
            let checkpoint = checkpoint_for(connection, &row).await?;
            let snapshot = crate::backend::capture_history_lifecycle_on(connection).await?;
            let (next, total, removed, scanned, oversized_source_rows, size_accounting_unavailable) = if checkpoint.admitted() {
                let total = checkpoint.retained_manifest(&snapshot)?.members().len() as i32;
                match request.protection() {
                    Some(protection) => {
                        let (next, removed) = crate::backend::remove_history_expiry_on(connection, &checkpoint, protection, &snapshot).await?;
                        (next, total, removed, 0, 0, false)
                    }
                    None if stored.checkpoint().is_none() => {
                        let removed = snapshot.control().authority().expiry().intent(checkpoint.batch()).expect("validated retained manifest").removals().len() as u32;
                        (checkpoint, total, removed, 0, 0, false)
                    }
                    None => return Ok(checkpoint),
                }
            } else {
                // A retained original admission without its checkpoint is corruption or
                // incomplete recovery, never permission to create a replacement batch.
                if stored.checkpoint().is_none()
                    && snapshot
                        .control()
                        .authority()
                        .expiry()
                        .intents()
                        .iter()
                        .any(|intent| {
                            intent.manifest().run()
                                == Uuid::from_bytes(*checkpoint.task_identity().as_bytes())
                        })
                {
                    return Err(PostgresStorageError::unavailable(
                        "Recover the original history expiry task checkpoint",
                    ));
                }
                let Some(selection) = checkpoint.selection_request(snapshot.fence())? else {
                    return Ok(checkpoint);
                };
                request.require_selection_authorization(&checkpoint)?;
                let page = crate::backend::admit_history_expiry_on(connection, selection).await?;
                let total = page.manifest().map_or(0, |manifest| manifest.members().len() as i32);
                (checkpoint.record_page(&page)?, total, 0, page.scanned(), page.oversized_source_rows(), page.accounting_unavailable())
            };
            let encoded = next.encode()?;
            append_task_lifecycle_event(
                connection,
                &row,
                StorageTaskEventInput::new("running",
                    if size_accounting_unavailable { "History expiry warning: complete size accounting unavailable; only independent age eligibility considered" } else if oversized_source_rows > 0 { "History expiry warning: source rows exceeding input or identity budgets remain deferred" } else { "History expiry continuation committed" })
                    .with_data(Some(serde_json::json!({
                        "batch": next.batch(), "admitted": next.admitted(),
                        "pass_finished": next.pass_finished(), "finished": next.finished(), "removed": removed, "scanned": scanned,
                        "oversized_source_rows": oversized_source_rows,
                        "size_accounting_unavailable": size_accounting_unavailable,
                    }))),
                &worker_provenance(&row)?,
            )
            .await?;
            runnable_claimed_task(connection, claimed).await?;
            let now = database_now(connection).await?;
            diesel::update(
                tasks::tasks
                    .filter(tasks::id.eq(claimed.id))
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
                tasks::status.eq("running"),
                tasks::total_items.eq(total),
                tasks::processed_items.eq(removed as i32),
                tasks::success_items.eq(removed as i32),
                tasks::failed_items.eq(0),
                tasks::task_checkpoint.eq(Some(encoded.encoded())),
                tasks::updated_at.eq(now),
            ))
            .returning(tasks::id)
            .get_result::<i32>(connection)
            .await?;
            Ok::<_, PostgresStorageError>(next)
        })
        .await
}

pub(super) async fn checkpoint_for(
    connection: &mut crate::PostgresConnection,
    row: &super::task_rows::TaskRow,
) -> Result<HistoryExpiryTaskCheckpoint, PostgresStorageError> {
    let evidence = task_evidence(connection, row.id).await?;
    HistoryExpiryTaskCheckpoint::from_task(&row.clone().into_storage()?, &evidence)
        .map_err(Into::into)
}

pub(super) async fn validated_task_checkpoint(
    connection: &mut crate::PostgresConnection,
    row: &super::task_rows::TaskRow,
) -> Result<Option<hubuum_storage_core::StorageTaskCheckpoint>, PostgresStorageError> {
    let stored = row.clone().into_storage()?;
    let evidence = task_evidence(connection, row.id).await?;
    checkpoint_from_task(&stored, &evidence)
}

fn checkpoint_from_task(
    stored: &StorageTask,
    evidence: &StorageIdentityEvidence,
) -> Result<Option<hubuum_storage_core::StorageTaskCheckpoint>, PostgresStorageError> {
    if HistoryWarmArchiveTask::from_task(stored, evidence)?.is_some()
        || HistoryWarmMigrationTask::from_task(stored, evidence)?.is_some()
    {
        return Ok(stored.checkpoint().cloned());
    }
    Ok(Some(
        HistoryExpiryTaskCheckpoint::from_task(stored, evidence)?.encode()?,
    ))
}

async fn append_run_event(
    connection: &mut crate::PostgresConnection,
    task: &StorageTask,
    evidence: &StorageIdentityEvidence,
    transition: HistoryExpiryRunTransition,
    at: chrono::DateTime<chrono::Utc>,
) -> Result<(), PostgresStorageError> {
    if let Some(event) = transition.event(task, evidence, at)? {
        append_retained_lifecycle_event(connection, &event).await?;
    }
    Ok(())
}

/// Use the locked task before terminal settlement redacts its input and checkpoint.
pub(super) async fn append_run_outcome(
    connection: &mut crate::PostgresConnection,
    row: &super::task_rows::TaskRow,
    transition: HistoryExpiryRunTransition,
    at: chrono::NaiveDateTime,
) -> Result<(), PostgresStorageError> {
    let task = row.clone().into_storage()?;
    if !HistoryExpiryRunTransition::applies_to(&task) {
        return Ok(());
    }
    let evidence = task_evidence(connection, row.id).await?;
    append_run_event(connection, &task, &evidence, transition, at.and_utc()).await
}

async fn warm_source_retired(
    connection: &mut crate::PostgresConnection,
    id: i32,
    lease: Uuid,
) -> Result<bool, PostgresStorageError> {
    use diesel::sql_types::{Bool, Integer, Uuid as SqlUuid};
    Ok(diesel::select(
        sql::<Bool>("public.hubuum_history_warm_source_retired(")
            .bind::<Integer, _>(id)
            .sql(",")
            .bind::<SqlUuid, _>(lease)
            .sql(")"),
    )
    .get_result(connection)
    .await?)
}

pub(super) async fn completed_removal_count(
    connection: &mut crate::PostgresConnection,
    row: &super::task_rows::TaskRow,
    lease: Uuid,
) -> Result<i32, PostgresStorageError> {
    let stored = row.clone().into_storage()?;
    let evidence = task_evidence(connection, row.id).await?;
    if let Some(work) = HistoryWarmArchiveTask::from_task(&stored, &evidence)? {
        if stored.checkpoint() != Some(&work.publication_checkpoint()?)
            || !warm_source_retired(connection, row.id, lease).await?
        {
            return Err(PostgresStorageError::conflict(
                "Warm archive task lacks its exact source removal receipt",
            ));
        }
        return Ok(1);
    }
    let checkpoint = HistoryExpiryTaskCheckpoint::from_task(&stored, &evidence)?;
    checkpoint
        .validate_completion(&crate::backend::capture_history_lifecycle_on(connection).await?)?;
    if !checkpoint.finished() {
        return Err(PostgresStorageError::invalid_input(
            "History expiry task cannot complete while its admitted batch remains pending",
        ));
    }
    Ok(checkpoint.removed_count() as i32)
}

/// Recovery can settle the file while an older queue image still has no
/// attempt or deadline. Only an actual claim can adopt its original checkpoint.
pub(super) async fn claim_continuation(
    connection: &mut crate::PostgresConnection,
    row: super::task_rows::TaskRow,
    lease_token: Uuid,
) -> Result<(super::task_rows::TaskRow, Option<StorageRecordIdentity>), PostgresStorageError> {
    use crate::schema::tasks::dsl as tasks;
    use diesel::sql_types::{Integer, Timestamptz, Uuid as SqlUuid};

    let stored = row.clone().into_storage()?;
    let evidence = task_evidence(connection, row.id).await?;
    if let Some(work) = HistoryWarmMigrationTask::from_task(&stored, &evidence)? {
        use diesel::sql_types::{BigInt, Jsonb};
        use hubuum_storage_core::HistoryArchiveCatalogGeneration;
        use hubuum_storage_core::artifacts::ArtifactReference;
        #[derive(QueryableByName)]
        struct Migration {
            #[diesel(sql_type=Timestamptz)]
            deadline: chrono::DateTime<chrono::Utc>,
            #[diesel(sql_type=Nullable<BigInt>)]
            generation: Option<i64>,
            #[diesel(sql_type=Nullable<Jsonb>)]
            reference: Option<serde_json::Value>,
        }
        let retained = diesel::sql_query("SELECT deadline,generation,reference FROM public.hubuum_history_warm_migration_continuation($1,$2)")
            .bind::<Integer,_>(row.id)
            .bind::<SqlUuid,_>(lease_token)
            .get_result::<Migration>(connection).await.optional()?;
        let Some(retained) = retained else {
            work.resume_checkpoint(stored.checkpoint(), None)?;
            return Ok((row, None));
        };
        let publication = match (retained.generation, retained.reference) {
            (None, None) => None,
            (Some(generation), Some(reference)) => Some((
                HistoryArchiveCatalogGeneration::try_from(generation)?,
                serde_json::from_value::<ArtifactReference>(reference).map_err(|error| {
                    PostgresStorageError::invalid_persisted_value(
                        "migration publication reference",
                        error,
                    )
                })?,
            )),
            _ => {
                return Err(PostgresStorageError::conflict(
                    "Incomplete migration publication receipt",
                ));
            }
        };
        let checkpoint = work.resume_checkpoint(
            stored.checkpoint(),
            publication
                .as_ref()
                .map(|(generation, reference)| (*generation, reference)),
        )?;
        if stored.checkpoint() == checkpoint.as_ref()
            && stored
                .control()
                .deadline()
                .is_some_and(|end| end <= retained.deadline)
        {
            return Ok((row, None));
        }
        let deadline = retained.deadline.naive_utc();
        let row = diesel::update(tasks::tasks.find(row.id))
            .set((
                tasks::task_checkpoint.eq(checkpoint.as_ref().map(|saved| saved.encoded())),
                tasks::execution_deadline_at.eq(row
                    .execution_deadline_at
                    .map_or(deadline, |earlier| earlier.min(deadline))),
            ))
            .returning(super::task_rows::TaskRow::as_returning())
            .get_result(connection)
            .await?;
        return Ok((row, None));
    }
    let Some(work) = HistoryWarmArchiveTask::from_task(&stored, &evidence)? else {
        HistoryExpiryTaskCheckpoint::from_task(&stored, &evidence)?.encode()?;
        if row.attempt_count == 1 {
            let started = stored.started_at().ok_or_else(|| {
                PostgresStorageError::database("Claimed history expiry task lacks a start time")
            })?;
            append_run_event(
                connection,
                &stored,
                &evidence,
                HistoryExpiryRunTransition::Started,
                started,
            )
            .await?;
        }
        return Ok((row, None));
    };
    if stored.checkpoint().is_some() {
        let retired = warm_source_retired(connection, row.id, lease_token)
            .await?
            .then_some(work.sample().target());
        return Ok((row, retired));
    }
    let cutoff = diesel::select(
        sql::<Nullable<Timestamptz>>("public.hubuum_history_warm_claim_deadline(")
            .bind::<Integer, _>(row.id)
            .sql(",")
            .bind::<SqlUuid, _>(lease_token)
            .sql(")"),
    )
    .get_result::<Option<chrono::DateTime<chrono::Utc>>>(connection)
    .await?;
    let Some(cutoff) = cutoff else {
        return Ok((row, None));
    };
    let cutoff = cutoff.naive_utc();
    let row = diesel::update(tasks::tasks.find(row.id))
        .set((
            tasks::task_checkpoint.eq(work.publication_checkpoint()?.encoded()),
            tasks::execution_deadline_at.eq(row
                .execution_deadline_at
                .map_or(cutoff, |current| current.min(cutoff))),
        ))
        .returning(super::task_rows::TaskRow::as_returning())
        .get_result(connection)
        .await?;
    let retired = warm_source_retired(connection, row.id, lease_token)
        .await?
        .then_some(work.sample().target());
    Ok((row, retired))
}

async fn task_evidence(
    connection: &mut crate::PostgresConnection,
    id: i32,
) -> Result<StorageIdentityEvidence, PostgresStorageError> {
    use crate::schema::tasks::dsl as tasks;
    let evidence = tasks::tasks
        .filter(tasks::id.eq(id))
        .select(tasks::logical_identity)
        .first::<Option<serde_json::Value>>(connection)
        .await?
        .ok_or_else(|| {
            PostgresStorageError::unavailable("History expiry task identity is absent")
        })?;
    let evidence: StorageIdentityEvidence = serde_json::from_value(evidence).map_err(|error| {
        PostgresStorageError::invalid_persisted_value("expiry task identity", error)
    })?;
    Ok(evidence)
}
