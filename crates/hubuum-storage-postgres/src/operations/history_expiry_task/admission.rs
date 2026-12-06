//! Shared exact-scope admission under history authority and task capacity locks.
mod migration;
use super::super::task_execution::maintenance_is_normal;
use super::super::task_rows::TaskRow;
use super::*;
use diesel::sql_types::Jsonb;
use hubuum_storage_core::{
    HistoryExpiryTaskAdmission, HistoryExpiryTaskPayload, HistoryExpiryTaskSubmission,
    HistoryLifecycleSnapshot, HistoryPolicyKey, StorageTask,
};
use hubuum_storage_core::{
    HistoryLifecycleQueuePayload, HistoryWarmArchiveSubmission, HistoryWarmArchiveTask,
};
pub(crate) use migration::{handoff_migration_on, reserve_migration_on, submit_migration_on};

pub(crate) async fn submit(
    runtime: &PostgresRuntime,
    scope: StorageExecutionPermit,
    request: HistoryExpiryTaskSubmission,
) -> Result<HistoryExpiryTaskAdmission, PostgresStorageError> {
    runtime
        .with_history_control_transaction(scope, async move |connection| {
            let snapshot = crate::backend::capture_history_lifecycle_on(connection).await?;
            request.validate(&snapshot)?;
            lock_admission(connection).await?;
            if let Some(submitter) = request.submitter() {
                request.validate_principal(&principal_evidence(connection, submitter).await?)?;
            }
            let key = request.payload().scan().key();
            if !snapshot.control().retains_scope(key.scope())
                && !crate::backend::history_scope_known_on(connection, key.scope()).await?
            {
                return Err(PostgresStorageError::not_found(
                    "History policy scope was not found",
                ));
            }
            if let Some(task) = active_on(connection, key, &snapshot).await? {
                return Ok(HistoryExpiryTaskAdmission::new(task, false));
            }
            for intent in snapshot.control().authority().expiry().intents() {
                if intent.manifest().key() == key
                    && let Some(task) =
                        super::recovery::recover_on(connection, intent.manifest().identity())
                            .await?
                    && !task.status().is_terminal()
                {
                    return Ok(HistoryExpiryTaskAdmission::new(task, true));
                }
            }
            let task = super::recovery::create_on(
                connection,
                HistoryLifecycleQueuePayload::Expiry(request.payload()),
                request.submitter(),
                0,
                0,
            )
            .await?;
            Ok(HistoryExpiryTaskAdmission::new(task, true))
        })
        .await
}

pub(super) async fn active_on(
    connection: &mut crate::PostgresConnection,
    key: HistoryPolicyKey,
    snapshot: &HistoryLifecycleSnapshot,
) -> Result<Option<StorageTask>, PostgresStorageError> {
    let key = serde_json::to_value(key)
        .map_err(|error| PostgresStorageError::invalid_persisted_value("history scope", error))?;
    let id = diesel::sql_query("SELECT id FROM public.tasks WHERE kind='history_expiry' AND status IN ('queued','validating','running','waiting') AND coalesce(nullif(discovery_metadata #> '{data,admission_scope}','null'::jsonb),request_payload #> '{scan,key}')=$1 LIMIT 1")
        .bind::<Jsonb,_>(key).get_result::<super::recovery::TaskIdRow>(connection).await.optional()?;
    let Some(id) = id else {
        return Ok(None);
    };
    let row = lock_owner(connection, id.id).await?;
    let stored = row.clone().into_storage()?;
    let payload = HistoryExpiryTaskPayload::decode(
        stored
            .request_payload()
            .ok_or_else(|| PostgresStorageError::conflict("History task payload is absent"))?,
    )?;
    if payload.application().incarnation() != snapshot.fence().incarnation()
        || payload.application().revision() as u64 != snapshot.fence().deletion_revision().value()
    {
        return Err(PostgresStorageError::conflict(
            "Active history task belongs to another application image",
        ));
    }
    if let Some(reason) = stored
        .control()
        .stop_reason(database_now(connection).await?.and_utc())
    {
        let provenance = super::super::task_execution::system_provenance(&row)?;
        super::super::task_control::finish_stopped_on(connection, row, reason, &provenance).await?;
        return Ok(None);
    }
    checkpoint_for(connection, &row).await?;
    Ok(Some(row.into_storage()?))
}

async fn lock_admission(
    connection: &mut crate::PostgresConnection,
) -> Result<(), PostgresStorageError> {
    diesel::sql_query("SELECT public.hubuum_task_capacity_lock()")
        .execute(connection)
        .await?;
    if !maintenance_is_normal(connection).await? {
        return Err(PostgresStorageError::unavailable(
            "History task admission is paused during maintenance",
        ));
    }
    Ok(())
}

async fn principal_evidence(
    connection: &mut crate::PostgresConnection,
    submitter: hubuum_domain::PrincipalId,
) -> Result<StorageIdentityEvidence, PostgresStorageError> {
    use crate::schema::principals;
    let raw = principals::table
        .filter(principals::id.eq(submitter.id()))
        .select(principals::logical_identity)
        .first::<Option<serde_json::Value>>(connection)
        .await?
        .ok_or_else(|| {
            PostgresStorageError::conflict("History initiating principal is unresolved")
        })?;
    serde_json::from_value(raw)
        .map_err(|error| PostgresStorageError::invalid_persisted_value("history principal", error))
}

pub(crate) async fn submit_warm(
    runtime: &PostgresRuntime,
    scope: StorageExecutionPermit,
    request: HistoryWarmArchiveSubmission,
) -> Result<HistoryExpiryTaskAdmission, PostgresStorageError> {
    runtime
        .with_transaction(async move |connection| {
            submit_warm_on(connection, &scope, &request).await
        })
        .await
}

async fn submit_warm_on(
    connection: &mut crate::PostgresConnection,
    scope: &StorageExecutionPermit,
    request: &HistoryWarmArchiveSubmission,
) -> Result<HistoryExpiryTaskAdmission, PostgresStorageError> {
    use crate::backend::history_archive::{
        has_catalogued_version, require_publishable_warm_source, warm_candidate_on,
    };
    #[cfg(feature = "integration-test-support")]
    crate::reach_fault_point(
        crate::PostgresFaultPoint::WarmArchiveBeforeAdmissionLock,
        Some(connection),
    )
    .await?;
    lock_admission(connection).await?;
    // A concurrent submission can win this lock and create the assignment.
    // Sample policy and its clock after that commit so both requests can
    // validate the same assignment without extending its original cutoff.
    let snapshot = crate::backend::capture_history_lifecycle_on(connection).await?;
    if let Some(submitter) = request.submitter() {
        request.validate_principal(&principal_evidence(connection, submitter).await?)?;
    }
    let target = request.target();
    let selected = request.select(&snapshot, &warm_candidate_on(connection, target).await?)?;
    let encoded_target = serde_json::to_value(target).map_err(|error| {
        PostgresStorageError::invalid_persisted_value("warm archive target", error)
    })?;
    let id = diesel::sql_query(
        "SELECT id FROM public.tasks WHERE kind='history_expiry'
         AND status IN ('queued','validating','running','waiting')
         AND request_payload->>'action'='archive_selected_warm_history'
         AND request_payload #> '{sample,target}'=$1 LIMIT 1",
    )
    .bind::<Jsonb, _>(encoded_target)
    .get_result::<super::recovery::TaskIdRow>(connection)
    .await
    .optional()?;
    if let Some(id) = id {
        let row = lock_owner(connection, id.id).await?;
        let stored = row.clone().into_storage()?;
        let evidence = super::task_evidence(connection, id.id).await?;
        let work = HistoryWarmArchiveTask::from_task(&stored, &evidence)?.ok_or_else(|| {
            PostgresStorageError::conflict("Active owner is not an archive movement")
        })?;
        if let Some(reason) = stored
            .control()
            .stop_reason(database_now(connection).await?.and_utc())
        {
            let provenance = super::super::task_execution::system_provenance(&row)?;
            super::super::task_control::finish_stopped_on(connection, row, reason, &provenance)
                .await?;
        } else {
            work.validate_selection(&selected)?;
            return Ok(HistoryExpiryTaskAdmission::new(stored, false));
        }
    }
    if has_catalogued_version(connection, target, scope).await? {
        return Err(PostgresStorageError::conflict(
            "Version already has a catalogued archive",
        ));
    }
    require_publishable_warm_source(connection, target).await?;
    let work = request.assign(&selected)?;
    let task = super::recovery::create_on(
        connection,
        HistoryLifecycleQueuePayload::WarmArchive(&work),
        request.submitter(),
        1,
        0,
    )
    .await?;
    Ok(HistoryExpiryTaskAdmission::new(task, true))
}

async fn lock_owner(
    connection: &mut crate::PostgresConnection,
    id: i32,
) -> Result<TaskRow, PostgresStorageError> {
    use crate::schema::tasks::dsl as tasks;
    tasks::tasks
        .filter(tasks::id.eq(id))
        .for_update()
        .skip_locked()
        .select(TaskRow::as_select())
        .first::<TaskRow>(connection)
        .await
        .optional()?
        .ok_or_else(|| {
            PostgresStorageError::conflict("History task owner is busy; retry admission")
        })
}
