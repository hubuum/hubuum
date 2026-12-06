use super::*;
use crate::PostgresConnection;
use crate::backend::history_archive::archive_execution;
use crate::backend::history_archive::{load_archive_catalog, store_migration_catalog};
use diesel::sql_types::{
    BigInt, Binary, Bool, Integer, Nullable, Text, Timestamptz, Uuid as SqlUuid,
};
use hubuum_storage_core::{
    HISTORY_ARCHIVE_BATCH_BYTES, HistoryArchiveCatalogGeneration, HistoryArchiveExecutionPermit,
    HistoryArchiveMigrationPlan, HistoryExpiryCandidate, HistoryWarmMigrationAttempt,
    HistoryWarmMigrationAttemptRequest, HistoryWarmMigrationPublication,
    HistoryWarmMigrationSources, HistoryWarmMigrationSubmission, HistoryWarmMigrationTask,
    StorageError, history_archive_encoded_bytes,
};

#[derive(QueryableByName)]
struct Dependency {
    #[diesel(sql_type=BigInt)]
    position: i64,
    #[diesel(sql_type=Bool)]
    visible: bool,
    #[diesel(sql_type=Bool)]
    retained: bool,
}

pub(crate) async fn submit_migration_on(
    connection: &mut PostgresConnection,
    permit: &StorageExecutionPermit,
    request: &HistoryWarmMigrationSubmission,
) -> Result<HistoryExpiryTaskAdmission, PostgresStorageError> {
    lock_admission(connection).await?;
    request.validate_principal(&principal_evidence(connection, request.submitter()).await?)?;
    let sources = request.sources();
    let selection = sources.selection();
    let resource = selection.window().resource();
    let catalog = load_archive_catalog(connection, resource, true, permit).await?;
    let plan = selection.confirm(&catalog, permit.fence(), sources.review())?;
    let snapshot = crate::backend::capture_history_lifecycle_on(connection).await?;
    let candidates = current_candidates(connection, sources, &plan).await?;
    let active = diesel::sql_query(
        "SELECT id FROM public.tasks WHERE kind='history_expiry'
         AND request_payload->>'action'='migrate_warm_history'
         AND status IN ('queued','validating','running','waiting')
         AND request_payload #>> '{selection,window,resource}'=$1 LIMIT 1",
    )
    .bind::<Text, _>(Uuid::from_bytes(*resource.as_bytes()).to_string())
    .get_result::<super::super::recovery::TaskIdRow>(connection)
    .await
    .optional()?;
    if let Some(active) = active {
        let row = lock_owner(connection, active.id).await?;
        let stored = row.clone().into_storage()?;
        let evidence = super::super::task_evidence(connection, row.id).await?;
        let work = HistoryWarmMigrationTask::from_task(&stored, &evidence)?.ok_or_else(|| {
            PostgresStorageError::conflict("Active migration assignment is unavailable")
        })?;
        if work.principal() != request.principal()
            || stored
                .control()
                .stop_reason(database_now(connection).await?.and_utc())
                .is_some()
        {
            return Err(PostgresStorageError::conflict(
                "An existing migration still owns this catalog",
            ));
        }
        work.check_current(&plan, &snapshot, &candidates)?;
        return Ok(HistoryExpiryTaskAdmission::new(stored, false));
    }
    let work = HistoryWarmMigrationTask::new(
        request.principal(),
        request.output().clone(),
        &plan,
        &snapshot,
        &candidates,
    )?;
    let task = super::super::recovery::create_on(
        connection,
        HistoryLifecycleQueuePayload::WarmMigration(&work),
        Some(request.submitter()),
        candidates.len() as i32,
        0,
    )
    .await?;
    Ok(HistoryExpiryTaskAdmission::new(task, true))
}

async fn current_candidates(
    connection: &mut PostgresConnection,
    sources: &HistoryWarmMigrationSources,
    plan: &HistoryArchiveMigrationPlan<'_>,
) -> Result<Vec<HistoryExpiryCandidate>, PostgresStorageError> {
    let identities = serde_json::to_value(sources.identities().collect::<Vec<_>>())
        .map_err(|e| PostgresStorageError::invalid_persisted_value("migration identities", e))?;
    let dependencies = diesel::sql_query(
        "SELECT position, public.hubuum_history_version_visible('collection',evidence) AS visible,
                public.hubuum_history_expiry_dependency('collection',evidence) AS retained
            FROM jsonb_array_elements($1) WITH ORDINALITY AS original(evidence,position)
            ORDER BY position",
    )
    .bind::<Jsonb, _>(identities)
    .load::<Dependency>(connection)
    .await?;
    let mut observations = dependencies.into_iter().enumerate();
    Ok(sources.current_candidates(plan, |_| {
        let (index, row) = observations
            .next()
            .ok_or_else(|| StorageError::conflict("Missing native migration source"))?;
        if row.position != index as i64 + 1 {
            return Err(StorageError::conflict(
                "Native migration observations changed order",
            ));
        }
        Ok((row.visible, row.retained))
    })?)
}

async fn locked_worker(
    connection: &mut PostgresConnection,
    permit: &HistoryArchiveExecutionPermit,
) -> Result<
    (
        super::super::super::task_execution::ClaimedTask,
        StorageTask,
        HistoryWarmMigrationTask,
    ),
    PostgresStorageError,
> {
    lock_admission(connection).await?;
    let scope = permit.execution_scope();
    let lease = scope.task_lease().ok_or_else(|| {
        PostgresStorageError::conflict("Warm migration requires its worker lease")
    })?;
    let claimed = claimed_task(lease)?;
    let row = lock_owner(connection, claimed.id).await?;
    require_claimed_execution(connection, claimed).await?;
    let task = row.into_storage()?;
    let evidence = super::super::task_evidence(connection, claimed.id).await?;
    let work = HistoryWarmMigrationTask::from_task(&task, &evidence)?.ok_or_else(|| {
        PostgresStorageError::conflict("The executing task has no reviewed warm migration")
    })?;
    Ok((claimed, task, work))
}

pub(crate) async fn reserve_migration_on(
    connection: &mut PostgresConnection,
    permit: &HistoryArchiveExecutionPermit,
    request: HistoryWarmMigrationAttemptRequest,
) -> Result<HistoryWarmMigrationAttempt, PostgresStorageError> {
    let (claimed, task, work) = locked_worker(connection, permit).await?;
    let selection = work.selection();
    let catalog = load_archive_catalog(
        connection,
        selection.window().resource(),
        true,
        permit.application(),
    )
    .await?;
    let plan = selection.confirm(&catalog, permit.application().fence(), work.review())?;
    let candidates = current_candidates(connection, request.sources(), &plan).await?;
    let snapshot = crate::backend::capture_history_lifecycle_on(connection).await?;
    let current = work.check_current(&plan, &snapshot, &candidates)?;
    let attempt = request.bind(&current, &task, permit)?;
    let encoded = history_archive_encoded_bytes(attempt.assignment(), HISTORY_ARCHIVE_BATCH_BYTES)?;
    #[derive(QueryableByName)]
    struct Reservation {
        #[diesel(sql_type = Bool)]
        allowed: bool,
    }
    let row = archive_execution!(diesel::sql_query("SELECT public.hubuum_history_archive_reserve_migration($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18) AS allowed"), permit)
        .bind::<Integer,_>(claimed.id)
        .bind::<SqlUuid,_>(claimed.token)
        .bind::<SqlUuid,_>(Uuid::from_bytes(*attempt.run().as_bytes()))
        .bind::<Timestamptz,_>(attempt.task_deadline())
        .bind::<Timestamptz,_>(attempt.cutoff())
        .bind::<Binary,_>(encoded)
        .bind::<Binary,_>(attempt.intent().encoded())
        .get_result::<Reservation>(connection).await?;
    if !row.allowed {
        return Err(PostgresStorageError::conflict(
            "Migration output could not be reserved under its original assignment",
        ));
    }
    Ok(attempt)
}

pub(crate) async fn handoff_migration_on(
    connection: &mut PostgresConnection,
    publication: &HistoryWarmMigrationPublication,
) -> Result<HistoryArchiveCatalogGeneration, PostgresStorageError> {
    let attempt = publication.attempt();
    let permit = attempt.permit();
    let (claimed, task, work) = locked_worker(connection, permit).await?;
    if &work != attempt.assignment()
        || task.identity() != Some(attempt.run())
        || task.control().deadline() != Some(attempt.task_deadline())
    {
        return Err(PostgresStorageError::conflict(
            "The migration task assignment changed",
        ));
    }
    if task.checkpoint().is_none() {
        let selection = work.selection();
        let catalog = load_archive_catalog(
            connection,
            selection.window().resource(),
            true,
            permit.application(),
        )
        .await?;
        let plan = selection.confirm(&catalog, permit.application().fence(), work.review())?;
        let candidates = current_candidates(connection, attempt.sources(), &plan).await?;
        let snapshot = crate::backend::capture_history_lifecycle_on(connection).await?;
        let current = work.check_current(&plan, &snapshot, &candidates)?;
        let update = publication.catalog_update(&catalog, &current)?;
        store_migration_catalog(
            connection,
            catalog.generation(),
            &update,
            permit.application(),
        )
        .await?;
    }
    #[derive(QueryableByName)]
    struct Published {
        #[diesel(sql_type=Nullable<BigInt>)]
        generation: Option<i64>,
    }
    let reference = serde_json::to_value(publication.reference())
        .map_err(|e| PostgresStorageError::invalid_persisted_value("Migration reference", e))?;
    let checkpoint = work.publication_checkpoint()?;
    let result=archive_execution!(diesel::sql_query("SELECT public.hubuum_history_archive_finish_migration($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19) AS generation"),permit)
        .bind::<Integer,_>(claimed.id)
        .bind::<SqlUuid,_>(claimed.token)
        .bind::<SqlUuid,_>(Uuid::from_bytes(*attempt.run().as_bytes()))
        .bind::<Timestamptz,_>(attempt.cutoff())
        .bind::<Binary,_>(attempt.intent().digest().as_slice())
        .bind::<Binary,_>(publication.provider_response().as_slice())
        .bind::<Jsonb,_>(reference)
        .bind::<Text,_>(checkpoint.encoded())
        .get_result::<Published>(connection).await?;
    Ok(HistoryArchiveCatalogGeneration::try_from(
        result.generation.ok_or_else(|| {
            PostgresStorageError::conflict("Migration output could not take catalog custody")
        })?,
    )?)
}
