use super::*;
use diesel::OptionalExtension;
use hubuum_storage_core::artifacts::ArtifactReference;

#[derive(QueryableByName)]
struct ReadyResult {
    #[diesel(sql_type=Integer)]
    task_id: i32,
    #[diesel(sql_type=Jsonb)]
    scope: Value,
    #[diesel(sql_type=Jsonb)]
    identity: Value,
    #[diesel(sql_type=Binary)]
    digest: Vec<u8>,
    #[diesel(sql_type=Timestamptz)]
    ready_at: DateTime<Utc>,
    #[diesel(sql_type=Timestamptz)]
    expires_at: DateTime<Utc>,
}

pub(super) async fn load(
    connection: &mut PostgresConnection,
    task: TaskIdentity,
    principal: PrincipalIdentity,
) -> Result<Option<HistoryArchiveReadyResult>, PostgresStorageError> {
    let row = sql_query(
        "SELECT t.id AS task_id,o.archive_scope AS scope,o.archive_ready_at AS ready_at,
                o.output_expires_at AS expires_at,a.manifest_sha256 AS digest,
                jsonb_build_object('artifact',a.artifact_id,'attempt',a.attempt_id,
                                   'destination',a.destination_id,'version',a.object_version) AS identity
         FROM public.artifact_task_owners o JOIN public.artifact_attempts a USING(artifact_id)
         JOIN public.tasks t ON t.id=o.task_id
         WHERE o.task_identity=$1 AND o.archive_ready_at IS NOT NULL AND o.output_expires_at>clock_timestamp()
           AND a.state='published' AND t.kind='archive_query' AND t.status='succeeded'
           AND t.deleted_at IS NULL AND t.cancel_requested_at IS NULL
           AND t.logical_identity #>> '{subject,identity,identity}'=o.task_identity::text
           AND t.logical_identity #>> '{references,/submitted_by,reference,identity}'=$2
           AND t.logical_identity #>> '{references,/discovery_metadata/data/target/collection_id,reference,identity}'=o.archive_resource::text
           AND t.discovery_metadata #>> '{data,target,collection_id}'=o.archive_scope->>'collection'
           AND public.hubuum_task_outputs_visible(t.id) AND public.hubuum_task_admission_allowed(t.id)
           AND public.hubuum_history_archive_resource_available(o.archive_resource)",
    )
    .bind::<SqlUuid, _>(Uuid::from_bytes(*task.as_bytes()))
    .bind::<Text, _>(Uuid::from_bytes(*principal.as_bytes()).to_string())
    .get_result::<ReadyResult>(connection)
    .await
    .optional()?;
    row.map(|row| {
        let identity = serde_json::from_value(row.identity).map_err(|e| {
            PostgresStorageError::invalid_persisted_value("archive result identity", e)
        })?;
        let digest = row.digest.try_into().map_err(|_| {
            PostgresStorageError::database("Invalid archive result manifest digest")
        })?;
        let scope = serde_json::from_value(row.scope).map_err(|e| {
            PostgresStorageError::invalid_persisted_value("archive result scope", e)
        })?;
        Ok(HistoryArchiveReadyResult::from_published(
            TaskId::new(row.task_id)?,
            scope,
            ArtifactReference::from_catalog(identity, digest),
            row.ready_at,
            row.expires_at,
        )?)
    })
    .transpose()
}
