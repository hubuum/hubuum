use super::*;
use crate::operations::{
    task_execution::database_now,
    task_retention::{read_on, receipt_on},
};
use diesel::OptionalExtension;
use hubuum_domain::TaskIdentity;
use hubuum_storage_core::HistoryArchiveKeySource;

#[derive(QueryableByName)]
struct Existing {
    #[diesel(sql_type = Nullable<SqlUuid>)]
    identity: Option<Uuid>,
    #[diesel(sql_type = Bool)]
    matches_digest: bool,
}

pub(super) async fn lookup(
    connection: &mut PostgresConnection,
    key: &HistoryArchiveSubmissionKey,
) -> Result<HistoryArchiveKeyResolution, PostgresStorageError> {
    let header = read_on(connection).await?;
    match key.source(&header.activation)? {
        HistoryArchiveKeySource::Legacy {
            principal,
            key,
            digest,
        } => {
            let row = sql_query(
                "SELECT CASE WHEN kind='archive_query' THEN
                    (logical_identity #>> '{subject,identity,identity}')::uuid END AS identity,
                    request_hash IS NOT DISTINCT FROM $3 AS matches_digest
                 FROM public.tasks WHERE submitted_by=$1 AND idempotency_key=$2",
            )
            .bind::<Integer, _>(principal.id())
            .bind::<Text, _>(key.as_str())
            .bind::<Text, _>(digest)
            .get_result::<Existing>(connection)
            .await
            .optional()?;
            let Some(row) = row else {
                return Ok(HistoryArchiveKeyResolution::Fresh);
            };
            let Some(id) = row.identity else {
                return Ok(HistoryArchiveKeyResolution::Unavailable);
            };
            let task = TaskIdentity::from_bytes(*id.as_bytes()).map_err(|error| {
                PostgresStorageError::invalid_persisted_value("archive task identity", error)
            })?;
            Ok(HistoryArchiveKeyResolution::from_legacy(
                task,
                row.matches_digest,
            ))
        }
        HistoryArchiveKeySource::Protected(lookup) => {
            let Some(receipt) = receipt_on(connection, lookup.identity()).await? else {
                return Ok(HistoryArchiveKeyResolution::Fresh);
            };
            let now = database_now(connection).await?.and_utc();
            Ok(HistoryArchiveKeyResolution::from_receipt(
                lookup,
                Some(&receipt),
                now,
            ))
        }
    }
}
