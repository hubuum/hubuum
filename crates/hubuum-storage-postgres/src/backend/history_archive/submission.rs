use super::*;
use crate::operations::{
    task_execution::database_now,
    task_retention::{TaskKeySlot, read_on, task_key_slot_on},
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
            let receipt = match task_key_slot_on(connection, lookup.identity()).await? {
                TaskKeySlot::Fresh => return Ok(HistoryArchiveKeyResolution::Fresh),
                TaskKeySlot::Receipt(receipt) => receipt,
                TaskKeySlot::Erased(reserved) => {
                    let now = database_now(connection).await?.and_utc();
                    return Ok(HistoryArchiveKeyResolution::from_erased_key(reserved, now));
                }
            };
            let now = database_now(connection).await?.and_utc();
            let key = HistoryArchiveKeyResolution::from_receipt(lookup, Some(&receipt), now);
            if let HistoryArchiveKeyResolution::Changed(task) = key
                && receipt.archive_scope().is_some()
            {
                let retained = sql_query("SELECT EXISTS(SELECT 1 FROM public.tasks
                    WHERE logical_identity #>> '{subject,identity,identity}'=$1 AND public.hubuum_task_details_visible(id)) AS allowed")
                    .bind::<Text, _>(task.to_string()).get_result::<Allowed>(connection).await?;
                if !retained.allowed {
                    return Ok(key.after_detail_purge(&receipt));
                }
            }
            Ok(key)
        }
    }
}
