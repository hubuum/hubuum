use super::*;
use hubuum_storage_core::{HistoryWarmArchiveSubmission, artifacts::DestinationId};

pub(in crate::backend) async fn discover(
    storage: &PostgresStorage,
    destination: DestinationId,
) -> Result<Vec<HistoryWarmArchiveSubmission>, StorageError> {
    let scope = storage
        .current_execution_scope()
        .warm_archive_submission_permit()?
        .clone();
    storage.runtime().with_transaction(async move |connection| {
        let snapshot = crate::backend::capture_history_lifecycle_on(connection).await?;
        // Choose the indexed page before filtering. Only bounded authority
        // metadata crosses the adapter boundary, never the retained payload.
        let rows = fenced!(sql_query(
            "SELECT h.logical_identity AS evidence, h.valid_to AS closed_at,
                 public.hubuum_history_expiry_dependency('collection', h.logical_identity) AS dependency
             FROM public.hubuum_history_warm_scan_page($1,$2,$3,$4,$5,$6) page(id)
             JOIN public.collections_history h ON h.history_id=page.id
             JOIN public.collections c ON c.id=h.id
             WHERE h.valid_to IS NOT NULL AND h.op<>'D'
               AND octet_length(h.name)::bigint+octet_length(h.description)<=4194304
               AND octet_length(h.logical_identity::text)<=1048576
               AND c.logical_identity #>> '{subject,identity,identity}'=h.logical_identity #>> '{subject,identity,identity}'
               AND public.hubuum_history_version_visible('collection',h.logical_identity)
             ORDER BY h.history_id")
            .bind::<SqlUuid,_>(Uuid::from_bytes(*destination.as_bytes()))
            .bind::<Integer,_>(HistoryWarmArchiveSubmission::SCAN_ROWS as i32), scope)
            .load::<ClosedMember>(connection).await?;
        let mut submissions = Vec::new();
        for row in rows {
            if let Some(candidate) = row.candidate()?
                && let Some(work) = HistoryWarmArchiveSubmission::discover(&snapshot, &candidate, destination)? {
                submissions.push(work);
            }
        }
        Ok::<_, PostgresStorageError>(submissions)
    }).await.map_err(Into::into)
}
