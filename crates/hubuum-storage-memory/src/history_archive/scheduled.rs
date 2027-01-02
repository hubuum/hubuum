use super::*;
use crate::backup::bounded_encoded_bytes;
use hubuum_storage_core::{HistoryWarmArchiveSubmission, artifacts::DestinationId};

#[derive(Clone, Copy)]
pub(super) struct ScanPage {
    image: Uuid,
    after: u64,
    through: u64,
}

fn page(
    state: &mut MemoryState,
    destination: DestinationId,
) -> Result<Vec<HistoryWarmArchiveSubmission>, StorageError> {
    let snapshot = state.history_lifecycle_snapshot()?;
    if !HistoryWarmArchiveSubmission::has_policy(&snapshot, destination) {
        return Ok(Vec::new());
    }
    let image = snapshot.fence().incarnation();
    let mut page = state
        .history_archive
        .scan_pages
        .get(&destination)
        .copied()
        .filter(|page| page.image == image)
        .unwrap_or(ScanPage {
            image,
            after: 0,
            through: state.history.last().map_or(0, |entry| entry.scan_position),
        });
    let start = state
        .history
        .partition_point(|entry| entry.scan_position <= page.after);
    let mut pending = Vec::new();
    let mut examined = 0;
    for entry in state.history[start..]
        .iter()
        .take_while(|entry| entry.scan_position <= page.through)
        .take(HistoryWarmArchiveSubmission::SCAN_ROWS)
    {
        examined += 1;
        page.after = entry.scan_position;
        let MemoryHistoryValue::Collection(collection) = &entry.value else {
            continue;
        };
        let Some(closed) = entry.valid_to else {
            continue;
        };
        let family = StorageIdentityHistoryKind::Collection;
        if entry.operation == StorageHistoryOperation::Delete
            || collection.name().len() + collection.description().len() > HISTORY_ARCHIVE_ROW_BYTES
            || bounded_encoded_bytes(
                &entry.logical_identity,
                HistoryLifecycleScan::MAX_INPUT_BYTES as u64,
            )?
            .is_none()
            || entry.logical_identity.has_unknown_restore_source()
            || !state.history_identity_visible(family, Some(&entry.logical_identity))
        {
            continue;
        }
        let Some(candidate) = HistoryExpiryCandidate::from_evidence(
            family,
            &entry.logical_identity,
            Some(HistoryRetentionAnchor::Closed(closed)),
            state.history_candidate_has_dependency(family, &entry.logical_identity),
        )
        .map_err(invalid_contract_value)?
        else {
            continue;
        };
        if let Some(work) =
            HistoryWarmArchiveSubmission::discover(&snapshot, &candidate, destination)?
        {
            pending.push(work);
        }
    }
    if examined < HistoryWarmArchiveSubmission::SCAN_ROWS || page.after == page.through {
        state.history_archive.scan_pages.remove(&destination);
    } else {
        state.history_archive.scan_pages.insert(destination, page);
    }
    Ok(pending)
}

pub(crate) async fn discover(
    storage: &MemoryStorage,
    destination: DestinationId,
) -> Result<Vec<HistoryWarmArchiveSubmission>, StorageError> {
    storage
        .current_execution_scope()
        .warm_archive_submission_permit()?;
    let mut state = storage.state.write().await?;
    page(&mut state, destination)
}
