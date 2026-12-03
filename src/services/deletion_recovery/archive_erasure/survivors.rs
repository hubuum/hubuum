//! Recover the same filesystem producer from the independently protected erasure decision.
use std::{num::NonZeroUsize, sync::Arc};

use hubuum_artifacts::{ArtifactCreationIntent, OwnedArtifactAdmission, OwnedArtifactStore};
use hubuum_budget::{ByteBudget, ByteLimit};
use hubuum_storage_core::DeletionControlState;
use uuid::Uuid;

use crate::config::artifacts::{HistoryArchiveFilesystem, RegisteredHistoryStore};
use crate::errors::ApiError;
use crate::services::artifacts::error as artifact_error;
use crate::services::history::segments::{
    HistorySegment, RetainedHistorySegment, SegmentRewriteSelection,
};
use crate::storage::StorageHandle;
use hubuum_artifacts::ArtifactPublicationReceipt;
use hubuum_storage_core::{
    ArchiveCatalogWithdrawal, ArchiveSurvivorHandoff, DeletionControlStorage,
    HISTORY_ARCHIVE_BATCH_ROWS,
};

pub(super) struct VerifiedSurvivors {
    pub(super) receipt: ArtifactPublicationReceipt,
    store: Arc<RegisteredHistoryStore>,
    source_format: Option<u16>,
    budget: ByteBudget,
}

impl VerifiedSurvivors {
    pub(super) async fn handoff(
        &mut self,
        storage: &StorageHandle,
        withdrawal: ArchiveCatalogWithdrawal,
        copy: Uuid,
    ) -> Result<(usize, usize), ApiError> {
        let request = ArchiveSurvivorHandoff::new(withdrawal, copy, &self.receipt)?;
        let batch = storage.observe_archive_survivors(&request).await?;
        if batch.remaining() == 0 {
            return Ok((0, 0));
        }
        let segment = RetainedHistorySegment::open(
            self.store.as_ref(),
            self.receipt.reference(),
            &mut self.budget,
        )
        .await
        .map_err(artifact_error)?;
        let (members, _) = segment
            .verified_relocations(
                self.store.as_ref(),
                batch.members(),
                self.source_format,
                NonZeroUsize::new(HISTORY_ARCHIVE_BATCH_ROWS).expect("positive archive batch size"),
                &mut self.budget,
            )
            .await?;
        let moved = members.len();
        storage
            .handoff_archive_survivors(request, batch.generation(), members)
            .await?;
        Ok((moved, batch.remaining() - moved))
    }
}

/// Fresh readback for a survivor publication subsequently consumed by other
/// protected erasures. Only the final still-published successor can hold bytes.
pub(super) struct RetiredSurvivorEvidence {
    pub(super) removals: Vec<hubuum_storage_core::artifacts::ArtifactRetirementReceipt>,
    pub(super) retained: Option<ArtifactPublicationReceipt>,
}

pub(super) async fn verify_retired_survivors(
    filesystem: &HistoryArchiveFilesystem,
    state: &DeletionControlState,
    intent: Uuid,
    copy: Uuid,
) -> Result<Option<RetiredSurvivorEvidence>, ApiError> {
    let Some(path) = state.retired_archive_survivors(intent, copy)? else {
        return Ok(None);
    };
    let (_, store) = filesystem.open().await?;
    let mut removals = Vec::with_capacity(path.removed().len());
    for record in path.removed() {
        let receipt = store
            .verify_retained_retirement(
                record.location(),
                record.owner(),
                *record.operation().as_bytes(),
            )
            .await
            .map_err(|_| {
                ApiError::Conflict(
                    "Reapply the later archive retirement before replaying its predecessor".into(),
                )
            })?;
        removals.push(receipt);
    }
    let retained = if let Some((attempt, reference)) = path.remaining() {
        let producer = ArtifactCreationIntent::decode(attempt.encoded()).map_err(artifact_error)?;
        Some(
            store
                .verify_owned_publication(&producer, reference)
                .await
                .map_err(artifact_error)?,
        )
    } else {
        None
    };
    Ok(Some(RetiredSurvivorEvidence { removals, retained }))
}

pub(super) async fn publish_survivors(
    filesystem: &HistoryArchiveFilesystem,
    authority: &DeletionControlState,
    erasure: Uuid,
    copy: Uuid,
    max_read_bytes: NonZeroUsize,
) -> Result<VerifiedSurvivors, ApiError> {
    let decision = authority.archive_erasure(erasure)?;
    let source = decision
        .copies()
        .get(&copy)
        .ok_or_else(|| ApiError::Conflict("Unknown archive source".into()))?;
    let attempt = source
        .survivor_attempt()
        .ok_or_else(|| ApiError::Conflict("The source has no protected replacement".into()))?;
    let (destination, store) = filesystem.open().await?;
    let intent = ArtifactCreationIntent::decode(attempt.encoded()).map_err(artifact_error)?;
    if source.location().identity().destination() != destination
        || intent.identity() != attempt.replacement()
        || intent.operation() != erasure.as_bytes()
        || intent.limits() != HistorySegment::write_limits().map_err(artifact_error)?
    {
        return Err(ApiError::Conflict(
            "Survivor producer differs from the protected decision".into(),
        ));
    }
    // A copied or re-registered filesystem must not acquire the original attempt.
    let bound = store
        .bind_registered_intent(intent.clone())
        .await
        .map_err(artifact_error)?;
    if bound != intent {
        return Err(ApiError::Conflict(
            "The survivor attempt belongs to a different issuer".into(),
        ));
    }
    let mut budget = ByteLimit::new(max_read_bytes.get()).start();
    // Retirement can already have removed the source index or payload. A replay must
    // independently verify the protected destination before resuming physical removal.
    let protected = &authority.intents()[&erasure];
    if protected.archive_retirement(copy).is_some() {
        let publication = protected.survivor_publication(copy).ok_or_else(|| {
            ApiError::Conflict(
                "Missing protected replacement for an authorized mixed source".into(),
            )
        })?;
        let receipt = store
            .verify_owned_publication(&intent, publication.reference())
            .await
            .map_err(artifact_error)?;
        return Ok(VerifiedSurvivors {
            receipt,
            store,
            source_format: None,
            budget,
        });
    }
    let segment = RetainedHistorySegment::open(store.as_ref(), source.location(), &mut budget)
        .await
        .map_err(artifact_error)?;
    let selection = SegmentRewriteSelection::new(decision.targets().iter().copied())
        .map_err(artifact_error)?
        .for_source(
            decision
                .targets()
                .iter()
                .copied()
                .filter(|t| source.versions().contains(&t.version())),
        )
        .map_err(artifact_error)?;
    if segment.record_count() != source.versions().len() + source.surviving_frames()
        || intent.request_commitment() != &segment.rewrite_commitment(&selection)
    {
        return Err(ApiError::Conflict(
            "Survivor producer does not match the original source and selection".into(),
        ));
    }
    segment
        .verify_protected_survivors(
            store.as_ref(),
            &selection,
            attempt,
            &authority.archive_survivor_restrictions(erasure)?,
            &mut budget,
        )
        .await
        .map_err(artifact_error)?;
    let owner = match store
        .create_owned(&intent)
        .await
        .map_err(|e| artifact_error(e.into()))?
    {
        OwnedArtifactAdmission::Created(owner)
        | OwnedArtifactAdmission::ResumedSameOwner {
            artifact: owner, ..
        } => owner,
    };
    let rewrite = segment
        .prepare_owned_subset_rewrite(
            store.as_ref(),
            store.as_ref(),
            &owner,
            &selection,
            &mut budget,
        )
        .await
        .map_err(artifact_error)?;
    let reference = match rewrite.published_reference() {
        Some(reference) => reference.clone(),
        None => store
            .publish_owned(&owner, rewrite.segment().proof())
            .await
            .map_err(|e| artifact_error(e.into()))?,
    };
    let receipt = store
        .verify_owned_publication(&intent, &reference)
        .await
        .map_err(artifact_error)?;
    Ok(VerifiedSurvivors {
        receipt,
        store,
        source_format: Some(segment.format_version()),
        budget,
    })
}
