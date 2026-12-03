//! Recover the same filesystem producer from the independently protected erasure decision.
use std::num::NonZeroUsize;

use hubuum_artifacts::{ArtifactCreationIntent, OwnedArtifactAdmission, OwnedArtifactStore};
use hubuum_budget::ByteLimit;
use hubuum_storage_core::{ArchiveSegmentObligation, ArchiveSurvivorAttempt, DeletionControlState};
use uuid::Uuid;

use crate::config::artifacts::HistoryArchiveFilesystem;
use crate::errors::ApiError;
use crate::services::artifacts::error as artifact_error;
use crate::services::history::segments::{
    HistorySegment, RetainedHistorySegment, SegmentRewriteSelection,
};

pub(super) async fn publish_survivors(
    filesystem: &HistoryArchiveFilesystem,
    authority: &DeletionControlState,
    source: &ArchiveSegmentObligation,
    erasure: Uuid,
    attempt: &ArchiveSurvivorAttempt,
    max_read_bytes: NonZeroUsize,
) -> Result<hubuum_artifacts::ArtifactPublicationReceipt, ApiError> {
    let decision = authority.archive_erasure(erasure)?;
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
    store
        .verify_owned_publication(&intent, &reference)
        .await
        .map_err(artifact_error)
}
