//! Offline removal of selected archive descriptors. Physical copies remain obligations.
use std::{num::NonZeroUsize, path::Path};

use hubuum_storage_core::{
    ArchiveCatalogWithdrawal, ArchiveCatalogWithdrawalReceipt, ArchiveRewriteFingerprint,
    DeletionCheckpointIdentity, DeletionControlStorage, HistoryArchiveRewriteTargets,
    TaskRetentionStorage,
};
use serde::Serialize;
use uuid::Uuid;

use super::{
    cleanup, covers_checkpoint, repository::CheckpointRepository, runtime_isolation, status,
    unavailable,
};
use crate::config::artifacts::HistoryArchiveFilesystem;
use crate::errors::ApiError;
use crate::storage::{StorageContext, storage_handle};

pub(crate) struct ArchiveWithdrawalOptions {
    pub(crate) intent: Uuid,
    pub(crate) targets: HistoryArchiveRewriteTargets,
    pub(crate) review: ArchiveRewriteFingerprint,
    pub(crate) max_read_bytes: NonZeroUsize,
    pub(crate) filesystem: Option<HistoryArchiveFilesystem>,
}

#[derive(Serialize)]
pub(crate) struct ArchiveWithdrawalReport {
    intent: Uuid,
    archive_rewrite_fingerprint: ArchiveRewriteFingerprint,
    selected_versions: usize,
    withdrawn_descriptors_this_attempt: usize,
    pending_archive_segments: usize,
    archive_segments: Vec<ArchiveSegmentStatus>,
    original_withdrawal: ArchiveCatalogWithdrawalReceipt,
}

#[derive(Serialize)]
struct ArchiveSegmentStatus {
    copy: Uuid,
    selected_frames: usize,
    surviving_frames_at_review: usize,
    creation_intent_verified_at_handoff: bool,
}

pub(crate) async fn withdraw_archive_catalogs(
    context: &impl StorageContext,
    directory: &Path,
    key: &Path,
    options: ArchiveWithdrawalOptions,
) -> Result<ArchiveWithdrawalReport, ApiError> {
    let _isolation = runtime_isolation(directory, key, true).await?;
    let directory = directory.to_owned();
    let key = key.to_owned();
    let session = tokio::task::spawn_blocking(move || {
        CheckpointRepository::open(&directory, &key)?.into_session()
    })
    .await
    .map_err(|_| unavailable("Archive erasure repository worker failed"))??;
    let storage = storage_handle(context);
    let current = storage.capture_control_checkpoint().await?;
    if !covers_checkpoint(&current, session.checkpoint()) {
        return Err(unavailable(
            "Recover the latest independently protected control before archive withdrawal",
        ));
    }
    let before = current.deletion().state();
    let prepared = if before.intents().contains_key(&options.intent) {
        before
            .archive_erasure(options.intent)?
            .matches_request(&options.targets, &options.review)?;
        before.clone()
    } else {
        let fence = storage.read_application_control().await?.fence();
        let (_, verified) = status::verify_segments(
            &storage,
            &options.targets,
            fence,
            &options.review,
            options.max_read_bytes,
            options.filesystem.as_ref(),
        )
        .await?;
        storage
            .prepare_archive_erasure(
                before.clone(),
                options.intent,
                options.targets,
                verified.into_inspection(options.review)?,
            )
            .await?
    };
    let capture = storage.capture_control_checkpoint().await?;
    if capture.deletion().state() != &prepared {
        return Err(unavailable(
            "Committed archive erasure decision changed before independent publication",
        ));
    }
    let session = cleanup::publish(session, capture).await?;
    if session.checkpoint().state() != &prepared {
        return Err(unavailable(
            "Independent checkpoint does not cover the exact selected archives",
        ));
    }
    let checkpoint = DeletionCheckpointIdentity::new(session.checkpoint().identity().to_owned())
        .map_err(super::invalid_control)?;
    let fence = storage.read_application_control().await?.fence();
    let request = ArchiveCatalogWithdrawal::new(prepared, options.intent, checkpoint, fence)?;
    let outcome = storage.withdraw_archive_catalogs(request).await?;
    let completed = storage.capture_control_checkpoint().await?;
    if completed.deletion().state() != outcome.state() {
        return Err(unavailable(
            "Archive catalog change committed; retry the same intent to protect its receipt",
        ));
    }
    let session = cleanup::publish(session, completed).await?;
    let state = session.checkpoint().state();
    if state != outcome.state() {
        return Err(unavailable(
            "Independent checkpoint does not cover the archive withdrawal receipt",
        ));
    }
    let decision = state.archive_erasure(options.intent)?;
    let receipt = state.intents()[&options.intent]
        .catalog_withdrawal()
        .ok_or_else(|| unavailable("Missing committed catalog withdrawal receipt"))?;
    Ok(ArchiveWithdrawalReport {
        intent: options.intent,
        archive_rewrite_fingerprint: decision.review().clone(),
        selected_versions: decision.targets().len(),
        withdrawn_descriptors_this_attempt: outcome.withdrawn_this_attempt(),
        pending_archive_segments: decision.copies().len(),
        archive_segments: decision
            .copies()
            .iter()
            .map(|(&copy, source)| ArchiveSegmentStatus {
                copy,
                selected_frames: source.versions().len(),
                surviving_frames_at_review: source.surviving_frames(),
                creation_intent_verified_at_handoff: source.creation_intent_digest().is_some(),
            })
            .collect(),
        original_withdrawal: receipt.clone(),
    })
}
