//! Offline withdrawal of selected archive descriptors and issuer-verified filesystem removal.
#[cfg(unix)]
mod survivors;
#[cfg(unix)]
use survivors::publish_survivors;

use std::{num::NonZeroUsize, path::Path};

use hubuum_storage_core::{
    ApplicationFence, ArchiveCatalogWindowFingerprint, ArchiveCatalogWithdrawal,
    ArchiveCatalogWithdrawalOutcome, ArchiveCatalogWithdrawalReceipt, ArchiveErasureDecision,
    ArchiveRewriteFingerprint, ArchiveSegmentRetirementBlocker, DeclaredArchiveCopies,
    DeclaredArchiveCopyFingerprint, DeletionCheckpointIdentity, DeletionControlStorage,
    DeletionCopyState, HistoryArchiveCatalogWindow, HistoryArchiveCatalogWindowReview,
    HistoryArchiveRewriteTargets, HistoryArchiveStorage, StorageError, TaskRetentionStorage,
};
use serde::Serialize;
use uuid::Uuid;

use super::repository::CheckpointSession;
use super::{
    cleanup, covers_checkpoint, repository::CheckpointRepository, runtime_isolation, status,
    unavailable,
};
use crate::config::artifacts::{HistoryArchiveFilesystem, HistoryArchiveFilesystems};
use crate::errors::ApiError;
use crate::storage::StorageHandle;
use crate::storage::{StorageContext, storage_handle};

pub(crate) enum ArchiveErasureSelection {
    Exact(HistoryArchiveRewriteTargets),
    Window {
        window: HistoryArchiveCatalogWindow,
        expected: ArchiveCatalogWindowFingerprint,
    },
}

impl ArchiveErasureSelection {
    pub(super) async fn resolve(
        self,
        storage: &StorageHandle,
        fence: ApplicationFence,
    ) -> Result<
        (
            HistoryArchiveRewriteTargets,
            Option<HistoryArchiveCatalogWindowReview>,
        ),
        StorageError,
    > {
        match self {
            Self::Exact(targets) => Ok((targets, None)),
            Self::Window { window, expected } => {
                let observed = storage
                    .review_history_archive_catalog_window(window, fence)
                    .await?;
                observed.require_match(&expected)?;
                let targets =
                    HistoryArchiveRewriteTargets::try_new(observed.targets().iter().copied())?;
                Ok((targets, Some(observed)))
            }
        }
    }

    fn confirm_replay(
        &self,
        decision: &ArchiveErasureDecision,
        rewrite: &ArchiveRewriteFingerprint,
    ) -> Result<(), StorageError> {
        match self {
            Self::Exact(targets) => decision.matches_request(targets, rewrite),
            Self::Window { window, expected } => {
                decision.review().require_match(rewrite)?;
                decision
                    .window()
                    .ok_or_else(|| {
                        StorageError::conflict(
                            "Archive intent was admitted without a window selector",
                        )
                    })?
                    .require_request(*window, expected)
            }
        }
    }
}

pub(crate) struct ArchiveWithdrawalOptions {
    pub(crate) intent: Uuid,
    pub(crate) retire_copy: Option<Uuid>,
    pub(crate) selection: ArchiveErasureSelection,
    pub(crate) review: ArchiveRewriteFingerprint,
    pub(crate) declared_copies: DeclaredArchiveCopies,
    pub(crate) expected_declared_copies: Option<DeclaredArchiveCopyFingerprint>,
    pub(crate) max_read_bytes: NonZeroUsize,
    pub(crate) filesystems: HistoryArchiveFilesystems,
}

#[derive(Serialize)]
pub(crate) struct ArchiveWithdrawalReport {
    intent: Uuid,
    archive_rewrite_fingerprint: ArchiveRewriteFingerprint,
    selected_versions: usize,
    withdrawn_descriptors_this_attempt: usize,
    pending_archive_segments: usize,
    blocked_archive_segments: usize,
    #[serde(skip_serializing_if = "DeclaredArchiveCopies::is_empty")]
    unverified_declared_copies: DeclaredArchiveCopies,
    archive_segments: Vec<ArchiveSegmentStatus>,
    #[serde(skip_serializing_if = "Option::is_none")]
    retirement_step: Option<RetirementStep>,
    original_withdrawal: ArchiveCatalogWithdrawalReceipt,
}

#[derive(Serialize)]
struct ArchiveSegmentStatus {
    copy: Uuid,
    state: DeletionCopyState,
    #[serde(skip_serializing_if = "Option::is_none")]
    block_reason: Option<ArchiveSegmentRetirementBlocker>,
    selected_frames: usize,
    surviving_frames_at_review: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    prior_removal: Option<hubuum_storage_core::PriorArchiveRemoval>,
    creation_intent_verified_at_handoff: bool,
}

#[derive(Serialize)]
struct RetirementStep {
    copy: Uuid,
    physical_absence_verified: bool,
    expired_source_inputs_reclaimed: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    verified_surviving_frames: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    survivor_handoff: Option<SurvivorHandoff>,
}

#[derive(Serialize)]
struct SurvivorHandoff {
    moved_descriptors: usize,
    remaining_descriptors: usize,
}

/// Withdraw only the exact versions in independently protected authority. A
/// restored catalog can need the write even when the original receipt exists.
pub(super) async fn withdraw_protected_catalogs(
    storage: &StorageHandle,
    session: CheckpointSession,
    intent: Uuid,
) -> Result<(CheckpointSession, ArchiveCatalogWithdrawalOutcome), ApiError> {
    let checkpoint = DeletionCheckpointIdentity::new(session.checkpoint().identity().to_owned())
        .map_err(super::invalid_control)?;
    let fence = storage.read_application_control().await?.fence();
    let request = ArchiveCatalogWithdrawal::new(
        session.checkpoint().state().clone(),
        intent,
        checkpoint,
        fence,
    )?;
    let outcome = storage.withdraw_archive_catalogs(request).await?;
    let completed = storage.capture_control_checkpoint().await?;
    if completed.deletion().state() != outcome.state() {
        return Err(unavailable(
            "Archive catalog change committed; retry the same intent to protect its receipt",
        ));
    }
    // Replaying an original withdrawal preserves the signed receipt. In
    // particular a restored primary's cleared exposure proofs must never
    // replace the existing checkpoint at the same control revision.
    if session.checkpoint().state() == outcome.state() {
        return Ok((session, outcome));
    }
    let session = cleanup::publish(session, completed).await?;
    if session.checkpoint().state() != outcome.state() {
        return Err(unavailable(
            "Independent checkpoint does not cover the archive withdrawal receipt",
        ));
    }
    Ok((session, outcome))
}

pub(crate) async fn withdraw_archive_catalogs(
    context: &impl StorageContext,
    directory: &Path,
    key: &Path,
    options: ArchiveWithdrawalOptions,
) -> Result<ArchiveWithdrawalReport, ApiError> {
    if options
        .retire_copy
        .is_some_and(|id| options.declared_copies.contains(id))
    {
        return Err(ApiError::BadRequest(
            "Filesystem retirement requires an archive segment owned by this server".into(),
        ));
    }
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
        let decision = before.archive_erasure(options.intent)?;
        options
            .declared_copies
            .require_review(decision.review(), options.expected_declared_copies.as_ref())?;
        options
            .selection
            .confirm_replay(decision, &options.review)?;
        if decision.declared_copies() != &options.declared_copies {
            return Err(ApiError::Conflict(
                "Archive intent has different declared backup or replica copies".into(),
            ));
        }
        before.clone()
    } else {
        let fence = storage.read_application_control().await?.fence();
        let (targets, window) = options.selection.resolve(&storage, fence).await?;
        let (_, verified) = status::verify_segments(
            &storage,
            &targets,
            fence,
            &options.review,
            options.max_read_bytes,
            &options.filesystems,
            status::ArchiveReviewAuthority {
                committed: before,
                protected: session.checkpoint().state(),
                intent: Some(options.intent),
            },
        )
        .await?;
        let mut inspection = verified
            .into_inspection(options.review)?
            .with_declared_copies(
                options.declared_copies,
                options.expected_declared_copies.as_ref(),
            )?;
        if let Some(window) = window {
            inspection = inspection.with_window(&window);
        }
        storage
            .prepare_archive_erasure(before.clone(), options.intent, targets, inspection)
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
    let (session, outcome) = withdraw_protected_catalogs(&storage, session, options.intent).await?;
    let (session, retirement_step) = if let Some(copy) = options.retire_copy {
        let filesystem = options.filesystems.active.as_ref().ok_or_else(|| {
            unavailable("Select the registered archive filesystem for physical retirement")
        })?;
        let (session, step) = retire_copy(
            &storage,
            session,
            options.intent,
            copy,
            filesystem,
            options.max_read_bytes,
        )
        .await?;
        (session, Some(step))
    } else {
        (session, None)
    };
    let state = session.checkpoint().state();
    let decision = state.archive_erasure(options.intent)?;
    let physical = &state.intents()[&options.intent];
    let receipt = state.intents()[&options.intent]
        .catalog_withdrawal()
        .ok_or_else(|| unavailable("Missing committed catalog withdrawal receipt"))?;
    let archive_segments: Vec<_> = decision
        .copies()
        .iter()
        .map(|(&copy, source)| {
            let (selected_frames, surviving_frames_at_review) = if source.prior_removal().is_some()
            {
                (0, 0)
            } else {
                (source.versions().len(), source.surviving_frames())
            };
            ArchiveSegmentStatus {
                copy,
                state: physical
                    .effective_copy_state(copy)
                    .expect("protected source has a copy state"),
                block_reason: physical.archive_retirement_blocker(copy),
                selected_frames,
                surviving_frames_at_review,
                prior_removal: source.prior_removal(),
                creation_intent_verified_at_handoff: source.creation_intent_digest().is_some(),
            }
        })
        .collect();
    let count = |state| archive_segments.iter().filter(|s| s.state == state).count();
    Ok(ArchiveWithdrawalReport {
        intent: options.intent,
        archive_rewrite_fingerprint: decision.review().clone(),
        selected_versions: decision.targets().len(),
        withdrawn_descriptors_this_attempt: outcome.withdrawn_this_attempt(),
        pending_archive_segments: count(DeletionCopyState::Pending),
        blocked_archive_segments: count(DeletionCopyState::Blocked),
        unverified_declared_copies: decision.declared_copies().clone(),
        retirement_step,
        archive_segments,
        original_withdrawal: receipt.clone(),
    })
}

#[cfg(unix)]
async fn retire_copy(
    storage: &StorageHandle,
    session: CheckpointSession,
    intent: Uuid,
    copy: Uuid,
    filesystem: &HistoryArchiveFilesystem,
    max_read_bytes: NonZeroUsize,
) -> Result<(CheckpointSession, RetirementStep), ApiError> {
    use chrono::Utc;
    use hubuum_storage_core::{ArchiveSegmentRetirementOutcome, ArchiveSegmentRetirementRequest};

    let mut session = session;
    let mut step = RetirementStep {
        copy,
        physical_absence_verified: false,
        expired_source_inputs_reclaimed: 0,
        verified_surviving_frames: None,
        survivor_handoff: None,
    };
    let expected = session.checkpoint().state();
    let source = expected
        .archive_erasure(intent)?
        .copies()
        .get(&copy)
        .ok_or_else(|| ApiError::Conflict("Unknown physical archive copy".into()))?;
    let reference = source.location().clone();
    let superseded =
        survivors::verify_retired_survivors(filesystem, expected, intent, copy).await?;
    let prior = source.prior_removal();
    let (owner, survivors) = if let Some(prior) = prior {
        (prior.resolve(expected)?.owner(), None)
    } else if superseded.is_some() {
        let owner = source
            .creation_intent_digest()
            .ok_or(ArchiveSegmentRetirementBlocker::PublicationOwnerUnverified)
            .map_err(hubuum_storage_core::StorageError::from)?;
        (owner, None)
    } else if source.survivor_attempt().is_some() {
        let mut verified =
            publish_survivors(filesystem, expected, intent, copy, max_read_bytes).await?;
        let owner = source.creation_intent_digest();
        step.verified_surviving_frames = Some(source.surviving_frames());
        let checkpoint =
            DeletionCheckpointIdentity::new(session.checkpoint().identity().to_owned())
                .map_err(super::invalid_control)?;
        let change = expected.record_archive_survivor_publication(
            intent,
            copy,
            &verified.receipt,
            checkpoint,
        )?;
        let published = change.next().clone();
        if change.previous() != &published {
            storage.commit_deletion_control(change).await?;
        }
        session = publish_archive_state(storage, session, &published).await?;
        let withdrawal = ArchiveCatalogWithdrawal::new(
            published,
            intent,
            DeletionCheckpointIdentity::new(session.checkpoint().identity().to_owned())
                .map_err(super::invalid_control)?,
            storage.read_application_control().await?.fence(),
        )?;
        let (moved_descriptors, remaining_descriptors) =
            verified.handoff(storage, withdrawal, copy).await?;
        step.survivor_handoff = Some(SurvivorHandoff {
            moved_descriptors,
            remaining_descriptors,
        });
        // Return the committed catalog result before attempting a separate physical step.
        let Some(owner) = owner.filter(|_| moved_descriptors == 0 && remaining_descriptors == 0)
        else {
            return Ok((session, step));
        };
        (owner, Some(verified.receipt))
    } else {
        (
            source
                .whole_segment_owner()
                .map_err(hubuum_storage_core::StorageError::from)?,
            None,
        )
    };
    let expected = session.checkpoint().state();
    let (destination, provider) = filesystem.open().await?;
    if destination != reference.identity().destination() {
        return Err(ApiError::Conflict(
            "The selected filesystem differs from the protected archive destination".into(),
        ));
    }
    let operation = *prior.map_or(copy, |origin| origin.copy()).as_bytes();
    let checkpoint = DeletionCheckpointIdentity::new(session.checkpoint().identity().to_owned())
        .map_err(super::invalid_control)?;
    let withdrawal = ArchiveCatalogWithdrawal::new(
        expected.clone(),
        intent,
        checkpoint,
        storage.read_application_control().await?.fence(),
    )?;
    let request = if prior.is_some() {
        let receipt = provider
            .verify_retained_retirement(&reference, owner, operation)
            .await
            .map_err(|_| {
                unavailable("Reapply the original archive removal before confirming this copy")
            })?;
        ArchiveSegmentRetirementRequest::with_prior_removal(withdrawal, copy, &receipt)?
    } else {
        let challenge = match expected.intents()[&intent].archive_retirement(copy) {
            Some(record) => *record.commitment(),
            None => provider
                .retained_retirement_commitment(&reference, owner, operation)
                .await
                .map_err(|_| {
                    unavailable("Cannot authenticate the published source at its original issuer")
                })?,
        };
        if let Some(successors) = superseded {
            ArchiveSegmentRetirementRequest::with_retired_survivors(
                withdrawal,
                copy,
                challenge,
                &successors.removals,
                successors.retained.as_ref(),
            )?
        } else if let Some(receipt) = survivors {
            ArchiveSegmentRetirementRequest::with_survivors(withdrawal, copy, challenge, &receipt)?
        } else {
            ArchiveSegmentRetirementRequest::new(withdrawal, copy, challenge)?
        }
    };
    let approved = match storage
        .authorize_archive_segment_retirement(request)
        .await?
    {
        ArchiveSegmentRetirementOutcome::InputsReclaimed(count) => {
            step.expired_source_inputs_reclaimed = count.get();
            return Ok((session, step));
        }
        ArchiveSegmentRetirementOutcome::Authorized(approved) => approved,
    };
    let session = publish_archive_state(storage, session, &approved).await?;
    let receipt = if prior.is_some() {
        provider
            .verify_retained_retirement(&reference, owner, operation)
            .await
            .map(Some)
    } else {
        provider
            .retire_retained_step(&reference, owner, operation)
            .await
    }
    .map_err(|_| {
        unavailable("Physical archive retirement is unresolved at its original filesystem issuer")
    })?;
    let Some(receipt) = receipt else {
        return Ok((session, step));
    };
    if receipt.reference() != &reference
        || *receipt.intent_digest() != owner
        || *receipt.operation() != operation
    {
        return Err(unavailable(
            "The filesystem retirement receipt differs from the protected source",
        ));
    }
    let checkpoint = DeletionCheckpointIdentity::new(session.checkpoint().identity().to_owned())
        .map_err(super::invalid_control)?;
    let change = approved.record_archive_segment_removal(
        intent,
        copy,
        *receipt.issuer_response(),
        checkpoint,
        Utc::now(),
    )?;
    let removed = change.next().clone();
    storage.commit_deletion_control(change).await?;
    let session = publish_archive_state(storage, session, &removed).await?;
    step.physical_absence_verified = true;
    Ok((session, step))
}

#[cfg(unix)]
async fn publish_archive_state(
    storage: &StorageHandle,
    session: CheckpointSession,
    expected: &hubuum_storage_core::DeletionControlState,
) -> Result<CheckpointSession, ApiError> {
    let capture = storage.capture_control_checkpoint().await?;
    if capture.deletion().state() != expected {
        return Err(unavailable(
            "Archive erasure authority changed before checkpoint publication",
        ));
    }
    let session = cleanup::publish(session, capture).await?;
    if session.checkpoint().state() != expected {
        return Err(unavailable(
            "The independent checkpoint does not cover the archive erasure state",
        ));
    }
    Ok(session)
}

#[cfg(not(unix))]
async fn retire_copy(
    _: &StorageHandle,
    _: CheckpointSession,
    _: Uuid,
    _: Uuid,
    _: &HistoryArchiveFilesystem,
    _: NonZeroUsize,
) -> Result<(CheckpointSession, RetirementStep), ApiError> {
    Err(unavailable("Filesystem archive retirement requires Unix"))
}
