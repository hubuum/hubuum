use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::path::Path;

use hubuum_artifacts::DestinationId;
use hubuum_budget::ByteLimit;
use hubuum_storage_core::{
    ApplicationControlState, ApplicationFence, ArchiveCatalogWindowFingerprint,
    ArchiveInventoryFingerprint, ArchiveRewriteFingerprint, ControlCheckpointCapture,
    DeclaredArchiveCopies, DeclaredArchiveCopyFingerprint, DeletionAudit, DeletionControlState,
    DeletionControlStorage, DeletionCopyState, ExecutionStorage, HistoryArchiveCatalogGeneration,
    HistoryArchiveCatalogWindow, HistoryArchiveCatalogWindowReview, HistoryArchiveCopyHistory,
    HistoryArchiveDestinationUsage, HistoryArchiveExecutionPermit, HistoryArchiveHandoffAudit,
    HistoryArchiveMigrationPreview, HistoryArchiveMigrationSelection,
    HistoryArchiveRewriteInventory, HistoryArchiveRewriteTargets, HistoryArchiveSourceRetirement,
    HistoryArchiveStorage, StorageError, StorageRecordIdentity, TaskRetentionStorage,
};
use hubuum_storage_core::{
    HistoryArchiveDestinationReview, HistoryArchiveMigrationConfirmation,
    HistoryExpiryTaskAdmission,
};
use serde::Serialize;
use uuid::Uuid;

use super::{ArchiveErasureSelection, RecoveryEvidence, evidence};
use crate::config::artifacts::{HistoryArchiveFilesystem, HistoryArchiveFilesystems};
use crate::errors::ApiError;
use crate::extractors::{AdminAccess, UnscopedRuntimeAdmin};
use crate::models::lifecycle_receipt::{
    ErasureReceipt, ErasureReceiptArchiveSelection, ErasureReceiptMembership, ErasureReceiptScope,
    NextAction, RecoveryProtection,
};
use crate::permissions::AppContext;
use crate::services::archive::HistoryArchiveReaders;
use crate::services::history::segments::{SegmentRewriteSelection, VerifiedArchiveSegments};
use crate::storage::{StorageContext, StorageHandle, storage_handle};

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum BlockReason {
    EvidenceUnavailable,
    LineageOrEpochMismatch,
    RecoveryRequired,
}

/// Diagnostic observations never grant authority to clean up or reopen access.
#[derive(Serialize)]
pub(crate) struct DeletionStatusReport {
    format: u32,
    control_revision: i64,
    checkpoint_revision: Option<i64>,
    recovery_protection: RecoveryProtection,
    block_reason: Option<BlockReason>,
    access_restricted: bool,
    next_action: NextAction,
    intents: Vec<IntentStatus>,
    #[serde(skip_serializing_if = "Option::is_none")]
    archive_copy_inventory: Option<ArchiveCopyInventory>,
    #[serde(skip_serializing_if = "Option::is_none")]
    archive_destination_review: Option<HistoryArchiveDestinationReview>,
    #[serde(skip_serializing_if = "Option::is_none")]
    archive_destination_filesystem: Option<DestinationFilesystemReview>,
    #[serde(skip_serializing_if = "Option::is_none")]
    archive_rewrite_fingerprint: Option<ArchiveRewriteFingerprint>,
    #[serde(skip_serializing_if = "Option::is_none")]
    verified_archive_segments: Option<VerifiedArchiveSegments>,
    #[serde(skip_serializing_if = "DeclaredArchiveCopies::is_empty")]
    declared_copies: DeclaredArchiveCopies,
    #[serde(skip_serializing_if = "Option::is_none")]
    declared_copy_fingerprint: Option<DeclaredArchiveCopyFingerprint>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    archive_copy_inventories: Vec<ArchiveCopyInventory>,
    #[serde(skip_serializing_if = "Option::is_none")]
    archive_catalog_window: Option<HistoryArchiveCatalogWindowReview>,
}

impl DeletionStatusReport {
    async fn review_targets(
        &mut self,
        storage: &StorageHandle,
        targets: &HistoryArchiveRewriteTargets,
        fence: ApplicationFence,
        authority: &DeletionControlState,
    ) -> Result<(), StorageError> {
        let inventory = storage
            .history_archive_rewrite_inventory(targets, fence)
            .await?;
        inventory.confirm_manifests(authority)?;
        self.record_rewrite_inventory(inventory, targets, fence)
    }

    fn record_rewrite_inventory(
        &mut self,
        inventory: HistoryArchiveRewriteInventory,
        targets: &HistoryArchiveRewriteTargets,
        fence: ApplicationFence,
    ) -> Result<(), StorageError> {
        self.archive_rewrite_fingerprint = Some(inventory.fingerprint());
        let mut observations = inventory.into_review(targets, fence)?;
        if let Some(window) = &self.archive_catalog_window
            && observations
                .iter()
                .any(|history| history.catalog_generation() != window.catalog_generation())
        {
            return Err(StorageError::conflict(
                "Archive catalog changed while reviewing the time window",
            ));
        }
        if observations.len() == 1 {
            self.archive_copy_inventory = observations.pop().map(Into::into);
        } else {
            self.archive_copy_inventories = observations.into_iter().map(Into::into).collect();
        }
        Ok(())
    }

    pub(crate) fn confirm_archive_rewrite(
        &self,
        expected: &ArchiveRewriteFingerprint,
    ) -> Result<(), ApiError> {
        self.archive_rewrite_fingerprint
            .as_ref()
            .ok_or_else(|| {
                ApiError::BadRequest("Archive rewrite review requires exact targets".into())
            })?
            .require_match(expected)?;
        Ok(())
    }
}

#[derive(Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
enum DestinationFilesystemReview {
    Unconfigured,
    #[cfg(unix)]
    Examined {
        active_writer_here: bool,
        entries: hubuum_artifacts::FilesystemDestinationInventory,
    },
}

impl DestinationFilesystemReview {
    async fn inspect(
        destination: DestinationId,
        filesystems: &HistoryArchiveFilesystems,
    ) -> Result<Self, ApiError> {
        HistoryArchiveFilesystem::validate_bindings(
            filesystems.active.as_ref(),
            &filesystems.readers,
        )?;
        let registration = filesystems
            .active
            .iter()
            .chain(&filesystems.readers)
            .find(|config| config.destination() == destination);
        let Some(registration) = registration else {
            return Ok(Self::Unconfigured);
        };
        #[cfg(unix)]
        {
            let (_, store) = registration.open().await?;
            Ok(Self::Examined {
                active_writer_here: filesystems
                    .active
                    .as_ref()
                    .is_some_and(|config| config.destination() == destination),
                entries: store
                    .inspect_destination(destination)
                    .await
                    .map_err(crate::services::artifacts::error)?,
            })
        }
        #[cfg(not(unix))]
        {
            let _ = registration;
            Err(ApiError::BadRequest(
                "Filesystem archive inspection requires Unix".into(),
            ))
        }
    }
}

pub(crate) enum ArchiveCopyReview {
    Destination {
        destination: DestinationId,
        filesystems: HistoryArchiveFilesystems,
    },
    CatalogWindow {
        window: HistoryArchiveCatalogWindow,
        expected: Option<ArchiveCatalogWindowFingerprint>,
    },
    Single(StorageRecordIdentity),
    Batch(HistoryArchiveRewriteTargets),
    VerifySegments {
        declared_copies: DeclaredArchiveCopies,
        selection: ArchiveErasureSelection,
        expected: ArchiveRewriteFingerprint,
        max_read_bytes: NonZeroUsize,
        filesystems: HistoryArchiveFilesystems,
    },
}

impl ArchiveCopyReview {
    pub(crate) fn from_targets(
        targets: Vec<StorageRecordIdentity>,
    ) -> Result<Option<Self>, StorageError> {
        Ok(match targets.as_slice() {
            [] => None,
            [target] => Some(Self::Single(*target)),
            _ => Some(Self::Batch(HistoryArchiveRewriteTargets::try_new(targets)?)),
        })
    }
}

/// Locations stay inside the operator storage capability. The fingerprint lets
/// an operator compare two bounded observations even when their counts match.
#[derive(Serialize)]
struct ArchiveCopyInventory {
    target: StorageRecordIdentity,
    catalog_generation: HistoryArchiveCatalogGeneration,
    currently_catalogued: bool,
    recorded_locations: usize,
    destinations: BTreeMap<DestinationId, HistoryArchiveDestinationUsage>,
    pending_publications: usize,
    retained_source_captures: usize,
    retained_segment_readers: usize,
    other_catalogued_versions: usize,
    retained_result_copies: usize,
    retained_provider_attempts: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    settled_handoff: Option<HistoryArchiveHandoffAudit>,
    #[serde(skip_serializing_if = "Option::is_none")]
    source_retirement: Option<HistoryArchiveSourceRetirement>,
    inventory_fingerprint: ArchiveInventoryFingerprint,
}

impl From<HistoryArchiveCopyHistory> for ArchiveCopyInventory {
    fn from(history: HistoryArchiveCopyHistory) -> Self {
        let target = history.target();
        Self {
            target,
            catalog_generation: history.catalog_generation(),
            currently_catalogued: history.current_location().is_some(),
            recorded_locations: history.locations().len(),
            destinations: history.destination_usage(),
            pending_publications: history.pending_publications().len(),
            retained_source_captures: history.retained_source_captures(),
            retained_segment_readers: history.retained_segment_readers(),
            other_catalogued_versions: history.other_catalogued_versions(),
            retained_result_copies: history.result_copies().len(),
            retained_provider_attempts: history.retrieval_attempts().len(),
            settled_handoff: history.settled_handoff().cloned(),
            source_retirement: history.source_retirement().cloned(),
            inventory_fingerprint: history.inventory_fingerprint(),
        }
    }
}

#[derive(Serialize)]
struct IntentStatus {
    intent: Uuid,
    generation: i64,
    recovery_protection: RecoveryProtection,
    pending_copies: usize,
    blocked_copies: usize,
    recorded_removed_copies: usize,
    unbound_copies: usize,
    confirmed_managed_scope_completion: bool,
    next_action: NextAction,
    #[serde(skip_serializing_if = "Option::is_none")]
    reviewed_archive_inventory: Option<ArchiveInventoryFingerprint>,
    #[serde(skip_serializing_if = "Option::is_none")]
    archive_rewrite_fingerprint: Option<ArchiveRewriteFingerprint>,
    #[serde(skip_serializing_if = "Option::is_none")]
    catalog_withdrawal: Option<hubuum_storage_core::ArchiveCatalogWithdrawalReceipt>,
    audit_evidence: IntentAuditEvidence,
}

#[derive(Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
enum IntentAuditEvidence {
    Retained {
        target: StorageRecordIdentity,
        audit: DeletionAudit,
    },
    NotRecorded,
}

pub(crate) async fn status(
    context: &impl StorageContext,
    directory: &Path,
    key: &Path,
    review: Option<ArchiveCopyReview>,
) -> Result<DeletionStatusReport, ApiError> {
    // Keep the authenticated latest-reference lock across the primary observations.
    // Failure is a bounded observation, never a successful verification result.
    let required = evidence(directory, key).await.ok();
    let storage = storage_handle(context);
    let current = storage.capture_control_checkpoint().await?;
    let application = storage.read_application_control().await?;
    let mut report = observe(&current, &application, required.as_ref(), None);
    if let Some(review) = review {
        if report.recovery_protection == RecoveryProtection::Blocked {
            return Err(super::unavailable(
                "Recover or authenticate independent control before reviewing archive copies",
            ));
        }
        let fence = application.fence();
        if fence.revision() != report.control_revision {
            return Err(ApiError::Conflict(
                "Deletion control changed during archive copy review".into(),
            ));
        }
        match review {
            ArchiveCopyReview::Destination {
                destination,
                filesystems,
            } => {
                let mut observed = storage
                    .review_history_archive_destination(destination, fence)
                    .await?;
                observed.observe_erasure(current.deletion().state());
                if let Some(protected) = required.as_ref() {
                    observed.observe_erasure(protected.state());
                }
                report.archive_destination_review = Some(observed);
                report.archive_destination_filesystem =
                    Some(DestinationFilesystemReview::inspect(destination, &filesystems).await?);
            }
            ArchiveCopyReview::CatalogWindow { window, expected } => {
                let observed = report.archive_catalog_window.insert(
                    storage
                        .review_history_archive_catalog_window(window, fence)
                        .await?,
                );
                if let Some(expected) = expected {
                    observed.require_match(&expected)?;
                }
                if !observed.targets().is_empty() {
                    let targets =
                        HistoryArchiveRewriteTargets::try_new(observed.targets().iter().copied())?;
                    report
                        .review_targets(&storage, &targets, fence, current.deletion().state())
                        .await?;
                }
            }
            ArchiveCopyReview::Single(target) => {
                let history = storage.history_archive_copy_history(target, fence).await?;
                if history.target() != target || history.fence() != fence {
                    return Err(ApiError::Conflict(
                        "Archive observation differs from the requested version or fence".into(),
                    ));
                }
                current
                    .deletion()
                    .state()
                    .confirm_archive_manifests(history.locations())
                    .map_err(|e| ApiError::Conflict(e.to_string()))?;
                report.archive_rewrite_fingerprint = Some(history.rewrite_fingerprint());
                report.archive_copy_inventory = Some(history.into());
            }
            ArchiveCopyReview::Batch(targets) => {
                report
                    .review_targets(&storage, &targets, fence, current.deletion().state())
                    .await?;
            }
            ArchiveCopyReview::VerifySegments {
                declared_copies,
                selection,
                expected,
                max_read_bytes,
                filesystems,
            } => {
                let (targets, window) = selection.resolve(&storage, fence).await?;
                report.archive_catalog_window = window;
                let (latest, verified) = verify_segments(
                    &storage,
                    &targets,
                    fence,
                    &expected,
                    max_read_bytes,
                    &filesystems,
                    ArchiveReviewAuthority {
                        committed: current.deletion().state(),
                        protected: required
                            .as_ref()
                            .ok_or_else(|| {
                                super::unavailable(
                                    "Independent archive erasure evidence is unavailable",
                                )
                            })?
                            .state(),
                        intent: None,
                    },
                )
                .await?;
                report.record_rewrite_inventory(latest, &targets, fence)?;
                report.declared_copy_fingerprint = declared_copies.fingerprint(&expected);
                report.declared_copies = declared_copies;
                report.verified_archive_segments = Some(verified);
            }
        }
    }
    Ok(report)
}

pub(super) struct ArchiveReviewAuthority<'a> {
    pub(super) committed: &'a DeletionControlState,
    pub(super) protected: &'a DeletionControlState,
    pub(super) intent: Option<Uuid>,
}

pub(super) async fn verify_segments(
    storage: &StorageHandle,
    targets: &HistoryArchiveRewriteTargets,
    fence: ApplicationFence,
    expected: &ArchiveRewriteFingerprint,
    max_read_bytes: NonZeroUsize,
    filesystems: &HistoryArchiveFilesystems,
    authority: ArchiveReviewAuthority<'_>,
) -> Result<(HistoryArchiveRewriteInventory, VerifiedArchiveSegments), ApiError> {
    let inventory = storage
        .history_archive_rewrite_inventory(targets, fence)
        .await?;
    inventory.fingerprint().require_match(expected)?;
    inventory.confirm_manifests(authority.committed)?;
    let mut readers = HistoryArchiveReaders::new(storage.artifact_store());
    readers
        .configure_filesystems(filesystems.active.as_ref(), &filesystems.readers)
        .await?;
    let mut budget = ByteLimit::new(max_read_bytes.get()).start();
    let plan = SegmentRewriteSelection::from(targets.clone())
        .admit_reviewed_inventory(
            inventory,
            &readers,
            fence,
            expected,
            &mut budget,
            Some(authority.protected),
        )
        .await?;
    let erasure = authority.intent.map(|id| {
        (
            id,
            authority.committed.prior_archive_survivor_restrictions(),
        )
    });
    let verified = plan.verify_contents(&readers, &mut budget, erasure).await?;
    let latest = storage
        .history_archive_rewrite_inventory(targets, fence)
        .await?;
    latest.fingerprint().require_match(expected)?;
    Ok((latest, verified))
}

/// Preview current catalog membership under the live request's original reader.
/// Reading protection records and confirming physical inventories remain
/// operator operations.
pub(crate) async fn preview_archive_catalog_window(
    context: &AppContext,
    _administrator: &UnscopedRuntimeAdmin,
    window: HistoryArchiveCatalogWindow,
    permit: &HistoryArchiveExecutionPermit,
) -> Result<HistoryArchiveCatalogWindowReview, ApiError> {
    let storage = storage_handle(context);
    let scope = permit.reenter_scope(&storage.current_execution_scope())?;
    storage
        .run_in_scope(scope, async {
            let catalog = storage
                .history_archive_catalog(window.resource(), permit)
                .await?;
            Ok(window.review(&catalog, permit.application().fence())?)
        })
        .await
}

pub(crate) async fn preview_archive_migration(
    context: &AppContext,
    _administrator: &AdminAccess,
    selection: HistoryArchiveMigrationSelection,
    permit: &HistoryArchiveExecutionPermit,
) -> Result<HistoryArchiveMigrationPreview, ApiError> {
    let readers = context.history_archive_readers();
    require_migration_destinations(readers, selection)?;
    let storage = storage_handle(context);
    let scope = permit.reenter_scope(&storage.current_execution_scope())?;
    storage
        .run_in_scope(scope, async {
            let catalog = storage
                .history_archive_catalog(selection.window().resource(), permit)
                .await?;
            Ok(selection.preview(&catalog, permit.application().fence())?)
        })
        .await
}

fn require_migration_destinations(
    readers: &HistoryArchiveReaders,
    selection: HistoryArchiveMigrationSelection,
) -> Result<(), ApiError> {
    if !readers.serves_filesystem(selection.source()) {
        return Err(ApiError::NotFound(
            "Warm migration source is not registered on this replica".into(),
        ));
    }
    if readers.filesystem_destination() != Some(selection.replacement()) {
        return Err(ApiError::Conflict(
            "Warm migration replacement must be the active filesystem on this replica".into(),
        ));
    }
    Ok(())
}

pub(crate) async fn confirm_archive_migration(
    context: &AppContext,
    administrator: &AdminAccess,
    request: HistoryArchiveMigrationConfirmation,
    permit: &HistoryArchiveExecutionPermit,
) -> Result<HistoryExpiryTaskAdmission, ApiError> {
    if !context.backend().uses_online_history() || !context.history_retention().configured() {
        return Err(super::unavailable(
            "Warm migration requires protected online history execution",
        ));
    }
    let readers = context.history_archive_readers();
    let selection = request.selection();
    require_migration_destinations(readers, selection)?;
    #[cfg(not(unix))]
    {
        let _ = (administrator, permit);
        Err(super::unavailable(
            "Warm migration requires registered Unix archive filesystems",
        ))
    }
    #[cfg(unix)]
    {
        use crate::services::history::segments::SegmentTimelineBudget;
        use hubuum_domain::PrincipalId;
        let storage = storage_handle(context);
        let scope = permit.reenter_scope(&storage.current_execution_scope())?;
        storage
            .run_in_scope(scope, async {
                let principal = super::history_policy::principal(context, administrator).await?;
                let catalog = storage
                    .history_archive_catalog(selection.window().resource(), permit)
                    .await?;
                let plan = request.confirm(&catalog, permit.application().fence())?;
                let submission = readers
                    .prepare_migration_submission(
                        PrincipalId::new(administrator.user.id)?,
                        principal,
                        &plan,
                        &mut SegmentTimelineBudget::default(),
                    )
                    .await?;
                if super::history_policy::principal(context, administrator).await? != principal {
                    return Err(ApiError::Forbidden(
                        "Migration submitter identity changed during confirmation".into(),
                    ));
                }
                Ok(storage
                    .submit_history_warm_migration_task(submission, permit)
                    .await?)
            })
            .await
    }
}

/// Read one offline decision using the same independent protection and
/// application-release checks as the operator status command.
pub(crate) async fn erasure_receipt(
    context: &AppContext,
    _administrator: &UnscopedRuntimeAdmin,
    receipt_uuid: Uuid,
) -> Result<Option<ErasureReceipt>, ApiError> {
    let (directory, key) = context.history_retention().paths()?.ok_or_else(|| {
        super::unavailable("Erasure receipt lookup requires independent recovery evidence")
    })?;
    let required = evidence(directory, key)
        .await
        .map_err(|_| super::unavailable("Independent erasure evidence is busy or unavailable"))?;
    let storage = storage_handle(context);
    let current = storage.capture_control_checkpoint().await?;
    let application = storage.read_application_control().await?;
    let mut report = observe(&current, &application, Some(&required), Some(receipt_uuid));
    if report.recovery_protection == RecoveryProtection::Blocked {
        return Err(super::unavailable(
            "Recover deletion control before reading erasure receipts",
        ));
    }
    Ok(report.intents.pop().map(|intent| ErasureReceipt {
        receipt_uuid: intent.intent,
        generation: intent.generation.to_string(),
        scope: ErasureReceiptScope::DeclaredManagedCopies,
        unmanaged_exports_covered: false,
        reviewed_archive_inventory: intent
            .reviewed_archive_inventory
            .map(|fingerprint| fingerprint.as_str().to_owned()),
        archive_rewrite_fingerprint: intent.archive_rewrite_fingerprint,
        archive_descriptors_withdrawn: intent.catalog_withdrawal.map(|r| r.withdrawn_descriptors()),
        archive_selection: current
            .deletion()
            .state()
            .intents()
            .get(&receipt_uuid)
            .and_then(ErasureReceiptArchiveSelection::from_intent),
        application_access_restricted: report.access_restricted,
        recovery_protection: intent.recovery_protection,
        pending_copies: intent.pending_copies,
        blocked_copies: intent.blocked_copies,
        unbound_copies: intent.unbound_copies,
        recorded_removed_copies: intent.recorded_removed_copies,
        confirmed_managed_scope_completion: intent.confirmed_managed_scope_completion,
        next_action: intent.next_action,
        membership: match intent.audit_evidence {
            IntentAuditEvidence::Retained { target, audit } => Some(ErasureReceiptMembership {
                membership_uuid: audit.membership(),
                target,
            }),
            IntentAuditEvidence::NotRecorded => None,
        },
    }))
}

fn observe(
    capture: &ControlCheckpointCapture,
    application: &ApplicationControlState,
    required: Option<&RecoveryEvidence>,
    receipt: Option<Uuid>,
) -> DeletionStatusReport {
    let current = capture.deletion().state();
    let authority_covered =
        required.is_some_and(|evidence| super::covers_checkpoint(capture, evidence.checkpoint()));
    let (recovery_protection, block_reason, next_action) = match required {
        None => (
            RecoveryProtection::Blocked,
            Some(BlockReason::EvidenceUnavailable),
            NextAction::RestoreIndependentEvidence,
        ),
        Some(evidence)
            if current.lineage() != evidence.state().lineage()
                || current.epoch() != evidence.state().epoch() =>
        {
            (
                RecoveryProtection::Blocked,
                Some(BlockReason::LineageOrEpochMismatch),
                NextAction::ResolveControlLineage,
            )
        }
        Some(_) if !authority_covered => (
            RecoveryProtection::Blocked,
            Some(BlockReason::RecoveryRequired),
            NextAction::RecoverControl,
        ),
        Some(evidence)
            if !evidence.state().covers(current)
                || !evidence
                    .checkpoint()
                    .task_control()
                    .map_or(capture.task_control().revision().value() == 0, |tasks| {
                        tasks.covers(capture.task_control())
                    }) =>
        {
            (
                RecoveryProtection::Pending,
                None,
                NextAction::PublishCheckpoint,
            )
        }
        Some(_) => (RecoveryProtection::Protected, None, NextAction::None),
    };
    let released = authority_covered
        && application.is_released_for(current)
        && required.is_some_and(|evidence| {
            super::require_activation_checkpoint(capture, evidence.checkpoint()).is_ok()
        })
        && super::reapplication_is_protected(
            capture,
            application,
            required.map(RecoveryEvidence::checkpoint),
        );
    let intents: Vec<_> = current
        .intents()
        .iter()
        .filter(|(identity, _)| receipt.is_none_or(|id| id == **identity))
        .map(|(identity, intent)| {
            let protection = if !authority_covered {
                RecoveryProtection::Blocked
            } else if required
                .is_some_and(|evidence| evidence.state().intents().get(identity) == Some(intent))
            {
                RecoveryProtection::Protected
            } else {
                RecoveryProtection::Pending
            };
            let archive_decision = match intent.subject() {
                hubuum_storage_core::DeletionSubject::ArchiveCatalog { decision } => Some(decision),
                _ => None,
            };
            let (mut pending, mut blocked, mut removed) = (0, 0, 0);
            for &id in intent.copies().keys() {
                match intent
                    .effective_copy_state(id)
                    .expect("copy is in the protected intent")
                {
                    DeletionCopyState::Pending => pending += 1,
                    DeletionCopyState::Blocked => blocked += 1,
                    DeletionCopyState::Removed => removed += 1,
                }
            }
            let bound = archive_decision.map_or(intent.bindings().len(), |decision| {
                decision.copies().len() + decision.declared_copies().entries().len()
            });
            let unbound = intent.copies().len() - bound;
            let complete = protection == RecoveryProtection::Protected
                && released
                && unbound == 0
                && intent.is_physically_complete();
            let action = if protection == RecoveryProtection::Blocked {
                next_action
            } else if protection == RecoveryProtection::Pending {
                NextAction::PublishCheckpoint
            } else if blocked > 0 || unbound > 0 {
                NextAction::ResolveCopyObligations
            } else if pending > 0 {
                NextAction::RetryManagedCleanup
            } else if !released {
                NextAction::ReapplyControl
            } else {
                NextAction::None
            };
            IntentStatus {
                intent: *identity,
                generation: intent.generation(),
                recovery_protection: protection,
                pending_copies: pending,
                blocked_copies: blocked,
                recorded_removed_copies: removed,
                unbound_copies: unbound,
                confirmed_managed_scope_completion: complete,
                next_action: action,
                reviewed_archive_inventory: intent.reviewed_inventory().cloned(),
                archive_rewrite_fingerprint: archive_decision
                    .map(|decision| decision.review().clone()),
                catalog_withdrawal: intent.catalog_withdrawal().cloned(),
                audit_evidence: match (intent.audit(), intent.bindings().values().next()) {
                    (Some(audit), Some(binding)) => IntentAuditEvidence::Retained {
                        target: binding.target(),
                        audit: audit.clone(),
                    },
                    _ => IntentAuditEvidence::NotRecorded,
                },
            }
        })
        .collect();
    let next_action = if next_action != NextAction::None {
        next_action
    } else if let Some(intent) = intents
        .iter()
        .find(|intent| intent.next_action != NextAction::None)
    {
        intent.next_action
    } else if !released {
        NextAction::ReapplyControl
    } else {
        NextAction::None
    };
    DeletionStatusReport {
        format: 1,
        control_revision: current.revision(),
        checkpoint_revision: required.map(|evidence| evidence.state().revision()),
        recovery_protection,
        block_reason,
        access_restricted: !released,
        next_action,
        intents,
        archive_copy_inventory: None,
        archive_copy_inventories: Vec::new(),
        archive_catalog_window: None,
        archive_destination_review: None,
        archive_destination_filesystem: None,
        archive_rewrite_fingerprint: None,
        verified_archive_segments: None,
        declared_copies: DeclaredArchiveCopies::default(),
        declared_copy_fingerprint: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hubuum_artifacts::{ArtifactIdentity, ArtifactReference, DestinationId};
    use hubuum_domain::{ResourceIdentity, VersionIdentity};
    use hubuum_storage_core::{ApplicationFence, HistoryArchiveCatalog};
    use rstest::rstest;

    #[rstest]
    #[case::same_claims_reordered([[2; 32], [1; 32]], true)]
    #[case::different_claim_with_same_count([[3; 32], [1; 32]], false)]
    fn pending_inventory_fingerprint_binds_the_claims(
        #[case] next: [[u8; 32]; 2],
        #[case] equal: bool,
    ) {
        let target =
            StorageRecordIdentity::new(ResourceIdentity::generate(), VersionIdentity::generate());
        let fence = ApplicationFence::new(Uuid::new_v4(), 0).unwrap();
        let catalog = HistoryArchiveCatalog::empty(target.resource());
        let fingerprint = |claims| {
            let history =
                HistoryArchiveCopyHistory::from_sources(target, fence, &catalog, [], [], claims)
                    .unwrap();
            ArchiveCopyInventory::from(history).inventory_fingerprint
        };
        assert_eq!(fingerprint([[1; 32], [2; 32]]) == fingerprint(next), equal);
    }

    #[rstest]
    #[case::same_inventory(true, false, false)]
    #[case::different_recorded_manifest(false, true, false)]
    #[case::restored_application(false, false, true)]
    fn equal_copy_counts_can_identify_a_different_inventory(
        #[case] same: bool,
        #[case] different_manifest: bool,
        #[case] restored: bool,
    ) {
        let target =
            StorageRecordIdentity::new(ResourceIdentity::generate(), VersionIdentity::generate());
        let catalog = HistoryArchiveCatalog::empty(target.resource());
        let incarnation = Uuid::new_v4();
        let id = ArtifactIdentity::new(DestinationId::generate());
        let other = ArtifactReference::from_catalog(
            ArtifactIdentity::new(DestinationId::generate()),
            [3; 32],
        );
        let old = ArtifactReference::from_catalog(id.clone(), [1; 32]);
        let new =
            ArtifactReference::from_catalog(id, if different_manifest { [2; 32] } else { [1; 32] });
        let observe = |image, locations| {
            let history = HistoryArchiveCopyHistory::from_locations(
                target,
                ApplicationFence::new(image, 0).unwrap(),
                &catalog,
                locations,
            )
            .unwrap();
            ArchiveCopyInventory::from(history).inventory_fingerprint
        };
        let original = observe(incarnation, [old, other.clone()]);
        let current = observe(
            if restored {
                Uuid::new_v4()
            } else {
                incarnation
            },
            [other, new],
        );
        assert_eq!(original == current, same);
    }
}
