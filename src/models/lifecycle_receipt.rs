use hubuum_storage_core::{
    ArchiveRewriteFingerprint, ArchiveSegmentRetirementBlocker, DeclaredArchiveCopy,
    DeletionCopyState, DeletionIntent, DeletionSubject, HistoryArchiveCatalogWindow,
    StorageRecordIdentity,
};
use serde::Serialize;
use utoipa::ToSchema;
use uuid::Uuid;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum RecoveryProtection {
    Pending,
    Protected,
    Blocked,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum NextAction {
    RestoreIndependentEvidence,
    ResolveControlLineage,
    RecoverControl,
    PublishCheckpoint,
    ResolveCopyObligations,
    RetryManagedCleanup,
    ReapplyControl,
    None,
}

/// Scope recorded in the deletion intent. Other managed copies require their own
/// obligations. Independently retained exports are outside this scope.
#[derive(Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ErasureReceiptScope {
    DeclaredManagedCopies,
}

#[derive(Serialize, ToSchema)]
pub(crate) struct ErasureReceipt {
    pub(crate) receipt_uuid: Uuid,
    /// Original positive deletion generation, encoded losslessly for clients.
    #[schema(pattern = "^[1-9][0-9]*$", max_length = 19)]
    pub(crate) generation: String,
    pub(crate) scope: ErasureReceiptScope,
    /// Independently downloaded or exported copies are outside the server's authority.
    pub(crate) unmanaged_exports_covered: bool,
    /// Original inventory confirmed at admission, when the operator requested a review.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(pattern = "^[A-Za-z0-9_-]{43}$", min_length = 43, max_length = 43)]
    pub(crate) reviewed_archive_inventory: Option<String>,
    /// Original review of all exact versions in an archive withdrawal.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, pattern = "^[A-Za-z0-9_-]{43}$", min_length = 43, max_length = 43)]
    pub(crate) archive_rewrite_fingerprint: Option<ArchiveRewriteFingerprint>,
    /// Number of descriptors withdrawn by the original catalog transaction.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) archive_descriptors_withdrawn: Option<usize>,
    /// Exact original selection and current retirement barriers for an archive decision.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) archive_selection: Option<ErasureReceiptArchiveSelection>,
    /// Whole-application quarantine as observed at lookup time.
    pub(crate) application_access_restricted: bool,
    pub(crate) recovery_protection: RecoveryProtection,
    pub(crate) pending_copies: usize,
    pub(crate) blocked_copies: usize,
    pub(crate) unbound_copies: usize,
    pub(crate) recorded_removed_copies: usize,
    /// Covers only the copy obligations recorded in this intent.
    pub(crate) confirmed_managed_scope_completion: bool,
    pub(crate) next_action: NextAction,
    /// Older intents may predate audited membership.
    pub(crate) membership: Option<ErasureReceiptMembership>,
}

#[derive(Serialize, ToSchema)]
pub(crate) struct ErasureReceiptMembership {
    pub(crate) membership_uuid: Uuid,
    pub(crate) target: StorageRecordIdentity,
}

#[derive(Serialize, ToSchema)]
pub(crate) struct ErasureReceiptArchiveSelection {
    /// Original window when the operator confirmed a catalog-window preview.
    #[serde(skip_serializing_if = "Option::is_none")]
    catalog_window: Option<ErasureReceiptCatalogWindow>,
    /// Canonical resource/version pairs confirmed by the operator, including displaced versions.
    #[schema(min_items = 1, max_items = 1000)]
    targets: Vec<StorageRecordIdentity>,
    /// Copy obligations with a specific outstanding retirement prerequisite.
    #[schema(max_items = 1000)]
    retirement_blockers: Vec<ErasureReceiptArchiveBlocker>,
    /// Operator-declared backup and replica copies awaiting independent removal evidence.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    #[schema(max_items = 64)]
    unverified_declared_copies: Vec<DeclaredArchiveCopy>,
}

#[derive(Serialize, ToSchema)]
struct ErasureReceiptCatalogWindow {
    window: HistoryArchiveCatalogWindow,
    #[schema(minimum = 0)]
    catalog_generation: i64,
    #[schema(pattern = "^[A-Za-z0-9_-]{43}$", min_length = 43, max_length = 43)]
    selection_fingerprint: String,
}

#[derive(Serialize, ToSchema)]
struct ErasureReceiptArchiveBlocker {
    /// Stable copy obligation in this intent, usable by the offline retirement command.
    copy: Uuid,
    reason: ArchiveSegmentRetirementBlocker,
}

impl ErasureReceiptArchiveSelection {
    pub(crate) fn from_intent(intent: &DeletionIntent) -> Option<Self> {
        let DeletionSubject::ArchiveCatalog { decision } = intent.subject() else {
            return None;
        };
        let retirement_blockers = decision
            .copies()
            .keys()
            .copied()
            .filter(|copy| intent.effective_copy_state(*copy) == Some(DeletionCopyState::Blocked))
            .filter_map(|copy| {
                let reason = intent.archive_retirement_blocker(copy)?;
                Some(ErasureReceiptArchiveBlocker { copy, reason })
            })
            .collect();
        Some(Self {
            catalog_window: decision
                .window()
                .map(|confirmed| ErasureReceiptCatalogWindow {
                    window: confirmed.window(),
                    catalog_generation: confirmed.catalog_generation().value(),
                    selection_fingerprint: confirmed.fingerprint().to_owned(),
                }),
            targets: decision.targets().to_vec(),
            retirement_blockers,
            unverified_declared_copies: decision.declared_copies().entries().to_vec(),
        })
    }
}
