use hubuum_storage_core::StorageRecordIdentity;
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
