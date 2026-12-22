//! Transfer orchestration and immutable stores for the neutral artifact contract.
//! The storage SDK owns identities, verification proofs and bounded readers.
//! This internal crate owns the producer bridge, Unix filesystem adapter and
//! optional S3 byte-store adapter.
#[cfg(unix)]
mod filesystem;
mod owned;
mod producer;
pub use owned::{
    ArtifactCreationIntent, OWNED_INTENT_BYTES, OwnedArtifact, OwnedArtifactAdmission,
    OwnedArtifactError, OwnedArtifactPhase, OwnedArtifactReceipt, OwnedArtifactResolution,
    OwnedArtifactResult, OwnedArtifactSession, OwnedArtifactStore,
};
#[cfg(feature = "s3")]
pub mod s3;
#[cfg(unix)]
pub use filesystem::{
    FilesystemArtifactStore, FilesystemDestinationInventory, FilesystemError,
    FilesystemRetirementReceipt,
};
pub use hubuum_storage_core::artifacts::*;
pub use producer::stage_producer;

use hubuum_storage_core::{
    HistoryArchiveDispatchReceipt, HistoryArchiveRetrievalAttempt,
    HistoryArchiveRetrievalObservation, HistoryArchiveRetrievalPlan, HistoryArchiveRetrievalPoll,
};

/// Resolve immutable bindings before admission. Only a committed physical grant
/// permits dispatch. Later workers use read-only observation.
#[async_trait::async_trait]
pub trait ArchiveRetrievalProvider: Send + Sync {
    async fn plan(
        &self,
        reference: &ArtifactReference,
    ) -> ArtifactResult<HistoryArchiveRetrievalPlan>;
    /// Reopen the publication once, and issue each granted restore once. Individual
    /// ambiguous outcomes are reconciled from their durable tickets.
    async fn dispatch(
        &self,
        reference: &ArtifactReference,
        attempts: Vec<HistoryArchiveRetrievalAttempt>,
    ) -> ArtifactResult<Vec<HistoryArchiveDispatchReceipt>>;
    async fn observe(
        &self,
        poll: &HistoryArchiveRetrievalPoll,
    ) -> ArtifactResult<HistoryArchiveRetrievalObservation>;
}
