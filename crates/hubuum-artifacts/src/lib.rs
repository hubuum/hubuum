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
pub use filesystem::{FilesystemArtifactStore, FilesystemError};
pub use hubuum_storage_core::artifacts::*;
pub use producer::stage_producer;

/// Observe the exact physical ticket from a committed poll without dispatching a restore.
#[async_trait::async_trait]
pub trait ArchiveRetrievalObserver: Send + Sync {
    async fn observe(
        &self,
        poll: &hubuum_storage_core::HistoryArchiveRetrievalPoll,
    ) -> ArtifactResult<hubuum_storage_core::HistoryArchiveRetrievalObservation>;
}
