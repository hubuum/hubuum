//! Original filesystem readback and member evidence required for catalog cutover.
use super::{
    CurrentWarmMigration, HistoryArchiveCatalog, HistoryArchiveCatalogUpdate,
    HistoryArchiveDescriptor, HistoryWarmMigrationAttempt,
};
use crate::StorageError;
use crate::artifacts::{ArtifactPublicationReceipt, ArtifactReference};

/// A productive worker owns this proof only after the original filesystem
/// reopens the published output, verifies all bytes, and answers its challenge.
pub struct HistoryWarmMigrationPublication {
    attempt: HistoryWarmMigrationAttempt,
    replacements: Vec<HistoryArchiveDescriptor>,
    reference: ArtifactReference,
    response: [u8; 32],
}

impl HistoryWarmMigrationPublication {
    pub fn from_readback(
        attempt: HistoryWarmMigrationAttempt,
        replacements: Vec<HistoryArchiveDescriptor>,
        readback: ArtifactPublicationReceipt,
    ) -> Result<Self, StorageError> {
        let work = attempt.assignment();
        let output = readback.reference();
        let response = readback
            .completion_response(Some(*work.output().publication_commitment()))
            .ok_or_else(|| {
                StorageError::conflict("Migration output was verified by a different filesystem")
            })?;
        if readback.encoded_intent() != attempt.intent().encoded()
            || output.identity() != work.location()
            || replacements.len() != work.sources().len()
            || !work
                .sources()
                .zip(&replacements)
                .all(|(original, replacement)| {
                    original.same_relocated_version(replacement) && replacement.location() == output
                })
        {
            return Err(StorageError::conflict(
                "Published migration differs from its reserved output or original members",
            ));
        }
        Ok(Self {
            attempt,
            replacements,
            reference: output.clone(),
            response,
        })
    }

    pub const fn attempt(&self) -> &HistoryWarmMigrationAttempt {
        &self.attempt
    }
    pub const fn reference(&self) -> &ArtifactReference {
        &self.reference
    }
    pub const fn provider_response(&self) -> &[u8; 32] {
        &self.response
    }
    pub fn replacements(&self) -> &[HistoryArchiveDescriptor] {
        &self.replacements
    }

    /// Called under the adapter's catalog, policy, task and reservation locks.
    pub fn catalog_update(
        &self,
        catalog: &HistoryArchiveCatalog,
        current: &CurrentWarmMigration<'_>,
    ) -> Result<HistoryArchiveCatalogUpdate, StorageError> {
        let work = self.attempt.assignment();
        if current.assignment() != work
            || current.checked_at() >= self.attempt.cutoff()
            || !current.permits_at(current.checked_at())
        {
            return Err(StorageError::conflict(
                "Migration authority or task deadline changed before publication",
            ));
        }
        let plan = work.selection().confirm(
            catalog,
            self.attempt.permit().application().fence(),
            work.review(),
        )?;
        if plan.sources().members().iter().copied().ne(work.sources()) {
            return Err(StorageError::conflict(
                "Original migration source no longer owns every assigned version",
            ));
        }
        catalog.publication(plan.sources().generation(), self.replacements.clone())
    }
}
