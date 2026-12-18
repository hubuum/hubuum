use super::{DestinationId, HistoryArchiveCatalog, history_archive_encoded_size};
use crate::{DeletionControlState, DeletionCopyState, DeletionSubject, StorageError};
use crate::{HistoryLifecycleControl, HistoryWarmArchiveBinding};
use serde::Serialize;
use std::collections::BTreeSet;

/// A durable reference that an operator must account for before withdrawing a reader.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ArchiveDestinationReference {
    CurrentCatalog,
    CapturedReader,
    HistoricalLocation,
    PendingPublication,
    /// Catalog authority has switched. The original physical segments await retirement.
    MigrationSourceRetirement,
    /// A committed migration names this destination as its verified replacement.
    VerifiedMigrationReplacement,
    ProviderRetrieval,
    MovementTask,
    RetainedPolicy,
    ErasureSource,
    SurvivorReplacement,
}

/// Positive evidence across resources in a fenced operator snapshot. An empty set
/// still requires independent physical inventory and writer/policy drain.
#[derive(Debug, Serialize)]
pub struct HistoryArchiveDestinationReview {
    destination: DestinationId,
    recorded_references: BTreeSet<ArchiveDestinationReference>,
}

impl HistoryArchiveDestinationReview {
    pub const MAX_CATALOGS: usize = 1_000;
    pub const MAX_CATALOG_BYTES: usize = 64 * 1024 * 1024;

    pub fn new(destination: DestinationId) -> Self {
        Self {
            destination,
            recorded_references: BTreeSet::new(),
        }
    }

    pub fn record(&mut self, reference: ArchiveDestinationReference) {
        self.recorded_references.insert(reference);
    }

    pub fn contains(&self, reference: ArchiveDestinationReference) -> bool {
        self.recorded_references.contains(&reference)
    }

    /// Both adapters charge the logical catalog representation, including legacy rows.
    pub fn observe_catalog(
        &mut self,
        catalog: &HistoryArchiveCatalog,
        remaining: &mut usize,
    ) -> Result<(), StorageError> {
        *remaining -= history_archive_encoded_size(catalog, *remaining)?;
        if catalog
            .versions()
            .iter()
            .any(|member| member.location().identity().destination() == self.destination)
        {
            self.record(ArchiveDestinationReference::CurrentCatalog);
        }
        Ok(())
    }

    /// Prospective replacements may leave an earlier policy governing an older
    /// version. Report the retained policy even when it is no longer the latest.
    pub fn observe_policies(&mut self, control: &HistoryLifecycleControl) {
        let names_destination = |binding: Option<&HistoryWarmArchiveBinding>| {
            matches!(
                binding,
                Some(HistoryWarmArchiveBinding::Archive { destination, .. }) if *destination == self.destination
            )
        };
        if control
            .authority()
            .policies()
            .records()
            .iter()
            .any(|record| names_destination(record.proposal().warm_archive()))
        {
            self.record(ArchiveDestinationReference::RetainedPolicy);
        }
    }

    pub fn observe_erasure(&mut self, state: &DeletionControlState) {
        for intent in state.intents().values() {
            if let DeletionSubject::ArchiveCatalog { decision } = intent.subject() {
                for (id, copy) in decision.copies() {
                    if copy.location().identity().destination() == self.destination
                        && intent.effective_copy_state(*id) != Some(DeletionCopyState::Removed)
                    {
                        self.record(ArchiveDestinationReference::ErasureSource);
                    }
                    if copy.survivor_attempt().is_some_and(|attempt| {
                        attempt.replacement().destination() == self.destination
                    }) {
                        self.record(ArchiveDestinationReference::SurvivorReplacement);
                    }
                }
            }
        }
    }
}
