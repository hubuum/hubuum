//! Bounded catalog handoff under a protected erasure and a fresh issuer receipt.
use super::*;
use crate::artifacts::ArtifactPublicationReceipt;
use crate::{
    HISTORY_ARCHIVE_BATCH_BYTES, HISTORY_ARCHIVE_BATCH_ROWS, HistoryArchiveCatalogGeneration,
    HistoryArchiveDescriptor, history_archive_encoded_size,
};

pub struct ArchiveSurvivorHandoff {
    withdrawal: ArchiveCatalogWithdrawal,
    copy: Uuid,
    resource: ResourceIdentity,
}

pub struct ArchiveSurvivorCatalogBatch {
    generation: HistoryArchiveCatalogGeneration,
    remaining: usize,
    members: Vec<HistoryArchiveDescriptor>,
}

impl ArchiveSurvivorCatalogBatch {
    pub fn generation(&self) -> HistoryArchiveCatalogGeneration {
        self.generation
    }

    /// Includes current source members that did not fit in this batch.
    pub fn remaining(&self) -> usize {
        self.remaining
    }

    pub fn members(&self) -> &[HistoryArchiveDescriptor] {
        &self.members
    }
}

impl ArchiveSurvivorHandoff {
    pub fn new(
        withdrawal: ArchiveCatalogWithdrawal,
        copy: Uuid,
        receipt: &ArtifactPublicationReceipt,
    ) -> Result<Self, StorageError> {
        let decision = withdrawal.decision();
        let source = decision
            .copies()
            .get(&copy)
            .ok_or_else(|| StorageError::conflict("Unknown archive source for survivor handoff"))?;
        let attempt = source
            .survivor_attempt()
            .ok_or_else(|| StorageError::conflict("Missing protected survivor attempt"))?;
        let publication =
            withdrawal.expected().intents()[&withdrawal.intent].survivor_publication(copy);
        if receipt.encoded_intent() != attempt.encoded()
            || publication.is_none_or(|p| p.reference() != receipt.reference())
        {
            return Err(StorageError::conflict(
                "The original protected survivor publication must be verified before catalog handoff",
            ));
        }
        let resource = decision
            .targets()
            .iter()
            .find(|target| source.versions().contains(&target.version()))
            .expect("validated source has selected versions in one resource")
            .resource();
        Ok(Self {
            withdrawal,
            copy,
            resource,
        })
    }

    pub(super) fn into_withdrawal(self) -> ArchiveCatalogWithdrawal {
        self.withdrawal
    }

    pub fn withdrawal(&self) -> &ArchiveCatalogWithdrawal {
        &self.withdrawal
    }
    pub fn resource(&self) -> ResourceIdentity {
        self.resource
    }

    /// Adapters recheck the drain, holds and fence before observing or changing the catalog.
    pub fn observe(
        &self,
        catalog: &HistoryArchiveCatalog,
    ) -> Result<ArchiveSurvivorCatalogBatch, StorageError> {
        if catalog.resource() != self.resource {
            return Err(StorageError::conflict(
                "Catalog is outside the protected erasure",
            ));
        }
        let source = &self.withdrawal.decision().copies()[&self.copy];
        let attempt = source.survivor_attempt().expect("validated handoff");
        let restrictions = self
            .withdrawal
            .expected()
            .archive_survivor_restrictions(self.withdrawal.intent)?;
        let mut members = Vec::new();
        let mut remaining = 0;
        let mut bytes = 2;
        let mut full = false;
        for member in catalog
            .versions()
            .iter()
            .filter(|m| m.location() == source.location())
        {
            if !attempt.contains_survivor(member.identity().version())
                || !restrictions.permits(member.identity(), member.dependencies())
            {
                return Err(StorageError::conflict(
                    "A current source member is outside the protected survivors",
                ));
            }
            remaining += 1;
            if !full {
                bytes += history_archive_encoded_size(member, HISTORY_ARCHIVE_BATCH_BYTES)?
                    + usize::from(!members.is_empty());
                full = bytes > HISTORY_ARCHIVE_BATCH_BYTES
                    || members.len() == HISTORY_ARCHIVE_BATCH_ROWS;
                if !full {
                    members.push(member.clone());
                }
            }
        }
        if remaining != 0 && members.is_empty() {
            return Err(StorageError::input_too_large(
                "A survivor exceeds the catalog batch limit",
            ));
        }
        Ok(ArchiveSurvivorCatalogBatch {
            generation: catalog.generation(),
            remaining,
            members,
        })
    }

    /// Accept only moves of still-current members. A stale or fabricated batch cannot add a row,
    /// change logical commitments, or overwrite a member another handoff already moved.
    pub fn update(
        &self,
        catalog: &HistoryArchiveCatalog,
        expected: HistoryArchiveCatalogGeneration,
        replacements: Vec<HistoryArchiveDescriptor>,
    ) -> Result<HistoryArchiveCatalogUpdate, StorageError> {
        if catalog.generation() != expected {
            return Err(StorageError::conflict(
                "Archive catalog changed before survivor handoff",
            ));
        }
        let batch = self.observe(catalog)?;
        let mut members: BTreeMap<_, _> = batch
            .members
            .iter()
            .map(|m| (m.identity().version(), m))
            .collect();
        let publication = self.withdrawal.expected().intents()[&self.withdrawal.intent]
            .survivor_publication(self.copy)
            .expect("protected survivor publication");
        for replacement in &replacements {
            if replacement.location() != publication.reference()
                || members
                    .remove(&replacement.identity().version())
                    .is_none_or(|member| !member.same_relocated_version(replacement))
            {
                return Err(StorageError::conflict(
                    "Replacement differs from a current protected survivor",
                ));
            }
        }
        catalog.publication(expected, replacements)
    }
}
