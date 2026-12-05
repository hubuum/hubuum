//! Bind a later erasure to an earlier, independently protected physical removal.
use super::*;
use crate::artifacts::ArtifactRetirementReceipt;
use sha2::{Digest, Sha256};

/// The original deletion decision and provider operation. Subsequent decisions
/// refer directly to the original tombstone, even after several erasures.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PriorArchiveRemoval {
    intent: Uuid,
    copy: Uuid,
}

pub struct CompletedArchiveRemoval<'a> {
    origin: PriorArchiveRemoval,
    source: &'a ArchiveSegmentObligation,
    resource: ResourceIdentity,
    owner: [u8; 32],
    retirement: &'a ArchiveSegmentRetirement,
}

pub struct VerifiedPriorArchiveRemoval {
    pub(super) origin: PriorArchiveRemoval,
    pub(super) location: ArtifactReference,
    pub(super) frames: NonZeroUsize,
    pub(super) owner: [u8; 32],
}

impl PriorArchiveRemoval {
    fn lookup(
        self,
        intents: &BTreeMap<Uuid, DeletionIntent>,
    ) -> Option<CompletedArchiveRemoval<'_>> {
        let intent = intents.get(&self.intent)?;
        let DeletionSubject::ArchiveCatalog { decision } = intent.subject() else {
            return None;
        };
        let source = decision.copies.get(&self.copy)?;
        if source.prior_removal.is_some()
            || intent.copies.get(&self.copy) != Some(&DeletionCopyState::Removed)
        {
            return None;
        }
        let resource = decision
            .targets
            .iter()
            .find(|t| source.versions.contains(&t.version()))?
            .resource();
        Some(CompletedArchiveRemoval {
            origin: self,
            source,
            resource,
            owner: source.creation_intent_digest?,
            retirement: intent.archive_retirement(self.copy)?,
        })
    }

    pub fn resolve(
        self,
        state: &DeletionControlState,
    ) -> Result<CompletedArchiveRemoval<'_>, StorageError> {
        self.lookup(state.intents())
            .ok_or_else(|| StorageError::conflict("Missing original physical archive removal"))
    }

    pub fn intent(self) -> Uuid {
        self.intent
    }
    pub fn copy(self) -> Uuid {
        self.copy
    }
}

impl CompletedArchiveRemoval<'_> {
    pub(in crate::deletion_control) fn origin(&self) -> PriorArchiveRemoval {
        self.origin
    }

    pub fn operation(&self) -> Uuid {
        self.origin.copy
    }
    pub fn location(&self) -> &ArtifactReference {
        self.source.location()
    }
    pub fn owner(&self) -> [u8; 32] {
        self.owner
    }
    pub fn commitment(&self) -> [u8; 32] {
        *self.retirement.commitment()
    }

    fn matches_receipt(&self, receipt: &ArtifactRetirementReceipt) -> bool {
        receipt.reference() == self.location()
            && receipt.intent_digest() == &self.owner
            && receipt.operation() == self.origin.copy.as_bytes()
            && <[u8; 32]>::from(Sha256::digest(receipt.issuer_response())) == self.commitment()
    }

    fn contains(&self, resource: ResourceIdentity, version: VersionIdentity) -> bool {
        self.resource == resource
            && (self.source.versions.contains(&version)
                || self
                    .source
                    .survivor_attempt
                    .as_ref()
                    .is_some_and(|a| a.contains_survivor(version)))
    }

    /// Match the fresh provider readback and the current selector against the
    /// original receipt and complete protected membership of this segment.
    pub fn verify(
        &self,
        receipt: &ArtifactRetirementReceipt,
        members: &[StorageRecordIdentity],
    ) -> Result<VerifiedPriorArchiveRemoval, StorageError> {
        if !self.matches_receipt(receipt)
            || members.is_empty()
            || !members
                .iter()
                .all(|m| self.contains(m.resource(), m.version()))
        {
            return Err(StorageError::conflict(
                "Prior removal differs from the verified issuer, operation or archive membership",
            ));
        }
        Ok(VerifiedPriorArchiveRemoval {
            origin: self.origin,
            location: self.location().clone(),
            frames: self.source.physical_frames,
            owner: self.owner,
        })
    }
}

impl DeletionControlState {
    fn original_archive_removals(&self) -> impl Iterator<Item = CompletedArchiveRemoval<'_>> {
        self.intents.iter().flat_map(move |(&intent, decision)| {
            decision
                .archive_retirements
                .keys()
                .filter_map(move |&copy| PriorArchiveRemoval { intent, copy }.lookup(&self.intents))
        })
    }

    /// The most recent completed original operation for each immutable source.
    pub fn completed_archive_removals(
        &self,
    ) -> BTreeMap<&ArtifactReference, CompletedArchiveRemoval<'_>> {
        let mut removed = BTreeMap::<_, CompletedArchiveRemoval<'_>>::new();
        for completed in self.original_archive_removals() {
            let reference = completed.source.location();
            if removed.get(reference).is_none_or(|old| {
                old.retirement.latest_revision() < completed.retirement.latest_revision()
            }) {
                removed.insert(reference, completed);
            }
        }
        removed
    }

    /// Restore the receipt each decision had to reference at admission. A
    /// retirement completed after that decision cannot create a prior obligation.
    pub(in crate::deletion_control) fn validate_archive_removal_history(
        &self,
    ) -> Result<(), StorageValidationError> {
        let mut history = BTreeMap::new();
        for record in self.original_archive_removals() {
            let revisions = history
                .entry(record.source.location())
                .or_insert_with(BTreeMap::new);
            if revisions
                .insert(record.retirement.latest_revision(), record.origin)
                .is_some()
            {
                return Err(invalid(
                    "Archive source has conflicting removals at the same revision",
                ));
            }
        }
        for intent in self.intents.values() {
            let DeletionSubject::ArchiveCatalog { decision } = intent.subject() else {
                continue;
            };
            for copy in decision.copies.values() {
                let prior = history
                    .get(copy.location())
                    .and_then(|revisions| revisions.range(..intent.generation()).next_back())
                    .map(|(_, origin)| *origin);
                if copy.prior_removal != prior {
                    return Err(invalid(
                        "Archive decision does not name the original removal completed before admission",
                    ));
                }
            }
            decision.validate_prior_removals(
                &self.intents,
                intent.generation(),
                &intent.archive_retirements,
            )?;
        }
        Ok(())
    }
}

impl ArchiveErasureDecision {
    pub(in crate::deletion_control) fn validate_prior_removals(
        &self,
        intents: &BTreeMap<Uuid, DeletionIntent>,
        generation: i64,
        retirements: &BTreeMap<Uuid, ArchiveSegmentRetirement>,
    ) -> Result<(), StorageValidationError> {
        for (id, copy) in &self.copies {
            let Some(origin) = copy.prior_removal else {
                continue;
            };
            let error = || {
                invalid(
                    "Prior physical removal differs from the original completed archive decision",
                )
            };
            let original = origin.lookup(intents).ok_or_else(error)?;
            let resource = self
                .targets
                .iter()
                .find(|t| copy.versions.contains(&t.version()))
                .ok_or_else(error)?
                .resource();
            if original.retirement.latest_revision() >= generation
                || original.location() != copy.location()
                || Some(original.owner) != copy.creation_intent_digest
                || original.source.physical_frames != copy.physical_frames
                || !copy
                    .versions
                    .iter()
                    .all(|v| original.contains(resource, *v))
                || retirements
                    .get(id)
                    .is_some_and(|r| r.commitment() != original.retirement.commitment())
            {
                return Err(error());
            }
        }
        Ok(())
    }
}

/// Protected disposition of a survivor publication which a later erasure retired.
/// Each removed replacement has fewer frames than its source. At most one
/// still-published segment can contain survivors at the end.
pub struct RetiredArchiveSurvivors<'a> {
    removed: Vec<CompletedArchiveRemoval<'a>>,
    remaining: Option<(&'a ArchiveSurvivorAttempt, &'a ArtifactReference)>,
}

impl DeletionControlState {
    pub fn retired_archive_survivors(
        &self,
        intent: Uuid,
        copy: Uuid,
    ) -> Result<Option<RetiredArchiveSurvivors<'_>>, StorageError> {
        let decision = self.archive_erasure(intent)?;
        let source = decision
            .copies()
            .get(&copy)
            .ok_or_else(|| StorageError::conflict("Unknown protected archive source"))?;
        let Some(attempt) = source.survivor_attempt() else {
            return Ok(None);
        };
        let Some(publication) = self.intents[&intent].survivor_publication(copy) else {
            return Ok(None);
        };
        let resource = decision
            .targets
            .iter()
            .find(|t| source.versions.contains(&t.version()))
            .expect("validated selected archive resource")
            .resource();
        let mut completed = self.completed_archive_removals();
        let mut next = Some((attempt, publication.reference()));
        let mut removed = Vec::new();
        while let Some((producer, reference)) = next {
            let Some(record) = completed.remove(reference) else {
                break;
            };
            // The previous producer authenticated the entire membership. Every
            // one of its frames must be selected or carried forward in this
            // original physical removal, under the exact same creation intent.
            if <[u8; 32]>::from(Sha256::digest(producer.encoded())) != record.owner
                || producer.versions().len() != record.source.physical_frames.get()
                || !producer
                    .versions()
                    .iter()
                    .all(|v| record.contains(resource, *v))
            {
                return Err(StorageError::conflict(
                    "Later removal does not account for the complete survivor publication",
                ));
            }
            next = if let Some(successor) = record.source.survivor_attempt() {
                let publication = self.intents[&record.origin.intent]
                    .survivor_publication(record.origin.copy)
                    .ok_or_else(|| {
                        StorageError::conflict(
                            "Missing protected successor for a retired mixed archive",
                        )
                    })?;
                Some((successor, publication.reference()))
            } else {
                None
            };
            removed.push(record);
        }
        Ok((!removed.is_empty()).then_some(RetiredArchiveSurvivors {
            removed,
            remaining: next,
        }))
    }
}

impl<'a> RetiredArchiveSurvivors<'a> {
    pub fn removed(&self) -> &[CompletedArchiveRemoval<'a>] {
        &self.removed
    }

    pub fn remaining(&self) -> Option<(&ArchiveSurvivorAttempt, &ArtifactReference)> {
        self.remaining
    }

    pub(super) fn confirm(
        &self,
        tombstones: &[ArtifactRetirementReceipt],
        retained: Option<&crate::artifacts::ArtifactPublicationReceipt>,
    ) -> Result<(), StorageError> {
        let final_matches = match (self.remaining, retained) {
            (Some((attempt, reference)), Some(receipt)) => {
                reference == receipt.reference() && attempt.encoded() == receipt.encoded_intent()
            }
            (None, None) => true,
            _ => false,
        };
        if !final_matches
            || tombstones.len() != self.removed.len()
            || !self
                .removed
                .iter()
                .zip(tombstones)
                .all(|(record, observed)| record.matches_receipt(observed))
        {
            return Err(StorageError::conflict(
                "Fresh issuer receipts must cover every retired replacement and its remaining survivors",
            ));
        }
        Ok(())
    }
}
