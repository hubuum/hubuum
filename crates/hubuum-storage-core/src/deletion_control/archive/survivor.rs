//! A replacement attempt reserved by the original independently protected erasure decision.
use super::*;
use crate::HISTORY_ARCHIVE_PUBLICATION_MANIFEST_BYTES;
use std::fmt;

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ArchiveSurvivorAttempt {
    replacement: ArtifactIdentity,
    commitment: [u8; 32],
    encoded: Vec<u8>,
    versions: BTreeSet<VersionIdentity>,
}

impl fmt::Debug for ArchiveSurvivorAttempt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ArchiveSurvivorAttempt")
            .field("replacement", &self.replacement)
            .finish_non_exhaustive()
    }
}

impl ArchiveSurvivorAttempt {
    pub fn new(
        replacement: ArtifactIdentity,
        commitment: [u8; 32],
        encoded: Vec<u8>,
        versions: BTreeSet<VersionIdentity>,
    ) -> Result<Self, StorageError> {
        if encoded.is_empty() || commitment == [0; 32] || versions.is_empty() {
            return Err(StorageError::invalid_input(
                "Missing archive survivor intent",
            ));
        }
        if encoded.len() > HISTORY_ARCHIVE_PUBLICATION_MANIFEST_BYTES
            || versions.len() > crate::HISTORY_ARCHIVE_MAX_SEGMENT_RECORDS
        {
            return Err(StorageError::input_too_large(
                "Archive survivor intent exceeds the metadata budget",
            ));
        }
        Ok(Self {
            replacement,
            commitment,
            encoded,
            versions,
        })
    }

    pub(super) fn versions(&self) -> &BTreeSet<VersionIdentity> {
        &self.versions
    }

    pub fn contains_survivor(&self, version: VersionIdentity) -> bool {
        self.versions.contains(&version)
    }

    pub fn replacement(&self) -> &ArtifactIdentity {
        &self.replacement
    }

    /// Retained only in protected control. Decode and authenticate at the original issuer.
    pub fn encoded(&self) -> &[u8] {
        &self.encoded
    }

    pub(super) fn validate(
        &self,
        source: &ArchiveSegmentObligation,
        targets: &HistoryArchiveRewriteTargets,
    ) -> Result<(), StorageValidationError> {
        if source.surviving_frames() == 0
            || self.versions.len() != source.surviving_frames()
            || self
                .versions
                .iter()
                .any(|id| targets.versions().contains_key(id))
            || self.replacement.destination() != source.location.identity().destination()
            || self.encoded.is_empty()
            || self.encoded.len() > HISTORY_ARCHIVE_PUBLICATION_MANIFEST_BYTES
            || self.commitment
                != targets
                    .source_rewrite_commitment(source.location.manifest_digest(), &source.versions)
        {
            return Err(invalid(
                "Survivor attempt differs from the protected source or reviewed selection",
            ));
        }
        Ok(())
    }
}

impl ArchiveErasureDecision {
    /// A reserved producer may already have published. Include its survivor versions in
    /// subsequent reviews and bind the authentic original owner once the manifest is known.
    pub(in crate::deletion_control) fn account_for_prior_replacements<'a>(
        &mut self,
        intents: impl Iterator<Item = &'a DeletionIntent>,
        before_revision: Option<i64>,
    ) -> Result<(), StorageValidationError> {
        use sha2::{Digest, Sha256};

        let selected: BTreeSet<_> = self.targets.iter().map(|target| target.version()).collect();
        let observed: BTreeMap<_, _> = self
            .copies
            .iter()
            .map(|(id, copy)| (copy.location.identity().clone(), *id))
            .collect();
        for intent in intents {
            let DeletionSubject::ArchiveCatalog { decision } = intent.subject() else {
                continue;
            };
            for (id, source) in decision.copies() {
                let Some(attempt) = source.survivor_attempt() else {
                    continue;
                };
                let mut intersection = attempt.versions.intersection(&selected).peekable();
                if intersection.peek().is_none() {
                    continue;
                }
                let missing = || {
                    invalid(
                        "A prior survivor replacement for a selected version is missing from the reviewed archive inventory",
                    )
                };
                let copy = self
                    .copies
                    .get_mut(observed.get(attempt.replacement()).ok_or_else(missing)?)
                    .expect("copy is indexed by its verified identity");
                if !intersection.all(|version| copy.versions.contains(version)) {
                    return Err(missing());
                }
                if let Some(publication) = intent
                    .survivor_publication(*id)
                    .filter(|p| before_revision.is_none_or(|cutoff| p.revision() < cutoff))
                {
                    if publication.reference() != copy.location() {
                        return Err(missing());
                    }
                    let digest = Sha256::digest(attempt.encoded()).into();
                    if copy
                        .creation_intent_digest
                        .replace(digest)
                        .is_some_and(|old| old != digest)
                    {
                        return Err(invalid(
                            "Review and prior survivor publication disagree on the original owner",
                        ));
                    }
                }
            }
        }
        Ok(())
    }
}

/// Independent erasures that can invalidate a replacement after its original review.
pub struct ArchiveSurvivorRestrictions {
    resources: BTreeSet<ResourceIdentity>,
    versions: BTreeSet<VersionIdentity>,
}

impl DeletionControlState {
    pub fn archive_survivor_restrictions(
        &self,
        erasure: Uuid,
    ) -> Result<ArchiveSurvivorRestrictions, StorageError> {
        self.archive_erasure(erasure)?;
        Ok(self.survivor_restrictions_except(Some(erasure)))
    }

    /// Restrictions already in force before reserving a new producer.
    pub fn prior_archive_survivor_restrictions(&self) -> ArchiveSurvivorRestrictions {
        self.survivor_restrictions_except(None)
    }

    fn survivor_restrictions_except(&self, except: Option<Uuid>) -> ArchiveSurvivorRestrictions {
        let mut resources = BTreeSet::new();
        let mut versions = BTreeSet::new();
        for (id, intent) in self.intents() {
            if Some(*id) == except {
                continue;
            }
            match intent.subject() {
                DeletionSubject::Resource { identity, .. } => {
                    resources.insert(*identity);
                }
                DeletionSubject::Version { identity } => {
                    versions.insert(*identity);
                }
                DeletionSubject::ArchiveCatalog { decision } => {
                    versions.extend(decision.targets().iter().map(|target| target.version()));
                }
            }
        }
        ArchiveSurvivorRestrictions {
            resources,
            versions,
        }
    }
}

impl ArchiveSurvivorRestrictions {
    pub fn permits(&self, member: StorageRecordIdentity, dependencies: &[VersionIdentity]) -> bool {
        !self.resources.contains(&member.resource())
            && !self.versions.contains(&member.version())
            && dependencies
                .iter()
                .all(|version| !self.versions.contains(version))
    }
}

/// Provider readback under the original protected producer. The catalog can still reference the source.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ArchiveSurvivorPublication {
    revision: i64,
    withdrawal_checkpoint: DeletionCheckpointIdentity,
    reference: ArtifactReference,
}

impl ArchiveSurvivorPublication {
    pub fn reference(&self) -> &ArtifactReference {
        &self.reference
    }
    pub(in crate::deletion_control) fn revision(&self) -> i64 {
        self.revision
    }
}

impl DeletionIntent {
    pub fn survivor_publication(&self, copy: Uuid) -> Option<&ArchiveSurvivorPublication> {
        self.survivor_publications.get(&copy)
    }
}

pub(in crate::deletion_control) fn validate_survivor_publications(
    intent: &IntentInput,
) -> Result<(), StorageValidationError> {
    for (copy, publication) in &intent.survivor_publications {
        let DeletionSubject::ArchiveCatalog { decision } = &intent.subject else {
            return Err(invalid("Only archive erasures have survivor publications"));
        };
        if intent
            .catalog_withdrawal
            .as_ref()
            .is_none_or(|w| publication.revision <= w.revision())
            || decision
                .copies()
                .get(copy)
                .and_then(ArchiveSegmentObligation::survivor_attempt)
                .is_none_or(|plan| plan.replacement() != publication.reference.identity())
        {
            return Err(invalid(
                "Survivor publication differs from its protected replacement or withdrawal",
            ));
        }
    }
    Ok(())
}

impl DeletionControlState {
    pub fn record_archive_survivor_publication(
        &self,
        erasure: Uuid,
        copy: Uuid,
        receipt: &crate::artifacts::ArtifactPublicationReceipt,
        checkpoint: DeletionCheckpointIdentity,
    ) -> Result<DeletionControlChange, StorageError> {
        let plan = self
            .archive_erasure(erasure)?
            .copies()
            .get(&copy)
            .and_then(ArchiveSegmentObligation::survivor_attempt)
            .ok_or_else(|| StorageError::conflict("No protected producer for this source"))?;
        let intent = &self.intents[&erasure];
        if receipt.reference().identity() != plan.replacement()
            || receipt.encoded_intent() != plan.encoded()
            || intent.catalog_withdrawal.is_none()
        {
            return Err(StorageError::conflict(
                "Publication receipt differs from the original protected survivor attempt",
            ));
        }
        let next = if let Some(prior) = intent.survivor_publication(copy) {
            if prior.reference() != receipt.reference() {
                return Err(StorageError::conflict(
                    "Survivor replacement differs from its protected publication",
                ));
            }
            self.clone()
        } else {
            self.confirm_archive_manifests([receipt.reference()])
                .map_err(|e| StorageError::conflict(e.to_string()))?;
            let mut next = self
                .successor()
                .map_err(|e| StorageError::conflict(e.to_string()))?;
            let publication = ArchiveSurvivorPublication {
                revision: next.revision,
                withdrawal_checkpoint: checkpoint,
                reference: receipt.reference().clone(),
            };
            next.intents
                .get_mut(&erasure)
                .expect("validated archive erasure")
                .survivor_publications
                .insert(copy, publication);
            next
        };
        Ok(DeletionControlChange {
            previous: self.clone(),
            next,
        })
    }
}
