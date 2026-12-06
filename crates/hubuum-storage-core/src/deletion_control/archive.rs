//! Exact archive versions and their managed physical copies retained by an erasure decision.
use super::*;
mod handoff;
pub use handoff::{ArchiveSurvivorCatalogBatch, ArchiveSurvivorHandoff};
mod prior_removal;
mod retirement;
pub use prior_removal::{
    CompletedArchiveRemoval, PriorArchiveRemoval, RetiredArchiveSurvivors,
    VerifiedPriorArchiveRemoval,
};
mod survivor;
use crate::artifacts::{ArtifactIdentity, ArtifactReference};
use crate::{
    ArchiveCatalogWindowConfirmation, ArchiveRewriteFingerprint, DeclaredArchiveCopies,
    DeclaredArchiveCopyFingerprint, HistoryArchiveCatalog, HistoryArchiveCatalogUpdate,
    HistoryArchiveCatalogWindowReview, HistoryArchiveRewriteInventory,
    HistoryArchiveRewriteTargets, HistoryExpiryManifest, StorageRecordIdentity,
};
pub(super) use retirement::validate_archive_retirements;
pub use retirement::*;
use std::{collections::btree_map::Entry, num::NonZeroUsize};
pub(super) use survivor::validate_survivor_publications;
pub use survivor::{
    ArchiveSurvivorAttempt, ArchiveSurvivorPublication, ArchiveSurvivorRestrictions,
};

/// Once recorded, the scope survives a primary restore. The keys in `copies` are
/// receipt identities, independent of provider object names and subject versions.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(try_from = "ArchiveDecisionInput")]
pub struct ArchiveErasureDecision {
    #[serde(skip_serializing_if = "Option::is_none")]
    window: Option<ArchiveCatalogWindowConfirmation>,
    #[serde(skip_serializing_if = "DeclaredArchiveCopies::is_empty")]
    declared_copies: DeclaredArchiveCopies,
    review: ArchiveRewriteFingerprint,
    targets: Vec<StorageRecordIdentity>,
    copies: BTreeMap<Uuid, ArchiveSegmentObligation>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ArchiveSegmentObligation {
    location: ArtifactReference,
    versions: BTreeSet<VersionIdentity>,
    physical_frames: NonZeroUsize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    creation_intent_digest: Option<[u8; 32]>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    prior_removal: Option<PriorArchiveRemoval>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    survivor_attempt: Option<ArchiveSurvivorAttempt>,
}

/// A reviewed inventory accounts for each source with either a read of its frames
/// or fresh issuer evidence of an earlier protected removal.
pub struct ArchiveErasureInspection {
    declared_copies: DeclaredArchiveCopies,
    window: Option<ArchiveCatalogWindowConfirmation>,
    review: ArchiveRewriteFingerprint,
    frames: BTreeMap<ArtifactReference, NonZeroUsize>,
    survivor_attempts: BTreeMap<ArtifactReference, ArchiveSurvivorAttempt>,
    prior_removals: BTreeMap<ArtifactReference, VerifiedPriorArchiveRemoval>,
}

impl ArchiveErasureInspection {
    pub fn new(
        review: ArchiveRewriteFingerprint,
        frames: BTreeMap<ArtifactReference, NonZeroUsize>,
    ) -> Result<Self, StorageError> {
        if frames.len() > HistoryExpiryManifest::MAX_MEMBERS
            || frames
                .values()
                .any(|size| size.get() > crate::HISTORY_ARCHIVE_MAX_SEGMENT_RECORDS)
        {
            return Err(StorageError::input_too_large(
                "Inspected archive segments exceed the source or frame limit",
            ));
        }
        Ok(Self {
            window: None,
            declared_copies: DeclaredArchiveCopies::default(),
            review,
            frames,
            survivor_attempts: BTreeMap::new(),
            prior_removals: BTreeMap::new(),
        })
    }

    pub fn with_declared_copies(
        mut self,
        copies: DeclaredArchiveCopies,
        expected: Option<&DeclaredArchiveCopyFingerprint>,
    ) -> Result<Self, StorageError> {
        copies.require_review(&self.review, expected)?;
        self.declared_copies = copies;
        Ok(self)
    }

    pub fn with_window(mut self, review: &HistoryArchiveCatalogWindowReview) -> Self {
        self.window = Some(review.confirmation());
        self
    }

    pub fn window(&self) -> Option<&ArchiveCatalogWindowConfirmation> {
        self.window.as_ref()
    }

    pub fn with_survivor_attempt(
        mut self,
        source: &ArtifactReference,
        attempt: ArchiveSurvivorAttempt,
    ) -> Result<Self, StorageError> {
        if self.prior_removals.contains_key(source)
            || !self.frames.contains_key(source)
            || self
                .survivor_attempts
                .insert(source.clone(), attempt)
                .is_some()
        {
            return Err(StorageError::conflict(
                "Survivor attempt must name a distinct inspected source",
            ));
        }
        Ok(self)
    }

    pub fn with_prior_removal(
        mut self,
        verified: VerifiedPriorArchiveRemoval,
    ) -> Result<Self, StorageError> {
        let reference = verified.location.clone();
        if self
            .frames
            .insert(reference.clone(), verified.frames)
            .is_some()
            || self.frames.len() > HistoryExpiryManifest::MAX_MEMBERS
        {
            return Err(StorageError::conflict(
                "Prior removal overlaps or exceeds the inspected sources",
            ));
        }
        self.prior_removals.insert(reference, verified);
        Ok(self)
    }

    pub fn fingerprint(&self) -> &ArchiveRewriteFingerprint {
        &self.review
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ArchiveDecisionInput {
    #[serde(default)]
    declared_copies: DeclaredArchiveCopies,
    #[serde(default)]
    window: Option<ArchiveCatalogWindowConfirmation>,
    review: ArchiveRewriteFingerprint,
    targets: Vec<StorageRecordIdentity>,
    copies: BTreeMap<Uuid, ArchiveSegmentObligation>,
}

impl TryFrom<ArchiveDecisionInput> for ArchiveErasureDecision {
    type Error = StorageValidationError;

    fn try_from(input: ArchiveDecisionInput) -> Result<Self, Self::Error> {
        let targets = HistoryArchiveRewriteTargets::try_new(input.targets.iter().copied())
            .map_err(|e| invalid(e.message()))?;
        if !input.targets.windows(2).all(|pair| {
            (pair[0].resource(), pair[0].version()) < (pair[1].resource(), pair[1].version())
        }) {
            return Err(invalid(
                "Protected archive targets must be in canonical order",
            ));
        }
        if let Some(window) = &input.window {
            window.check_members(&input.targets)?;
        }
        let mut physical = BTreeSet::new();
        let mut replacements = BTreeSet::new();
        let mut frames = 0;
        for (id, copy) in &input.copies {
            if id.is_nil()
                || input.declared_copies.contains(*id)
                || !physical.insert(copy.location.identity())
                || copy.versions.is_empty()
                || copy.versions.len() > copy.physical_frames.get()
                || copy.physical_frames.get() > crate::HISTORY_ARCHIVE_MAX_SEGMENT_RECORDS
                || copy.creation_intent_digest == Some([0; 32])
                || (copy.prior_removal.is_some()
                    && (copy.survivor_attempt.is_some() || copy.creation_intent_digest.is_none()))
                || copy
                    .versions
                    .iter()
                    .any(|v| !targets.versions().contains_key(v))
            {
                return Err(invalid("Invalid protected archive copy membership"));
            }
            if !copy
                .versions
                .iter()
                .map(|version| targets.versions()[version])
                .all(|resource| {
                    resource == targets.versions()[copy.versions.first().expect("nonempty copy")]
                })
            {
                return Err(invalid("A protected archive segment cannot span resources"));
            }
            if let Some(attempt) = &copy.survivor_attempt {
                attempt.validate(copy, &targets)?;
                if !replacements.insert(attempt.replacement()) {
                    return Err(invalid("Multiple archive sources share a survivor attempt"));
                }
            }
            frames += copy.versions.len();
            if frames > HistoryExpiryManifest::MAX_MEMBERS {
                return Err(invalid(
                    "Protected archive selection exceeds its frame budget",
                ));
            }
        }
        if replacements.iter().any(|id| physical.contains(*id)) {
            return Err(invalid(
                "Survivor replacement aliases a reviewed archive source",
            ));
        }
        if input.copies.is_empty() {
            return Err(invalid(
                "The selection has no recorded physical archive copies",
            ));
        }
        Ok(Self {
            window: input.window,
            declared_copies: input.declared_copies,
            review: input.review,
            targets: input.targets,
            copies: input.copies,
        })
    }
}

impl ArchiveErasureDecision {
    /// The adapter holds the authority and inventory locks until admission commits.
    pub fn from_inventory(
        targets: &HistoryArchiveRewriteTargets,
        fence: ApplicationFence,
        mut inspected: ArchiveErasureInspection,
        inventory: HistoryArchiveRewriteInventory,
    ) -> Result<Self, StorageError> {
        inventory
            .fingerprint()
            .require_match(inspected.fingerprint())?;
        let observations = inventory.into_settled_observations(targets, fence)?;
        if let Some(window) = &inspected.window {
            window.check_snapshot(
                fence,
                observations.iter().map(|entry| entry.catalog_generation()),
            )?;
        }
        let mut selected = Vec::with_capacity(observations.len());
        let mut physical = BTreeMap::<ArtifactIdentity, ArchiveSegmentObligation>::new();
        for observation in observations {
            let target = observation.target();
            selected.push(target);
            for location in observation.locations() {
                let owner_digest = observation.retirement_intent_digest(location);
                let source = match physical.entry(location.identity().clone()) {
                    Entry::Occupied(entry) => entry.into_mut(),
                    Entry::Vacant(entry) => {
                        let prior = inspected.prior_removals.remove(location);
                        entry.insert(ArchiveSegmentObligation {
                        location: location.clone(),
                        versions: BTreeSet::new(),
                        creation_intent_digest: prior.as_ref().map(|proof| proof.owner),
                        prior_removal: prior.map(|proof| proof.origin),
                        survivor_attempt: inspected.survivor_attempts.remove(location),
                        physical_frames: inspected.frames.remove(location).ok_or_else(|| {
                            StorageError::conflict(
                                "A protected archive source lacks a physical frame inspection",
                            )
                        })?,
                    })
                    }
                };
                if &source.location != location {
                    return Err(StorageError::conflict(
                        "Archive observations disagree on the immutable manifest",
                    ));
                }
                if let Some(digest) = owner_digest
                    && source
                        .creation_intent_digest
                        .replace(digest)
                        .is_some_and(|old| old != digest)
                {
                    return Err(StorageError::conflict(
                        "Settled publications disagree on the archive creation intent",
                    ));
                }
                source.versions.insert(target.version());
            }
        }
        if !inspected.frames.is_empty() {
            return Err(StorageError::conflict(
                "Inspected archive source is outside the protected selection",
            ));
        }
        ArchiveDecisionInput {
            window: inspected.window,
            declared_copies: inspected.declared_copies,
            review: inspected.review,
            targets: selected,
            copies: physical
                .into_values()
                .map(|source| (Uuid::new_v4(), source))
                .collect(),
        }
        .try_into()
        .map_err(|e: StorageValidationError| StorageError::invalid_input(e.to_string()))
    }

    pub fn review(&self) -> &ArchiveRewriteFingerprint {
        &self.review
    }

    pub fn window(&self) -> Option<&ArchiveCatalogWindowConfirmation> {
        self.window.as_ref()
    }

    pub fn targets(&self) -> &[StorageRecordIdentity] {
        &self.targets
    }

    pub fn declared_copies(&self) -> &DeclaredArchiveCopies {
        &self.declared_copies
    }

    fn copy_ids(&self) -> impl Iterator<Item = Uuid> + '_ {
        self.copies
            .keys()
            .copied()
            .chain(self.declared_copies.entries().iter().map(|copy| copy.id()))
    }

    pub fn copies(&self) -> &BTreeMap<Uuid, ArchiveSegmentObligation> {
        &self.copies
    }

    /// Preparation advances the application fence. On retry or restore, a fresh
    /// snapshot must still account for every location before catalog withdrawal.
    pub fn confirm_locations(
        &self,
        inventory: HistoryArchiveRewriteInventory,
        fence: ApplicationFence,
    ) -> Result<(), StorageError> {
        self.confirmed_observations(inventory, fence).map(drop)
    }

    fn confirmed_observations(
        &self,
        inventory: HistoryArchiveRewriteInventory,
        fence: ApplicationFence,
    ) -> Result<Vec<crate::HistoryArchiveCopyHistory>, StorageError> {
        let targets = HistoryArchiveRewriteTargets::try_new(self.targets.iter().copied())?;
        let mut originals = BTreeMap::<VersionIdentity, BTreeSet<&ArtifactReference>>::new();
        for copy in self.copies.values() {
            for version in &copy.versions {
                originals
                    .entry(*version)
                    .or_default()
                    .insert(&copy.location);
            }
        }
        let observations = inventory.into_settled_observations(&targets, fence)?;
        for member in &observations {
            let expected = originals
                .remove(&member.target().version())
                .unwrap_or_default();
            if member
                .locations()
                .iter()
                .any(|location| !expected.contains(location))
            {
                return Err(StorageError::conflict(
                    "An archive location is outside the protected erasure decision",
                ));
            }
        }
        Ok(observations)
    }

    /// Compute the generation change under the adapter's catalog lock. The old
    /// locations remain obligations even after their selected descriptors disappear.
    pub fn withdraw_from(
        &self,
        catalog: &HistoryArchiveCatalog,
    ) -> Result<Option<HistoryArchiveCatalogUpdate>, StorageError> {
        let versions: BTreeSet<_> = self
            .targets
            .iter()
            .filter(|target| target.resource() == catalog.resource())
            .map(|t| t.version())
            .collect();
        if versions.is_empty() {
            return Err(StorageError::conflict(
                "Archive catalog is outside this deletion decision",
            ));
        }
        let all_selected: BTreeSet<_> =
            self.targets.iter().map(|target| target.version()).collect();
        for descriptor in catalog.versions() {
            let version = descriptor.identity().version();
            if versions.contains(&version) {
                if !self.copies.values().any(|copy| {
                    copy.location == *descriptor.location() && copy.versions.contains(&version)
                }) {
                    return Err(StorageError::conflict(
                        "Current archive descriptor is outside the protected scope",
                    ));
                }
            } else if descriptor
                .dependencies()
                .iter()
                .any(|version| all_selected.contains(version))
            {
                return Err(StorageError::conflict(
                    "A surviving archive descriptor depends on a selected version",
                ));
            }
        }
        catalog.withdraw_reviewed(&versions)
    }
}

impl ArchiveSegmentObligation {
    pub fn location(&self) -> &ArtifactReference {
        &self.location
    }

    pub fn versions(&self) -> &BTreeSet<VersionIdentity> {
        &self.versions
    }

    pub fn creation_intent_digest(&self) -> Option<[u8; 32]> {
        self.creation_intent_digest
    }

    pub fn prior_removal(&self) -> Option<PriorArchiveRemoval> {
        self.prior_removal
    }

    pub fn survivor_attempt(&self) -> Option<&ArchiveSurvivorAttempt> {
        self.survivor_attempt.as_ref()
    }

    pub fn surviving_frames(&self) -> usize {
        self.physical_frames.get() - self.versions.len()
    }
}

impl DeletionSubject {
    pub(super) fn accepts_copies(&self, copies: impl Iterator<Item = Uuid>) -> bool {
        match self {
            Self::ArchiveCatalog { decision } => {
                let copies: BTreeSet<_> = copies.collect();
                decision.copy_ids().collect::<BTreeSet<_>>() == copies
            }
            _ => copies.count() <= DELETION_CONTROL_MAX_COPIES,
        }
    }
}

impl DeletionControlState {
    /// A physical archive identity must name the same manifest in the catalog,
    /// every protected source obligation, and every survivor publication.
    pub fn confirm_archive_manifests<'a>(
        &'a self,
        observed: impl IntoIterator<Item = &'a ArtifactReference>,
    ) -> Result<(), StorageValidationError> {
        let protected = self.intents.values().flat_map(|intent| {
            let decision = match intent.subject() {
                DeletionSubject::ArchiveCatalog { decision } => Some(decision),
                _ => None,
            };
            decision
                .into_iter()
                .flat_map(|d| d.copies.values().map(ArchiveSegmentObligation::location))
                .chain(
                    intent
                        .survivor_publications
                        .values()
                        .map(ArchiveSurvivorPublication::reference),
                )
        });
        let mut manifests = BTreeMap::new();
        for reference in protected.chain(observed) {
            if manifests
                .insert(reference.identity(), reference.manifest_digest())
                .is_some_and(|previous| previous != reference.manifest_digest())
            {
                return Err(invalid(
                    "Conflicting manifests for the same immutable archive identity",
                ));
            }
        }
        Ok(())
    }

    pub fn record_archive_erasure(
        &self,
        id: Uuid,
        decision: ArchiveErasureDecision,
    ) -> Result<DeletionControlChange, StorageValidationError> {
        let copies = decision.copy_ids().collect();
        self.record_intent(id, DeletionSubject::ArchiveCatalog { decision }, copies)
    }

    pub fn archive_erasure(&self, id: Uuid) -> Result<&ArchiveErasureDecision, StorageError> {
        match self.intents().get(&id).map(DeletionIntent::subject) {
            Some(DeletionSubject::ArchiveCatalog { decision }) => Ok(decision),
            _ => Err(StorageError::conflict(
                "The intent does not authorize withdrawal of archive versions",
            )),
        }
    }
}

/// The trusted service holds the independent checkpoint session through the adapter commit.
pub struct ArchiveCatalogWithdrawal {
    expected: DeletionControlState,
    intent: Uuid,
    checkpoint: DeletionCheckpointIdentity,
    fence: ApplicationFence,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ArchiveCatalogWithdrawalReceipt {
    revision: i64,
    recorded_at: chrono::DateTime<chrono::Utc>,
    intent_checkpoint: DeletionCheckpointIdentity,
    withdrawn_descriptors: usize,
}

impl ArchiveCatalogWithdrawalReceipt {
    pub const fn revision(&self) -> i64 {
        self.revision
    }
    pub const fn withdrawn_descriptors(&self) -> usize {
        self.withdrawn_descriptors
    }
}

pub struct ArchiveCatalogWithdrawalOutcome {
    state: DeletionControlState,
    withdrawn_this_attempt: usize,
}

impl ArchiveCatalogWithdrawalOutcome {
    pub fn state(&self) -> &DeletionControlState {
        &self.state
    }
    pub const fn withdrawn_this_attempt(&self) -> usize {
        self.withdrawn_this_attempt
    }
}

impl ArchiveCatalogWithdrawal {
    pub fn new(
        expected: DeletionControlState,
        intent: Uuid,
        checkpoint: DeletionCheckpointIdentity,
        fence: ApplicationFence,
    ) -> Result<Self, StorageError> {
        expected.archive_erasure(intent)?;
        if fence.revision() != expected.revision() {
            return Err(StorageError::conflict(
                "Application fence differs from the protected archive decision",
            ));
        }
        Ok(Self {
            expected,
            intent,
            checkpoint,
            fence,
        })
    }
    pub const fn fence(&self) -> ApplicationFence {
        self.fence
    }
    pub fn expected(&self) -> &DeletionControlState {
        &self.expected
    }
    pub fn decision(&self) -> &ArchiveErasureDecision {
        self.expected
            .archive_erasure(self.intent)
            .expect("validated archive intent")
    }
    /// Commit this transition in the same transaction as all removed descriptors.
    /// A restored catalog can require another withdrawal under the original receipt.
    pub fn record_outcome(
        self,
        withdrawn: usize,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<ArchiveCatalogWithdrawalOutcome, StorageValidationError> {
        if withdrawn > self.decision().targets().len() {
            return Err(invalid("Withdrawal exceeds its exact protected scope"));
        }
        let mut next = self.expected;
        if next.intents[&self.intent].catalog_withdrawal.is_none() {
            next = next.successor()?;
            next.intents
                .get_mut(&self.intent)
                .expect("validated archive intent")
                .catalog_withdrawal = Some(ArchiveCatalogWithdrawalReceipt {
                revision: next.revision,
                recorded_at: now,
                intent_checkpoint: self.checkpoint,
                withdrawn_descriptors: withdrawn,
            });
        }
        Ok(ArchiveCatalogWithdrawalOutcome {
            state: next,
            withdrawn_this_attempt: withdrawn,
        })
    }
}

impl ArchiveErasureDecision {
    pub fn matches_inspection(
        &self,
        targets: &HistoryArchiveRewriteTargets,
        inspection: &ArchiveErasureInspection,
    ) -> Result<(), StorageError> {
        if inspection.declared_copies != self.declared_copies {
            return Err(StorageError::conflict(
                "Archive intent has different declared backup or replica copies",
            ));
        }
        if inspection.window() != self.window() {
            return Err(StorageError::conflict(
                "Archive intent has a different window confirmation",
            ));
        }
        self.matches_targets(targets, inspection.fingerprint())
    }

    pub fn matches_request(
        &self,
        targets: &HistoryArchiveRewriteTargets,
        expected: &ArchiveRewriteFingerprint,
    ) -> Result<(), StorageError> {
        if self.window().is_some() {
            return Err(StorageError::conflict(
                "Archive intent requires its original catalog window confirmation",
            ));
        }
        self.matches_targets(targets, expected)
    }

    fn matches_targets(
        &self,
        targets: &HistoryArchiveRewriteTargets,
        expected: &ArchiveRewriteFingerprint,
    ) -> Result<(), StorageError> {
        self.review.require_match(expected)?;
        if targets.versions().len() != self.targets.len()
            || self
                .targets
                .iter()
                .any(|target| targets.versions().get(&target.version()) != Some(&target.resource()))
        {
            return Err(StorageError::conflict(
                "Archive intent already has a different selection",
            ));
        }
        Ok(())
    }
}

impl crate::HistoryLifecycleAuthority {
    pub fn check_archive_erasure_holds(
        &self,
        targets: &HistoryArchiveRewriteTargets,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), StorageError> {
        use crate::{HistoryPolicyScope, StorageIdentityHistoryKind};
        let resources: BTreeSet<_> = targets.versions().values().copied().collect();
        if self
            .current_holds()
            .filter(|h| {
                h.is_active(now) && h.key().family() == StorageIdentityHistoryKind::Collection
            })
            .any(|hold| match hold.key().scope() {
                HistoryPolicyScope::Deployment => true,
                HistoryPolicyScope::Collection { identity } => resources.contains(&identity),
                HistoryPolicyScope::Class { .. } => false,
            })
        {
            return Err(StorageError::conflict(
                "An active history retention hold protects a selected collection version",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
