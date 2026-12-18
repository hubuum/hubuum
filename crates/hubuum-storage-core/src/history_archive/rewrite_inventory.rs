use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use hubuum_domain::{ResourceIdentity, VersionIdentity};

use crate::{
    ApplicationFence, ArchiveRewriteFingerprint, DeletionControlState,
    HISTORY_ARCHIVE_MAX_CAPTURES, HistoryArchiveCopyHistory, HistoryArchiveRetrievalInventory,
    HistoryExpiryManifest, StorageError, StorageRecordIdentity,
};

/// Immutable exact versions shared by the storage observation and every segment in a rewrite.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HistoryArchiveRewriteTargets(Arc<BTreeMap<VersionIdentity, ResourceIdentity>>);

impl HistoryArchiveRewriteTargets {
    pub fn try_new(
        members: impl IntoIterator<Item = StorageRecordIdentity>,
    ) -> Result<Self, StorageError> {
        let mut versions = BTreeMap::new();
        for member in members {
            if versions.len() >= HistoryExpiryManifest::MAX_MEMBERS {
                return Err(StorageError::input_too_large(
                    "Too many history rewrite members",
                ));
            }
            if versions
                .insert(member.version(), member.resource())
                .is_some()
            {
                return Err(StorageError::invalid_input(
                    "Duplicate history rewrite version",
                ));
            }
        }
        if versions.is_empty() {
            return Err(StorageError::invalid_input(
                "Empty history rewrite selection",
            ));
        }
        Ok(Self(Arc::new(versions)))
    }

    pub fn versions(&self) -> &BTreeMap<VersionIdentity, ResourceIdentity> {
        &self.0
    }

    /// Stable provider request for this physical source and its part of the reviewed batch.
    pub fn source_rewrite_commitment(
        &self,
        manifest: &[u8; 32],
        selected: &BTreeSet<VersionIdentity>,
    ) -> [u8; 32] {
        let mut hash = Sha256::new();
        let single = selected.len() == self.versions().len();
        if single {
            // Retain the original wire commitment for existing single-source attempts.
            hash.update(b"hubuum/history/subset-rewrite/v1\0");
        } else {
            hash.update(b"hubuum/history/subset-rewrite/v2\0");
        }
        hash.update(manifest);
        for (version, resource) in self.versions() {
            if !single {
                hash.update([u8::from(selected.contains(version))]);
            }
            hash.update(resource.as_bytes());
            hash.update(version.as_bytes());
        }
        hash.finalize().into()
    }

    pub fn begin_inventory(&self, fence: ApplicationFence) -> HistoryArchiveInventoryScan {
        // Group reads so a native adapter can release one catalog before decoding the next.
        let mut targets: Vec<_> = self
            .versions()
            .iter()
            .map(|(&version, &resource)| StorageRecordIdentity::new(resource, version))
            .collect();
        targets.sort_unstable_by_key(|target| (target.resource(), target.version()));
        HistoryArchiveInventoryScan {
            pending: targets.into_iter(),
            frames_left: HistoryExpiryManifest::MAX_MEMBERS,
            captures_left: HISTORY_ARCHIVE_MAX_CAPTURES,
            readers_left: HISTORY_ARCHIVE_MAX_CAPTURES,
            retrievals_left: HistoryArchiveRetrievalInventory::MAX_ATTEMPTS,
            inventory: HistoryArchiveRewriteInventory {
                targets: self.clone(),
                fence,
                observations: Vec::with_capacity(self.0.len()),
            },
        }
    }
}

/// Keep one adapter-owned snapshot until the exact requested membership is complete.
pub struct HistoryArchiveInventoryScan {
    pending: std::vec::IntoIter<StorageRecordIdentity>,
    frames_left: usize,
    captures_left: usize,
    readers_left: usize,
    retrievals_left: usize,
    inventory: HistoryArchiveRewriteInventory,
}

impl HistoryArchiveInventoryScan {
    pub fn next_target(&self) -> Option<StorageRecordIdentity> {
        self.pending.as_slice().first().copied()
    }

    pub fn record(&mut self, observation: HistoryArchiveCopyHistory) -> Result<(), StorageError> {
        if self.next_target() != Some(observation.target())
            || observation.fence() != self.inventory.fence
        {
            return Err(StorageError::conflict(
                "Archive copy observation differs from the requested version or fence",
            ));
        }
        let frames_left = self
            .frames_left
            .checked_sub(observation.locations().len() + observation.result_copies().len())
            .ok_or_else(|| {
                StorageError::input_too_large("Too many selected physical history frames")
            })?;
        let captures_left = self
            .captures_left
            .checked_sub(observation.retained_source_captures())
            .ok_or_else(|| {
                StorageError::input_too_large(
                    "Too many retained source captures across selected history versions",
                )
            })?;
        let readers_left = self
            .readers_left
            .checked_sub(observation.retained_segment_readers())
            .ok_or_else(|| {
                StorageError::input_too_large(
                    "Too many reader pins across selected archive segments",
                )
            })?;
        self.retrievals_left = self
            .retrievals_left
            .checked_sub(observation.retrieval_attempts().len())
            .ok_or_else(|| {
                StorageError::input_too_large(
                    "Too many provider retrievals across selected history versions",
                )
            })?;
        self.readers_left = readers_left;
        self.frames_left = frames_left;
        self.captures_left = captures_left;
        self.pending.next();
        self.inventory.observations.push(observation);
        Ok(())
    }

    pub fn finish(self) -> Result<HistoryArchiveRewriteInventory, StorageError> {
        if self.next_target().is_some() {
            return Err(StorageError::conflict(
                "Archive rewrite inventory is incomplete",
            ));
        }
        Ok(self.inventory)
    }
}

/// All selected versions, including versions with no published archive locations.
pub struct HistoryArchiveRewriteInventory {
    targets: HistoryArchiveRewriteTargets,
    fence: ApplicationFence,
    observations: Vec<HistoryArchiveCopyHistory>,
}

impl HistoryArchiveRewriteInventory {
    pub fn confirm_manifests(&self, control: &DeletionControlState) -> Result<(), StorageError> {
        control
            .confirm_archive_manifests(
                self.observations
                    .iter()
                    .flat_map(HistoryArchiveCopyHistory::locations),
            )
            .map_err(|e| StorageError::conflict(e.to_string()))
    }

    pub fn fingerprint(&self) -> ArchiveRewriteFingerprint {
        ArchiveRewriteFingerprint::from_observations(&self.observations)
    }

    /// Return the complete review, including the claims blocking a rewrite.
    pub fn into_review(
        self,
        targets: &HistoryArchiveRewriteTargets,
        fence: ApplicationFence,
    ) -> Result<Vec<HistoryArchiveCopyHistory>, StorageError> {
        if self.fence != fence || &self.targets != targets {
            return Err(StorageError::conflict(
                "Archive rewrite observation belongs to a different selection or fence",
            ));
        }
        Ok(self.observations)
    }

    /// Release observations for rewrite planning only after every selected publication settles.
    pub fn into_settled_observations(
        self,
        targets: &HistoryArchiveRewriteTargets,
        fence: ApplicationFence,
    ) -> Result<Vec<HistoryArchiveCopyHistory>, StorageError> {
        let observations = self.into_review(targets, fence)?;
        if observations
            .iter()
            .any(|item| !item.pending_publications().is_empty())
        {
            return Err(StorageError::conflict(
                "The selected history version has an unsettled archive publication",
            ));
        }
        if observations
            .iter()
            .any(|item| !item.result_copies().is_empty())
        {
            return Err(StorageError::conflict(
                "The selected history version has a retained task result",
            ));
        }
        if observations
            .iter()
            .any(|item| !item.retrieval_attempts().is_empty())
        {
            return Err(StorageError::conflict(
                "The selected history version has a retained provider retrieval",
            ));
        }
        Ok(observations)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::artifacts::{ArtifactIdentity, ArtifactReference, DestinationId};
    use crate::{HistoryArchiveCatalog, StorageErrorKind};
    use uuid::Uuid;

    fn target() -> StorageRecordIdentity {
        StorageRecordIdentity::new(ResourceIdentity::generate(), VersionIdentity::generate())
    }

    fn observation(
        target: StorageRecordIdentity,
        fence: ApplicationFence,
        copies: usize,
    ) -> HistoryArchiveCopyHistory {
        let destination = DestinationId::generate();
        let copies = (0..copies)
            .map(|_| ArtifactReference::from_catalog(ArtifactIdentity::new(destination), [1; 32]));
        HistoryArchiveCopyHistory::from_locations(
            target,
            fence,
            &HistoryArchiveCatalog::empty(target.resource()),
            copies,
        )
        .unwrap()
    }

    #[rstest::rstest]
    #[case::at_limit(500, true)]
    #[case::one_over(501, false)]
    fn physical_copy_limit_is_shared_between_versions(
        #[case] second_copies: usize,
        #[case] fits: bool,
    ) {
        let targets = HistoryArchiveRewriteTargets::try_new([target(), target()]).unwrap();
        let fence = ApplicationFence::new(Uuid::new_v4(), 0).unwrap();
        let mut scan = targets.begin_inventory(fence);
        scan.record(observation(scan.next_target().unwrap(), fence, 500))
            .unwrap();
        let second = scan.record(observation(
            scan.next_target().unwrap(),
            fence,
            second_copies,
        ));
        if fits {
            second.unwrap();
            assert_eq!(
                scan.finish()
                    .unwrap()
                    .into_settled_observations(&targets, fence)
                    .unwrap()
                    .len(),
                2
            );
        } else {
            assert_eq!(second.unwrap_err().kind(), StorageErrorKind::InputTooLarge);
            assert!(scan.finish().is_err());
        }
    }

    #[rstest::rstest]
    #[case::at_limit(512, true)]
    #[case::over_limit(513, false)]
    fn shared_segment_retrievals_are_bounded_across_the_review(
        #[case] attempts: usize,
        #[case] fits: bool,
    ) {
        let targets = HistoryArchiveRewriteTargets::try_new([target(), target()]).unwrap();
        let fence = ApplicationFence::new(Uuid::new_v4(), 0).unwrap();
        let source = ArtifactReference::from_catalog(
            ArtifactIdentity::new(DestinationId::generate()),
            [1; 32],
        );
        let index = HistoryArchiveRetrievalInventory::from_attempts(
            (0..attempts).map(|_| (source.identity().clone(), Uuid::new_v4())),
        )
        .unwrap();
        let mut scan = targets.begin_inventory(fence);
        let copy = |member: StorageRecordIdentity| {
            HistoryArchiveCopyHistory::from_locations(
                member,
                fence,
                &HistoryArchiveCatalog::empty(member.resource()),
                [source.clone()],
            )
            .unwrap()
            .with_retrieval_inventory(&index)
        };
        scan.record(copy(scan.next_target().unwrap())).unwrap();
        let second = scan.record(copy(scan.next_target().unwrap()));
        if fits {
            second.unwrap();
            let entries = scan.finish().unwrap().into_review(&targets, fence).unwrap();
            assert_eq!(entries[0].retrieval_attempts().len(), attempts);
            assert_eq!(
                entries[0].retrieval_attempts(),
                entries[1].retrieval_attempts()
            );
        } else {
            assert_eq!(second.unwrap_err().kind(), StorageErrorKind::InputTooLarge);
            assert!(scan.finish().is_err());
        }
    }

    #[rstest::rstest]
    #[case::at_limit(512, true)]
    #[case::over_limit(513, false)]
    fn batch_charges_each_versions_readers_of_the_shared_segment(
        #[case] readers: usize,
        #[case] fits: bool,
    ) {
        let targets = HistoryArchiveRewriteTargets::try_new([target(), target()]).unwrap();
        let fence = ApplicationFence::new(Uuid::new_v4(), 0).unwrap();
        let source = ArtifactReference::from_catalog(
            ArtifactIdentity::new(DestinationId::generate()),
            [9; 32],
        );
        let ids: Vec<_> = (0..readers).map(|_| Uuid::new_v4()).collect();
        let observe = |member: StorageRecordIdentity| {
            HistoryArchiveCopyHistory::from_locations(
                member,
                fence,
                &HistoryArchiveCatalog::empty(member.resource()),
                [source.clone()],
            )
            .unwrap()
            .with_segment_readers(ids.iter().map(|id| (*id, source.identity().clone())))
            .unwrap()
        };
        let mut scan = targets.begin_inventory(fence);
        scan.record(observe(scan.next_target().unwrap())).unwrap();
        let second = scan.record(observe(scan.next_target().unwrap()));
        if fits {
            second.unwrap();
            assert_eq!(
                scan.finish()
                    .unwrap()
                    .into_review(&targets, fence)
                    .unwrap()
                    .len(),
                2
            );
        } else {
            assert_eq!(second.unwrap_err().kind(), StorageErrorKind::InputTooLarge);
            assert!(scan.finish().is_err());
        }
    }

    #[test]
    fn missing_observation_cannot_be_treated_as_a_hot_only_version() {
        let targets = HistoryArchiveRewriteTargets::try_new([target(), target()]).unwrap();
        let fence = ApplicationFence::new(Uuid::new_v4(), 0).unwrap();
        let mut scan = targets.begin_inventory(fence);
        scan.record(observation(scan.next_target().unwrap(), fence, 0))
            .unwrap();
        assert!(scan.finish().is_err());
    }

    #[rstest::rstest]
    #[case::other_version(true)]
    #[case::other_fence(false)]
    fn review_cannot_be_reused_for_another_selection_or_fence(#[case] other_version: bool) {
        let targets = HistoryArchiveRewriteTargets::try_new([target()]).unwrap();
        let fence = ApplicationFence::new(Uuid::new_v4(), 0).unwrap();
        let mut scan = targets.begin_inventory(fence);
        scan.record(observation(scan.next_target().unwrap(), fence, 0))
            .unwrap();
        let (requested, fence) = if other_version {
            (
                HistoryArchiveRewriteTargets::try_new([target()]).unwrap(),
                fence,
            )
        } else {
            (
                targets,
                ApplicationFence::new(fence.incarnation(), 1).unwrap(),
            )
        };
        assert_eq!(
            scan.finish()
                .unwrap()
                .into_review(&requested, fence)
                .unwrap_err()
                .kind(),
            StorageErrorKind::Conflict
        );
    }
}
