use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::{DateTime, Utc};
use hubuum_domain::{ResourceIdentity, VersionIdentity};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::str::FromStr;
use uuid::Uuid;

use crate::artifacts::{ArtifactId, ArtifactIdentity, DestinationId};
use crate::{HistoryPublicationRegistry, StorageValidationError};

/// Canonical unpadded base64url SHA-256 commitment to one version's observed inventory.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(try_from = "String")]
pub struct ArchiveInventoryFingerprint(String);

impl FromStr for ArchiveInventoryFingerprint {
    type Err = StorageValidationError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let mut bytes = [0; 32];
        if value.len() != 43 || URL_SAFE_NO_PAD.decode_slice(value, &mut bytes) != Ok(32) {
            return Err(StorageValidationError::invalid(
                "Expected a canonical archive inventory fingerprint",
            ));
        }
        Ok(Self(value.to_owned()))
    }
}

impl TryFrom<String> for ArchiveInventoryFingerprint {
    type Error = StorageValidationError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        value.parse()
    }
}

impl ArchiveInventoryFingerprint {
    pub(super) fn from_digest(bytes: [u8; 32]) -> Self {
        Self(URL_SAFE_NO_PAD.encode(bytes))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Domain-separated commitment to the complete, ordered exact-version rewrite review.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(transparent)]
pub struct ArchiveRewriteFingerprint(ArchiveInventoryFingerprint);

impl FromStr for ArchiveRewriteFingerprint {
    type Err = StorageValidationError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        value.parse().map(Self)
    }
}

impl ArchiveRewriteFingerprint {
    pub(super) fn as_str(&self) -> &str {
        self.0.as_str()
    }

    pub(super) fn from_observations(observations: &[HistoryArchiveCopyHistory]) -> Self {
        let mut digest = Sha256::new();
        digest.update(b"hubuum/archive-rewrite-review/v1\0");
        digest.update((observations.len() as u64).to_be_bytes());
        // The scan enforces resource/version order. Each fixed-width commitment
        // covers its own target, incarnation, revision and observed copies.
        for observation in observations {
            digest.update(observation.inventory_fingerprint().as_str().as_bytes());
            for (source, owner) in &observation.settled_artifacts {
                digest.update(b"archive-settled-owner\0");
                let id = source.identity();
                digest.update(id.destination().as_bytes());
                digest.update(id.artifact().as_bytes());
                digest.update(id.attempt().as_bytes());
                digest.update(id.version().as_bytes());
                digest.update(source.manifest_digest());
                digest.update(owner);
            }
        }
        Self(ArchiveInventoryFingerprint(
            URL_SAFE_NO_PAD.encode(digest.finalize()),
        ))
    }

    pub fn require_match(&self, expected: &Self) -> Result<(), StorageError> {
        if self != expected {
            return Err(StorageError::conflict(
                "The selected archive inventory changed; review every target again",
            ));
        }
        Ok(())
    }
}

use super::{
    ApplicationFence, ArtifactReference, HISTORY_ARCHIVE_MAX_CAPTURES, HistoryArchiveCatalog,
    HistoryArchiveCatalogGeneration, HistoryArchiveHandoffAudit, HistoryArchiveHandoffRecord,
    StorageError, StorageRecordIdentity,
};

use crate::{HistoryPolicyReference, HistoryPolicyScope, StorageIdentityHistoryKind};

/// Physical source removal for the selected version. The original authorization
/// remains a managed copy until its protected projection is erased.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct HistoryArchiveSourceRetirement {
    publication: Uuid,
    retired_at: DateTime<Utc>,
    policy: HistoryPolicyReference,
    authorization_retained: bool,
}

impl HistoryArchiveSourceRetirement {
    pub fn new(
        publication: Uuid,
        retired_at: DateTime<Utc>,
        policy: HistoryPolicyReference,
        authorization_retained: bool,
    ) -> Result<Self, StorageError> {
        if publication.is_nil()
            || policy.revision().value() == 0
            || policy.key().family() != StorageIdentityHistoryKind::Collection
            || matches!(policy.key().scope(), HistoryPolicyScope::Class { .. })
        {
            return Err(StorageError::invalid_input(
                "Source retirement requires a publication and collection archive policy",
            ));
        }
        Ok(Self {
            publication,
            retired_at,
            policy,
            authorization_retained,
        })
    }

    pub const fn authorization_retained(&self) -> bool {
        self.authorization_retained
    }
}

/// Retained physical retrievals indexed by the immutable artifact they can restore.
/// Consumer cancellation and the provider's readable deadline do not settle an attempt.
pub struct HistoryArchiveRetrievalInventory(BTreeMap<ArtifactIdentity, Vec<Uuid>>);

impl HistoryArchiveRetrievalInventory {
    pub const MAX_ATTEMPTS: usize = 1024;

    pub fn from_attempts(
        attempts: impl IntoIterator<Item = (ArtifactIdentity, Uuid)>,
    ) -> Result<Self, StorageError> {
        let mut sources = BTreeMap::<_, Vec<_>>::new();
        let mut seen = BTreeSet::new();
        for (source, attempt) in attempts {
            if seen.len() == Self::MAX_ATTEMPTS {
                return Err(StorageError::input_too_large(
                    "Too many retained provider retrievals",
                ));
            }
            if attempt.is_nil() || !seen.insert(attempt) {
                return Err(StorageError::conflict(
                    "Invalid retained provider retrieval identity",
                ));
            }
            sources.entry(source).or_default().push(attempt);
        }
        Ok(Self(sources))
    }
}

/// One resource's current catalog membership, reused across an exact batch review.
pub struct HistoryArchiveCopyCatalog {
    resource: ResourceIdentity,
    generation: HistoryArchiveCatalogGeneration,
    versions: BTreeMap<VersionIdentity, ArtifactReference>,
    members: BTreeMap<ArtifactIdentity, CatalogSegmentMembers>,
}

struct CatalogSegmentMembers {
    // Conflicting persisted references block review of this physical segment.
    manifest: Option<[u8; 32]>,
    count: usize,
    versions: Sha256,
}

impl HistoryArchiveCopyCatalog {
    pub fn new(catalog: &HistoryArchiveCatalog) -> Self {
        let versions: BTreeMap<_, _> = catalog
            .versions()
            .iter()
            .map(|entry| (entry.identity().version(), entry.location().clone()))
            .collect();
        let mut members = BTreeMap::new();
        // Ordered UUIDs make membership independent of the order of catalog publication.
        for (version, reference) in &versions {
            let segment = members
                .entry(reference.identity().clone())
                .or_insert_with(|| CatalogSegmentMembers {
                    manifest: Some(*reference.manifest_digest()),
                    count: 0,
                    versions: Sha256::new(),
                });
            if segment.manifest.as_ref() != Some(reference.manifest_digest()) {
                segment.manifest = None;
            }
            segment.count += 1;
            segment.versions.update(version.as_bytes());
        }
        Self {
            resource: catalog.resource(),
            generation: catalog.generation(),
            versions,
            members,
        }
    }

    pub const fn resource(&self) -> ResourceIdentity {
        self.resource
    }
    pub const fn generation(&self) -> HistoryArchiveCatalogGeneration {
        self.generation
    }
}

/// Dependencies on a destination among this version's observed physical copies.
#[derive(Debug, Default, Serialize)]
pub struct HistoryArchiveDestinationUsage {
    authoritative: bool,
    recorded_locations: usize,
    catalogued_locations: usize,
    retained_segment_readers: usize,
    retained_provider_attempts: usize,
}

/// Current and historical immutable locations observed in one catalog and application snapshot.
/// A pin may outlive its query or original image. The observation grants no retirement authority.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HistoryArchiveCopyHistory {
    target: StorageRecordIdentity,
    fence: ApplicationFence,
    catalog_generation: HistoryArchiveCatalogGeneration,
    current: Option<ArtifactReference>,
    locations: Vec<ArtifactReference>,
    pending_publications: Vec<[u8; 32]>,
    source_captures: Vec<Uuid>,
    segment_readers: BTreeMap<Uuid, u32>,
    catalogued_locations: BTreeSet<u32>,
    other_catalogued_versions: usize,
    catalog_membership: Option<[u8; 32]>,
    result_copies: Vec<ArtifactId>,
    retrieval_attempts: Vec<Uuid>,
    retrieval_counts_by_destination: BTreeMap<DestinationId, usize>,
    settled_handoff: Option<HistoryArchiveHandoffAudit>,
    settled_artifacts: BTreeMap<ArtifactReference, [u8; 32]>,
    source_retirement: Option<HistoryArchiveSourceRetirement>,
}

impl HistoryArchiveCopyHistory {
    pub fn from_locations(
        target: StorageRecordIdentity,
        fence: ApplicationFence,
        catalog: &HistoryArchiveCatalog,
        locations: impl IntoIterator<Item = ArtifactReference>,
    ) -> Result<Self, StorageError> {
        Self::from_sources(target, fence, catalog, locations, [], [])
    }

    pub fn from_sources(
        target: StorageRecordIdentity,
        fence: ApplicationFence,
        catalog: &HistoryArchiveCatalog,
        live: impl IntoIterator<Item = ArtifactReference>,
        historical: impl IntoIterator<Item = ArtifactReference>,
        pending: impl IntoIterator<Item = [u8; 32]>,
    ) -> Result<Self, StorageError> {
        Self::from_copy_catalog(
            target,
            fence,
            &HistoryArchiveCopyCatalog::new(catalog),
            live,
            historical,
            pending,
        )
    }

    pub fn from_copy_catalog(
        target: StorageRecordIdentity,
        fence: ApplicationFence,
        catalog: &HistoryArchiveCopyCatalog,
        live: impl IntoIterator<Item = ArtifactReference>,
        historical: impl IntoIterator<Item = ArtifactReference>,
        pending: impl IntoIterator<Item = [u8; 32]>,
    ) -> Result<Self, StorageError> {
        if catalog.resource() != target.resource() {
            return Err(StorageError::invalid_input(
                "Archive copy history catalog resource mismatch",
            ));
        }
        let current = catalog.versions.get(&target.version());
        let mut distinct = BTreeMap::new();
        // Bound each source before deduplication, and the physical union after it.
        for (index, reference) in live
            .into_iter()
            .enumerate()
            .chain(historical.into_iter().enumerate())
            .chain(current.into_iter().cloned().enumerate())
        {
            if index >= HISTORY_ARCHIVE_MAX_CAPTURES {
                return Err(StorageError::input_too_large(
                    "Archive copy history exceeds its source limit",
                ));
            }
            let id = reference.identity();
            let key = (id.destination(), id.artifact(), id.attempt(), id.version());
            match distinct.entry(key) {
                Entry::Vacant(entry) => {
                    entry.insert(reference);
                    if distinct.len() > HISTORY_ARCHIVE_MAX_CAPTURES {
                        return Err(StorageError::input_too_large(
                            "Archive copy inventory exceeds capacity",
                        ));
                    }
                }
                Entry::Occupied(entry) if entry.get() != &reference => {
                    return Err(StorageError::conflict(
                        "Archive copy references disagree on the immutable manifest",
                    ));
                }
                Entry::Occupied(_) => {}
            }
        }
        let mut other_catalogued_versions = 0;
        let mut catalogued_locations = BTreeSet::new();
        let mut membership = Sha256::new();
        for (position, reference) in distinct.values().enumerate() {
            let Some(segment) = catalog.members.get(reference.identity()) else {
                continue;
            };
            if segment.manifest.as_ref() != Some(reference.manifest_digest()) {
                return Err(StorageError::conflict(
                    "Recorded archive copy disagrees with the current catalog manifest",
                ));
            }
            let others = segment.count - usize::from(current == Some(reference));
            catalogued_locations.insert(position as u32);
            if others > 0 {
                other_catalogued_versions += others;
                membership.update((position as u64).to_be_bytes());
                membership.update((others as u64).to_be_bytes());
                membership.update(segment.versions.clone().finalize());
            }
        }
        // Each registered owner can retain one unsettled publication. Read one extra
        // element so even a malformed adapter input stays bounded.
        let limit = HistoryPublicationRegistry::MAX_OWNERS;
        let mut pending_publications: Vec<_> = pending.into_iter().take(limit + 1).collect();
        if pending_publications.len() > limit {
            return Err(StorageError::input_too_large(
                "Too many pending archive publications",
            ));
        }
        pending_publications.sort_unstable();
        if pending_publications
            .windows(2)
            .any(|pair| pair[0] == pair[1])
        {
            return Err(StorageError::conflict(
                "Duplicate pending archive publication",
            ));
        }
        Ok(Self {
            target,
            fence,
            catalog_generation: catalog.generation(),
            current: current.cloned(),
            locations: distinct.into_values().collect(),
            pending_publications,
            source_captures: Vec::new(),
            segment_readers: BTreeMap::new(),
            catalogued_locations,
            other_catalogued_versions,
            catalog_membership: (other_catalogued_versions > 0)
                .then(|| membership.finalize().into()),
            result_copies: Vec::new(),
            retrieval_attempts: Vec::new(),
            retrieval_counts_by_destination: BTreeMap::new(),
            settled_handoff: None,
            settled_artifacts: BTreeMap::new(),
            source_retirement: None,
        })
    }

    /// A durable query input retains historical data or its authorization projection
    /// until the capture is physically reclaimed, even without an archive descriptor.
    pub fn with_source_captures(
        mut self,
        captures: impl IntoIterator<Item = Uuid>,
    ) -> Result<Self, StorageError> {
        let mut ids: Vec<_> = captures
            .into_iter()
            .take(HISTORY_ARCHIVE_MAX_CAPTURES + 1)
            .collect();
        if ids.len() > HISTORY_ARCHIVE_MAX_CAPTURES {
            return Err(StorageError::input_too_large(
                "Too many retained archive source captures",
            ));
        }
        ids.sort_unstable();
        if ids.first().is_some_and(Uuid::is_nil) || ids.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(StorageError::conflict(
                "Invalid retained archive capture identity",
            ));
        }
        self.source_captures = ids;
        Ok(self)
    }

    pub fn retained_source_captures(&self) -> usize {
        self.source_captures.len()
    }

    pub(crate) fn source_capture_ids(&self) -> &[Uuid] {
        &self.source_captures
    }

    /// Account for retained query pins by physical segment, including queries for a
    /// different logical version. Locations already have a canonical, bounded order.
    pub fn with_segment_readers(
        mut self,
        captures: impl IntoIterator<Item = (Uuid, ArtifactIdentity)>,
    ) -> Result<Self, StorageError> {
        let locations: BTreeMap<_, _> = self
            .locations
            .iter()
            .enumerate()
            .map(|(position, reference)| (reference.identity(), position as u32))
            .collect();
        let mut readers = BTreeMap::new();
        for (index, (capture, source)) in captures.into_iter().enumerate() {
            if index >= HISTORY_ARCHIVE_MAX_CAPTURES {
                return Err(StorageError::input_too_large(
                    "Too many archive segment readers",
                ));
            }
            if let Some(&position) = locations.get(&source)
                && (capture.is_nil() || readers.insert(capture, position).is_some())
            {
                return Err(StorageError::conflict(
                    "Invalid archive segment reader identity",
                ));
            }
        }
        self.segment_readers = readers;
        Ok(self)
    }

    pub fn retained_segment_readers(&self) -> usize {
        self.segment_readers.len()
    }

    /// A restore can reintroduce a descriptor or a capture for a different
    /// member of this exact segment. Require a fresh observation of the source.
    pub(crate) fn require_unused_segment(
        &self,
        source: &ArtifactReference,
    ) -> Result<(), StorageError> {
        let position = self
            .locations
            .iter()
            .position(|item| item == source)
            .ok_or_else(|| {
                StorageError::conflict(
                    "The protected segment is missing from the current copy inventory",
                )
            })? as u32;
        if self.catalogued_locations.contains(&position)
            || self
                .segment_readers
                .values()
                .any(|&reader| reader == position)
            || !self.source_captures.is_empty()
        {
            return Err(StorageError::conflict(
                "A current descriptor or retained capture still uses the protected archive segment",
            ));
        }
        Ok(())
    }

    /// Other current versions in this resource using any of the target's observed segments.
    pub const fn other_catalogued_versions(&self) -> usize {
        self.other_catalogued_versions
    }

    /// Reviewed hot-copy removal covers a single closed primary. Recheck this
    /// under the deletion transaction after restore, before recording removal.
    pub fn require_reviewed_hot_copy_cleanup(&self) -> Result<(), StorageError> {
        if !self.locations.is_empty()
            || !self.source_captures.is_empty()
            || !self.pending_publications.is_empty()
            || !self.result_copies.is_empty()
            || !self.retrieval_attempts.is_empty()
            || self
                .source_retirement
                .as_ref()
                .is_some_and(|r| r.authorization_retained())
        {
            return Err(StorageError::conflict(
                "Recorded archive copies or unsettled publications block reviewed hot-copy cleanup",
            ));
        }
        Ok(())
    }

    /// Task results are derived documents with independent physical lifetimes.
    /// Keep their identities separate from readable archive segments.
    pub fn with_result_copies(
        mut self,
        copies: impl IntoIterator<Item = ArtifactId>,
    ) -> Result<Self, StorageError> {
        self.result_copies
            .extend(copies.into_iter().take(HISTORY_ARCHIVE_MAX_CAPTURES + 1));
        if self.result_copies.len() + self.locations.len() > HISTORY_ARCHIVE_MAX_CAPTURES {
            return Err(StorageError::input_too_large(
                "Archive copy inventory exceeds capacity",
            ));
        }
        self.result_copies.sort_unstable();
        if self.result_copies.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(StorageError::conflict("Duplicate archive result copy"));
        }
        Ok(self)
    }

    /// Attach the settled publication with the greatest catalog generation for this version.
    pub fn with_settled_handoff(
        mut self,
        record: Option<&HistoryArchiveHandoffRecord>,
    ) -> Result<Self, StorageError> {
        self.settled_handoff = record
            .map(|record| record.audit(self.target, self.current_location()))
            .transpose()?;
        if let Some(record) = record {
            let (source, digest) = record.retained_artifact()?;
            // An older handoff may refer to a copy outside this inventory.
            if self.locations.contains(&source) {
                self = self.with_settled_artifact(source, digest)?;
            }
        }
        Ok(self)
    }

    /// Attach the creation-intent digest retained by a verified publication for
    /// this exact version and physical reference. It is separate from the manifest digest.
    pub fn with_settled_artifact(
        mut self,
        source: ArtifactReference,
        owner: [u8; 32],
    ) -> Result<Self, StorageError> {
        if owner == [0; 32] || !self.locations.contains(&source) {
            return Err(StorageError::conflict(
                "Settled archive ownership does not match a recorded copy",
            ));
        }
        if self
            .settled_artifacts
            .insert(source, owner)
            .is_some_and(|prior| prior != owner)
        {
            return Err(StorageError::conflict(
                "Verified publications disagree on the archive creation intent",
            ));
        }
        Ok(self)
    }

    /// Only the immutable destination authenticated by this publication may use its owner digest.
    pub fn retirement_intent_digest(&self, location: &ArtifactReference) -> Option<[u8; 32]> {
        self.settled_artifacts.get(location).copied()
    }

    pub fn with_source_retirement(mut self, retirement: HistoryArchiveSourceRetirement) -> Self {
        self.source_retirement = Some(retirement);
        self
    }

    pub const fn source_retirement(&self) -> Option<&HistoryArchiveSourceRetirement> {
        self.source_retirement.as_ref()
    }

    pub fn settled_handoff(&self) -> Option<&HistoryArchiveHandoffAudit> {
        self.settled_handoff.as_ref()
    }

    pub fn result_copies(&self) -> &[ArtifactId] {
        &self.result_copies
    }

    /// A restored block can contain frames for several versions. Match its original
    /// segment even when another version or a departed consumer requested the block.
    pub fn with_retrieval_inventory(
        mut self,
        inventory: &HistoryArchiveRetrievalInventory,
    ) -> Self {
        self.retrieval_attempts.clear();
        self.retrieval_counts_by_destination.clear();
        for location in &self.locations {
            if let Some(attempts) = inventory.0.get(location.identity()) {
                self.retrieval_attempts.extend_from_slice(attempts);
                *self
                    .retrieval_counts_by_destination
                    .entry(location.identity().destination())
                    .or_default() += attempts.len();
            }
        }
        self.retrieval_attempts.sort_unstable();
        self
    }

    pub fn retrieval_attempts(&self) -> &[Uuid] {
        &self.retrieval_attempts
    }

    /// Group references, current catalog use, pinned readers and retrievals by
    /// destination. Pending writes with no verified location remain version-wide.
    pub fn destination_usage(&self) -> BTreeMap<DestinationId, HistoryArchiveDestinationUsage> {
        let mut destinations = BTreeMap::<_, HistoryArchiveDestinationUsage>::new();
        for (position, location) in self.locations.iter().enumerate() {
            let destination = location.identity().destination();
            let usage = destinations.entry(destination).or_default();
            usage.recorded_locations += 1;
            usage.authoritative |= self.current.as_ref() == Some(location);
            usage.catalogued_locations +=
                usize::from(self.catalogued_locations.contains(&(position as u32)));
        }
        for &position in self.segment_readers.values() {
            let destination = self.locations[position as usize].identity().destination();
            destinations
                .entry(destination)
                .or_default()
                .retained_segment_readers += 1;
        }
        for (&destination, &count) in &self.retrieval_counts_by_destination {
            destinations
                .entry(destination)
                .or_default()
                .retained_provider_attempts = count;
        }
        destinations
    }

    /// Commit a one-version operator review using the same encoding as the batch scan.
    pub fn rewrite_fingerprint(&self) -> ArchiveRewriteFingerprint {
        ArchiveRewriteFingerprint::from_observations(std::slice::from_ref(self))
    }

    pub fn inventory_fingerprint(&self) -> ArchiveInventoryFingerprint {
        let target = self.target();
        let mut digest = Sha256::new();
        let pending = self.pending_publications();
        // Preserve earlier fingerprints when there is no claim. With claims,
        // frame both sets explicitly before hashing their fixed-width members.
        if pending.is_empty() {
            digest.update(b"hubuum/archive-copy-inventory/v1\0");
        } else {
            digest.update(b"hubuum/archive-copy-inventory/v2\0");
            digest.update((self.locations().len() as u64).to_be_bytes());
            digest.update((pending.len() as u64).to_be_bytes());
        }
        digest.update(target.resource().as_bytes());
        digest.update(target.version().as_bytes());
        digest.update(self.fence().incarnation().as_bytes());
        digest.update(self.fence().revision().to_be_bytes());
        digest.update(self.catalog_generation().value().to_be_bytes());
        for location in self.locations() {
            let id = location.identity();
            digest.update([u8::from(Some(location) == self.current_location())]);
            digest.update(id.artifact().as_bytes());
            digest.update(id.attempt().as_bytes());
            digest.update(id.destination().as_bytes());
            digest.update(id.version().as_bytes());
            digest.update(location.manifest_digest());
        }
        for commitment in pending {
            digest.update(commitment);
        }
        let mut fingerprint = digest.finalize();
        if !self.result_copies.is_empty() {
            let mut bound = Sha256::new();
            bound.update(b"hubuum/archive-copy-inventory/v3\0");
            bound.update(fingerprint);
            bound.update((self.result_copies.len() as u64).to_be_bytes());
            for copy in &self.result_copies {
                bound.update(copy.as_bytes());
            }
            fingerprint = bound.finalize();
        }
        if let Some(retirement) = &self.source_retirement {
            let mut bound = Sha256::new();
            bound.update(b"hubuum/archive-copy-inventory/v4\0");
            bound.update(fingerprint);
            bound.update(retirement.publication.as_bytes());
            bound.update(retirement.retired_at.timestamp().to_be_bytes());
            bound.update(retirement.retired_at.timestamp_subsec_nanos().to_be_bytes());
            bound.update(retirement.policy.revision().value().to_be_bytes());
            if let HistoryPolicyScope::Collection { identity } = retirement.policy.key().scope() {
                bound.update(identity.as_bytes());
            }
            bound.update([u8::from(retirement.authorization_retained)]);
            fingerprint = bound.finalize();
        }
        if !self.retrieval_attempts.is_empty() {
            let mut bound = Sha256::new();
            bound.update(b"hubuum/archive-copy-inventory/v5\0");
            bound.update(fingerprint);
            bound.update((self.retrieval_attempts.len() as u64).to_be_bytes());
            for attempt in &self.retrieval_attempts {
                bound.update(attempt.as_bytes());
            }
            fingerprint = bound.finalize();
        }
        if !self.source_captures.is_empty() {
            let mut bound = Sha256::new();
            bound.update(b"hubuum/archive-copy-inventory/v6\0");
            bound.update(fingerprint);
            bound.update((self.source_captures.len() as u64).to_be_bytes());
            for capture in &self.source_captures {
                bound.update(capture.as_bytes());
            }
            fingerprint = bound.finalize();
        }
        if !self.segment_readers.is_empty() {
            let mut bound = Sha256::new();
            bound.update(b"hubuum/archive-copy-inventory/v7\0");
            bound.update(fingerprint);
            bound.update((self.segment_readers.len() as u64).to_be_bytes());
            for (capture, position) in &self.segment_readers {
                bound.update(capture.as_bytes());
                bound.update(position.to_be_bytes());
            }
            fingerprint = bound.finalize();
        }
        if let Some(members) = self.catalog_membership {
            let mut bound = Sha256::new();
            bound.update(b"hubuum/archive-copy-inventory/v8\0");
            bound.update(fingerprint);
            bound.update(members);
            fingerprint = bound.finalize();
        }
        ArchiveInventoryFingerprint(URL_SAFE_NO_PAD.encode(fingerprint))
    }

    pub const fn target(&self) -> StorageRecordIdentity {
        self.target
    }
    pub const fn fence(&self) -> ApplicationFence {
        self.fence
    }
    pub const fn catalog_generation(&self) -> HistoryArchiveCatalogGeneration {
        self.catalog_generation
    }
    pub fn current_location(&self) -> Option<&ArtifactReference> {
        self.current.as_ref()
    }
    /// Commitments of unsettled writes for this target, including pre-publication
    /// attempts with no verified archive location.
    pub fn pending_publications(&self) -> &[[u8; 32]] {
        &self.pending_publications
    }
    /// Every distinct published or recorded location for the target in this snapshot.
    pub fn locations(&self) -> &[ArtifactReference] {
        &self.locations
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::artifacts::{ArtifactIdentity, DestinationId};
    use hubuum_domain::{ResourceIdentity, VersionIdentity};
    use uuid::Uuid;

    fn observe(
        locations: impl IntoIterator<Item = ArtifactReference>,
    ) -> Result<HistoryArchiveCopyHistory, StorageError> {
        let target =
            StorageRecordIdentity::new(ResourceIdentity::generate(), VersionIdentity::generate());
        HistoryArchiveCopyHistory::from_locations(
            target,
            ApplicationFence::new(Uuid::new_v4(), 0).unwrap(),
            &HistoryArchiveCatalog::empty(target.resource()),
            locations,
        )
    }

    #[test]
    fn rewrite_review_binds_only_the_handoff_for_the_exact_physical_copy() {
        let location = ArtifactReference::from_catalog(
            ArtifactIdentity::new(DestinationId::generate()),
            [1; 32],
        );
        let unrelated = ArtifactReference::from_catalog(location.identity().clone(), [2; 32]);
        let observed = observe([location.clone()]).unwrap();
        let original = observed.rewrite_fingerprint();
        assert!(
            observed
                .clone()
                .with_settled_artifact(unrelated, [9; 32])
                .is_err()
        );
        let observed = observed
            .with_settled_artifact(location.clone(), [9; 32])
            .unwrap();
        let reviewed = observed.rewrite_fingerprint();
        assert_ne!(reviewed, original);
        assert_eq!(observed.retirement_intent_digest(&location), Some([9; 32]));
        assert!(observed.with_settled_artifact(location, [8; 32]).is_err());
    }

    #[test]
    fn rewrite_review_preserves_both_creation_intents_across_migration() {
        let source = ArtifactReference::from_catalog(
            ArtifactIdentity::new(DestinationId::generate()),
            [3; 32],
        );
        let replacement = ArtifactReference::from_catalog(
            ArtifactIdentity::new(DestinationId::generate()),
            [5; 32],
        );
        let copies = observe([source.clone(), replacement.clone()]).unwrap();
        let original = copies
            .clone()
            .with_settled_artifact(source.clone(), [1; 32])
            .unwrap();
        let moved = original
            .clone()
            .with_settled_artifact(replacement.clone(), [2; 32])
            .unwrap();
        let reversed = copies
            .with_settled_artifact(replacement.clone(), [2; 32])
            .unwrap()
            .with_settled_artifact(source.clone(), [1; 32])
            .unwrap();
        assert_eq!(moved.retirement_intent_digest(&source), Some([1; 32]));
        assert_eq!(moved.retirement_intent_digest(&replacement), Some([2; 32]));
        assert_ne!(original.rewrite_fingerprint(), moved.rewrite_fingerprint());
        assert_eq!(moved.rewrite_fingerprint(), reversed.rewrite_fingerprint());
    }

    #[test]
    fn destination_review_counts_only_obligations_for_observed_segments() {
        let source = DestinationId::generate();
        let replacement = DestinationId::generate();
        let old = ArtifactIdentity::new(source);
        let current = ArtifactIdentity::new(replacement);
        let unrelated = ArtifactIdentity::new(source);
        let observation = observe(
            [old.clone(), current.clone()]
                .map(|identity| ArtifactReference::from_catalog(identity, [1; 32])),
        )
        .unwrap()
        .with_segment_readers([(Uuid::new_v4(), old.clone())])
        .unwrap();
        let attempts = HistoryArchiveRetrievalInventory::from_attempts(
            [current.clone(), unrelated, current].map(|identity| (identity, Uuid::new_v4())),
        )
        .unwrap();
        let observation = observation.with_retrieval_inventory(&attempts);
        let usage = observation.destination_usage();
        assert_eq!(usage[&source].retained_segment_readers, 1);
        assert_eq!(usage[&source].retained_provider_attempts, 0);
        assert_eq!(usage[&replacement].retained_segment_readers, 0);
        assert_eq!(usage[&replacement].retained_provider_attempts, 2);
        let settled = observation.with_retrieval_inventory(
            &HistoryArchiveRetrievalInventory::from_attempts([]).unwrap(),
        );
        assert_eq!(
            settled.destination_usage()[&replacement].retained_provider_attempts,
            0
        );
    }

    #[test]
    fn moving_a_reader_to_another_observed_segment_invalidates_the_review() {
        let destination = DestinationId::generate();
        let first = ArtifactIdentity::new(destination);
        let second = ArtifactIdentity::new(destination);
        let observation = observe(
            [first.clone(), second.clone()]
                .map(|source| ArtifactReference::from_catalog(source, [1; 32])),
        )
        .unwrap();
        let reader = Uuid::new_v4();
        let fingerprint = |source| {
            observation
                .clone()
                .with_segment_readers([(reader, source)])
                .unwrap()
                .inventory_fingerprint()
        };
        assert_ne!(fingerprint(first), fingerprint(second));
    }

    #[test]
    fn reviewed_source_captures_bind_membership_and_ignore_order() {
        let empty = observe([]).unwrap();
        let ids = [Uuid::new_v4(), Uuid::new_v4()];
        let fingerprint = |captures| {
            empty
                .clone()
                .with_source_captures(captures)
                .unwrap()
                .inventory_fingerprint()
        };
        assert_eq!(fingerprint(ids), fingerprint([ids[1], ids[0]]));
        assert_ne!(fingerprint(ids), fingerprint([ids[0], Uuid::new_v4()]));
        assert_eq!(
            empty.inventory_fingerprint(),
            empty
                .clone()
                .with_source_captures([])
                .unwrap()
                .inventory_fingerprint()
        );
    }

    #[rstest::rstest]
    #[case::duplicate(vec![[9; 32]; 2], crate::StorageErrorKind::Conflict)]
    #[case::too_many(vec![[9; 32]; HistoryPublicationRegistry::MAX_OWNERS + 1], crate::StorageErrorKind::InputTooLarge)]
    fn malformed_pending_claims_cannot_grant_an_inventory(
        #[case] pending: Vec<[u8; 32]>,
        #[case] kind: crate::StorageErrorKind,
    ) {
        let target =
            StorageRecordIdentity::new(ResourceIdentity::generate(), VersionIdentity::generate());
        let result = HistoryArchiveCopyHistory::from_sources(
            target,
            ApplicationFence::new(Uuid::new_v4(), 0).unwrap(),
            &HistoryArchiveCatalog::empty(target.resource()),
            [],
            [],
            pending,
        );
        assert_eq!(result.unwrap_err().kind(), kind);
    }

    #[test]
    fn conflicting_pins_for_one_immutable_identity_fail_closed() {
        let id = ArtifactIdentity::new(DestinationId::generate());
        let error = observe([
            ArtifactReference::from_catalog(id.clone(), [1; 32]),
            ArtifactReference::from_catalog(id, [2; 32]),
        ])
        .unwrap_err();
        assert_eq!(error.kind(), crate::StorageErrorKind::Conflict);
    }

    #[rstest::rstest]
    #[case::duplicate(2, crate::StorageErrorKind::Conflict)]
    #[case::over_budget(HISTORY_ARCHIVE_MAX_CAPTURES + 1, crate::StorageErrorKind::InputTooLarge)]
    fn result_copy_inventory_rejects_invalid_reservations(
        #[case] count: usize,
        #[case] kind: crate::StorageErrorKind,
    ) {
        let copy = ArtifactId::generate();
        let error = observe([])
            .unwrap()
            .with_result_copies(std::iter::repeat_n(copy, count))
            .unwrap_err();
        assert_eq!(error.kind(), kind);
    }

    #[test]
    fn result_copy_fingerprint_identifies_the_physical_set_independently_of_order() {
        let observed = observe([]).unwrap();
        let first = ArtifactId::generate();
        let second = ArtifactId::generate();
        let fingerprint = |copies| {
            observed
                .clone()
                .with_result_copies(copies)
                .unwrap()
                .inventory_fingerprint()
        };
        assert_eq!(fingerprint([first, second]), fingerprint([second, first]));
        assert_ne!(
            fingerprint([first, second]),
            fingerprint([first, ArtifactId::generate()])
        );
    }

    #[rstest::rstest]
    #[case::same_physical_identity(true)]
    #[case::additional_physical_identity(false)]
    fn union_at_the_distinct_location_bound(#[case] shared: bool) {
        let destination = DestinationId::generate();
        let live: Vec<_> = (0..HISTORY_ARCHIVE_MAX_CAPTURES)
            .map(|_| ArtifactReference::from_catalog(ArtifactIdentity::new(destination), [1; 32]))
            .collect();
        let historical = if shared {
            live[0].clone()
        } else {
            ArtifactReference::from_catalog(ArtifactIdentity::new(destination), [1; 32])
        };
        let target =
            StorageRecordIdentity::new(ResourceIdentity::generate(), VersionIdentity::generate());
        let observation = HistoryArchiveCopyHistory::from_sources(
            target,
            ApplicationFence::new(Uuid::new_v4(), 0).unwrap(),
            &HistoryArchiveCatalog::empty(target.resource()),
            live,
            [historical],
            [],
        );
        if shared {
            assert_eq!(
                observation.unwrap().locations().len(),
                HISTORY_ARCHIVE_MAX_CAPTURES
            );
        } else {
            assert_eq!(
                observation.unwrap_err().kind(),
                crate::StorageErrorKind::InputTooLarge
            );
        }
    }

    #[rstest::rstest]
    #[case::already_recorded(true, false, None)]
    #[case::additional(false, false, Some(crate::StorageErrorKind::InputTooLarge))]
    #[case::conflicting_digest(true, true, Some(crate::StorageErrorKind::Conflict))]
    fn current_catalog_location_shares_the_bounded_physical_inventory(
        #[case] already_recorded: bool,
        #[case] conflicting_digest: bool,
        #[case] expected_error: Option<crate::StorageErrorKind>,
    ) {
        use super::super::{HistoryArchiveDescriptor, HistoryArchiveRow, tests::row};
        let original = row();
        let row = HistoryArchiveRow::new(
            original.identity(),
            original.valid_from(),
            Some(original.valid_from() + chrono::Duration::seconds(1)),
            original.payload().clone(),
        )
        .unwrap();
        let destination = DestinationId::generate();
        let historical: Vec<_> = (0..HISTORY_ARCHIVE_MAX_CAPTURES)
            .map(|_| ArtifactReference::from_catalog(ArtifactIdentity::new(destination), [1; 32]))
            .collect();
        let id = if already_recorded {
            historical[0].identity().clone()
        } else {
            ArtifactIdentity::new(destination)
        };
        let current =
            ArtifactReference::from_catalog(id, if conflicting_digest { [2; 32] } else { [1; 32] });
        let empty = HistoryArchiveCatalog::empty(row.identity().resource());
        let descriptor = HistoryArchiveDescriptor::new(&row, vec![], 1, current.clone()).unwrap();
        let catalog = empty.publish(empty.generation(), vec![descriptor]).unwrap();
        let result = HistoryArchiveCopyHistory::from_locations(
            row.identity(),
            ApplicationFence::new(Uuid::new_v4(), 0).unwrap(),
            &catalog,
            historical,
        );
        match expected_error {
            Some(expected) => assert_eq!(result.unwrap_err().kind(), expected),
            None => {
                let observed = result.unwrap();
                assert_eq!(observed.current_location(), Some(&current));
                assert_eq!(observed.locations().len(), HISTORY_ARCHIVE_MAX_CAPTURES);
            }
        }
    }

    #[test]
    fn duplicate_references_still_count_toward_the_capture_bound() {
        let reference = ArtifactReference::from_catalog(
            ArtifactIdentity::new(DestinationId::generate()),
            [1; 32],
        );
        let error = observe(std::iter::repeat_n(
            reference,
            HISTORY_ARCHIVE_MAX_CAPTURES + 1,
        ))
        .unwrap_err();
        assert_eq!(error.kind(), crate::StorageErrorKind::InputTooLarge);
    }
}
