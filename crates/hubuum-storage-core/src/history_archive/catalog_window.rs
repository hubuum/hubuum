use chrono::{DateTime, Utc};
use hubuum_domain::ResourceIdentity;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::ops::Range;
use std::str::FromStr;

use super::{
    ArchiveInventoryFingerprint, HistoryArchiveCatalog, HistoryArchiveCatalogGeneration,
    HistoryArchiveDescriptor,
};
use crate::{
    ApplicationFence, HistoryExpiryManifest, StorageError, StorageRecordIdentity,
    StorageValidationError,
};

/// A discovery selector limited to closed versions in one current archive catalog.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, try_from = "WindowInput")]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct HistoryArchiveCatalogWindow {
    #[cfg_attr(feature = "openapi", schema(value_type = String, format = "uuid"))]
    resource: ResourceIdentity,
    from: DateTime<Utc>,
    until: DateTime<Utc>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WindowInput {
    resource: ResourceIdentity,
    from: DateTime<Utc>,
    until: DateTime<Utc>,
}

impl TryFrom<WindowInput> for HistoryArchiveCatalogWindow {
    type Error = StorageError;

    fn try_from(input: WindowInput) -> Result<Self, Self::Error> {
        Self::new(input.resource, input.from, input.until)
    }
}

/// Binds the exact window, application image, deletion fence, generation and members.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(transparent)]
pub struct ArchiveCatalogWindowFingerprint(ArchiveInventoryFingerprint);

impl FromStr for ArchiveCatalogWindowFingerprint {
    type Err = StorageValidationError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        value.parse().map(Self)
    }
}

/// Exact logical members at one catalog generation. Physical erasure requires a
/// reviewed copy inventory for these members.
#[derive(Debug, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct HistoryArchiveCatalogWindowReview {
    #[serde(skip)]
    #[cfg_attr(feature = "openapi", schema(ignore))]
    fence: ApplicationFence,
    window: HistoryArchiveCatalogWindow,
    #[cfg_attr(feature = "openapi", schema(value_type = i64, minimum = 0))]
    catalog_generation: HistoryArchiveCatalogGeneration,
    #[cfg_attr(feature = "openapi", schema(value_type = String, min_length = 43, max_length = 43, pattern = "^[A-Za-z0-9_-]{43}$"))]
    selection_fingerprint: ArchiveCatalogWindowFingerprint,
    #[cfg_attr(feature = "openapi", schema(max_items = 1000))]
    targets: Vec<StorageRecordIdentity>,
    catalog_intervals: ArchiveCatalogIntervals,
}

/// Coverage of the selected catalog intervals. Hot-history coverage is independent.
#[derive(Debug, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub(super) enum ArchiveCatalogIntervals {
    NonOverlapping {
        #[cfg_attr(feature = "openapi", schema(max_items = 1001))]
        gaps: Vec<ArchiveCatalogGap>,
    },
    Overlapping,
}

#[derive(Debug, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub(super) struct ArchiveCatalogGap {
    from: DateTime<Utc>,
    until: DateTime<Utc>,
}

/// Immutable catalog assignments observed for the archived portion of a collection timeline.
/// A gap between descriptors requires independent hot-history or removal evidence.
pub struct HistoryArchiveWindowPlan<'a> {
    window: HistoryArchiveCatalogWindow,
    generation: HistoryArchiveCatalogGeneration,
    members: Vec<&'a HistoryArchiveDescriptor>,
}

impl<'a> HistoryArchiveWindowPlan<'a> {
    pub(super) fn at_destination(mut self, destination: super::DestinationId) -> Self {
        self.members
            .retain(|member| member.location().identity().destination() == destination);
        self
    }

    pub(super) fn ordered(
        window: HistoryArchiveCatalogWindow,
        generation: HistoryArchiveCatalogGeneration,
        mut members: Vec<&'a HistoryArchiveDescriptor>,
    ) -> Option<Self> {
        members.sort_unstable_by_key(|member| member.valid_from());
        if members
            .windows(2)
            .any(|pair| pair[0].valid_to() > pair[1].valid_from())
        {
            return None;
        }
        Some(Self {
            window,
            generation,
            members,
        })
    }

    pub const fn window(&self) -> HistoryArchiveCatalogWindow {
        self.window
    }

    pub const fn generation(&self) -> HistoryArchiveCatalogGeneration {
        self.generation
    }

    pub fn members(&self) -> &[&'a HistoryArchiveDescriptor] {
        &self.members
    }

    /// Portions of the requested half-open interval requiring another source.
    /// A predicate that excludes a verified version does not create a catalog gap.
    pub fn gaps(&self) -> Vec<Range<DateTime<Utc>>> {
        let mut gaps = Vec::new();
        let mut next = self.window.from;
        for member in &self.members {
            if next < member.valid_from() {
                gaps.push(next..member.valid_from());
            }
            next = member.valid_to();
        }
        if next < self.window.until {
            gaps.push(next..self.window.until);
        }
        gaps
    }
}

impl HistoryArchiveCatalogWindow {
    pub fn new(
        resource: ResourceIdentity,
        from: DateTime<Utc>,
        until: DateTime<Utc>,
    ) -> Result<Self, StorageError> {
        if from >= until {
            return Err(StorageError::invalid_input(
                "Archive catalog window must end after it starts",
            ));
        }
        Ok(Self {
            resource,
            from,
            until,
        })
    }

    pub const fn resource(self) -> ResourceIdentity {
        self.resource
    }

    /// Half-open time interval shared by catalog selection and retained segment readers.
    pub fn interval(self) -> std::ops::Range<DateTime<Utc>> {
        self.from..self.until
    }

    /// Capture the original locations in chronological order. Ambiguous intervals
    /// cannot define a collection timeline, even when a predicate would hide one.
    pub fn plan(
        self,
        catalog: &HistoryArchiveCatalog,
    ) -> Result<HistoryArchiveWindowPlan<'_>, StorageError> {
        HistoryArchiveWindowPlan::ordered(self, catalog.generation(), self.selected(catalog)?)
            .ok_or_else(|| {
                StorageError::conflict("Archive timeline has overlapping catalog intervals")
            })
    }

    pub(super) fn catalog_intervals(
        self,
        generation: HistoryArchiveCatalogGeneration,
        selected: Vec<&HistoryArchiveDescriptor>,
    ) -> ArchiveCatalogIntervals {
        match HistoryArchiveWindowPlan::ordered(self, generation, selected) {
            Some(plan) => ArchiveCatalogIntervals::NonOverlapping {
                gaps: plan
                    .gaps()
                    .into_iter()
                    .map(|gap| ArchiveCatalogGap {
                        from: gap.start,
                        until: gap.end,
                    })
                    .collect(),
            },
            None => ArchiveCatalogIntervals::Overlapping,
        }
    }

    pub fn review(
        self,
        catalog: &HistoryArchiveCatalog,
        fence: ApplicationFence,
    ) -> Result<HistoryArchiveCatalogWindowReview, StorageError> {
        let selected = self.selected(catalog)?;
        let targets: Vec<_> = selected
            .iter()
            .copied()
            .map(HistoryArchiveDescriptor::identity)
            .collect();
        let selection_fingerprint = self.fingerprint(catalog.generation(), fence, &targets);
        Ok(HistoryArchiveCatalogWindowReview {
            fence,
            window: self,
            catalog_generation: catalog.generation(),
            selection_fingerprint,
            targets,
            catalog_intervals: self.catalog_intervals(catalog.generation(), selected),
        })
    }

    pub(super) fn selected(
        self,
        catalog: &HistoryArchiveCatalog,
    ) -> Result<Vec<&HistoryArchiveDescriptor>, StorageError> {
        if catalog.resource() != self.resource {
            return Err(StorageError::conflict(
                "Archive catalog belongs to a different resource",
            ));
        }
        let mut selected = Vec::new();
        for descriptor in catalog.versions() {
            if descriptor.valid_from() < self.until && self.from < descriptor.valid_to() {
                if selected.len() == HistoryExpiryManifest::MAX_MEMBERS {
                    return Err(StorageError::input_too_large(
                        "Archive catalog window exceeds 1000 versions; narrow the interval",
                    ));
                }
                selected.push(descriptor);
            }
        }
        selected.sort_unstable_by_key(|descriptor| descriptor.identity().version());
        Ok(selected)
    }

    pub(super) fn hash_scope(
        self,
        digest: &mut Sha256,
        generation: HistoryArchiveCatalogGeneration,
        fence: ApplicationFence,
    ) {
        digest.update(fence.incarnation().as_bytes());
        digest.update(fence.revision().to_be_bytes());
        digest.update(self.resource.as_bytes());
        for boundary in [self.from, self.until] {
            digest.update(boundary.timestamp().to_be_bytes());
            digest.update(boundary.timestamp_subsec_nanos().to_be_bytes());
        }
        digest.update(generation.value().to_be_bytes());
    }

    fn fingerprint(
        self,
        generation: HistoryArchiveCatalogGeneration,
        fence: ApplicationFence,
        targets: &[StorageRecordIdentity],
    ) -> ArchiveCatalogWindowFingerprint {
        let mut digest = Sha256::new();
        digest.update(b"hubuum/archive-catalog-window/v1\0");
        self.hash_scope(&mut digest, generation, fence);
        for target in targets {
            digest.update(target.version().as_bytes());
        }
        ArchiveCatalogWindowFingerprint(ArchiveInventoryFingerprint::from_digest(
            digest.finalize().into(),
        ))
    }
}

/// Original selector and its reviewed snapshot. Exact members are retained once in the decision.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ArchiveCatalogWindowConfirmation {
    window: HistoryArchiveCatalogWindow,
    generation: HistoryArchiveCatalogGeneration,
    fence: ApplicationFence,
    fingerprint: ArchiveCatalogWindowFingerprint,
}

impl ArchiveCatalogWindowConfirmation {
    pub const fn window(&self) -> HistoryArchiveCatalogWindow {
        self.window
    }

    pub const fn catalog_generation(&self) -> HistoryArchiveCatalogGeneration {
        self.generation
    }

    pub fn fingerprint(&self) -> &str {
        self.fingerprint.0.as_str()
    }

    /// Re-enumerate the current catalog under the adapter's admission lock.
    pub fn check_catalog(
        &self,
        catalog: &HistoryArchiveCatalog,
        fence: ApplicationFence,
    ) -> Result<(), StorageError> {
        self.window
            .review(catalog, fence)?
            .require_match(&self.fingerprint)
    }

    pub fn require_request(
        &self,
        window: HistoryArchiveCatalogWindow,
        fingerprint: &ArchiveCatalogWindowFingerprint,
    ) -> Result<(), StorageError> {
        if self.window != window || &self.fingerprint != fingerprint {
            return Err(StorageError::conflict(
                "Archive intent was admitted with a different catalog window",
            ));
        }
        Ok(())
    }

    pub(crate) fn check_members(
        &self,
        targets: &[StorageRecordIdentity],
    ) -> Result<(), StorageValidationError> {
        if targets
            .iter()
            .any(|target| target.resource() != self.window.resource())
            || self
                .window
                .fingerprint(self.generation, self.fence, targets)
                != self.fingerprint
        {
            return Err(StorageValidationError::invalid(
                "Archive window confirmation differs from its exact members",
            ));
        }
        Ok(())
    }

    pub(crate) fn check_snapshot(
        &self,
        fence: ApplicationFence,
        mut generations: impl Iterator<Item = HistoryArchiveCatalogGeneration>,
    ) -> Result<(), StorageError> {
        if self.fence != fence || !generations.all(|generation| generation == self.generation) {
            return Err(StorageError::conflict(
                "Archive catalog or deletion authority changed after window review",
            ));
        }
        Ok(())
    }
}

impl HistoryArchiveCatalogWindowReview {
    pub(crate) fn confirmation(&self) -> ArchiveCatalogWindowConfirmation {
        ArchiveCatalogWindowConfirmation {
            window: self.window,
            generation: self.catalog_generation,
            fence: self.fence,
            fingerprint: self.selection_fingerprint.clone(),
        }
    }

    pub fn require_match(
        &self,
        expected: &ArchiveCatalogWindowFingerprint,
    ) -> Result<(), StorageError> {
        if &self.selection_fingerprint != expected {
            return Err(StorageError::conflict(
                "The archive catalog window changed; preview the original scope again",
            ));
        }
        Ok(())
    }

    pub const fn catalog_generation(&self) -> HistoryArchiveCatalogGeneration {
        self.catalog_generation
    }

    pub fn targets(&self) -> &[StorageRecordIdentity] {
        &self.targets
    }
}
