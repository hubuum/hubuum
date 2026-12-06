//! Catalog evidence for a scoped migration between two warm destinations.
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::catalog_window::ArchiveCatalogIntervals;
use super::{
    ArchiveInventoryFingerprint, DestinationId, HistoryArchiveCatalog,
    HistoryArchiveCatalogGeneration, HistoryArchiveCatalogWindow, HistoryArchiveDescriptor,
    HistoryArchiveWindowPlan,
};
use crate::{ApplicationFence, StorageError, StorageRecordIdentity};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, try_from = "SelectionInput")]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct HistoryArchiveMigrationSelection {
    window: HistoryArchiveCatalogWindow,
    #[cfg_attr(feature = "openapi", schema(value_type = String, format = "uuid"))]
    source: DestinationId,
    #[cfg_attr(feature = "openapi", schema(value_type = String, format = "uuid"))]
    replacement: DestinationId,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SelectionInput {
    window: HistoryArchiveCatalogWindow,
    source: DestinationId,
    replacement: DestinationId,
}

impl TryFrom<SelectionInput> for HistoryArchiveMigrationSelection {
    type Error = StorageError;

    fn try_from(raw: SelectionInput) -> Result<Self, Self::Error> {
        if raw.source == raw.replacement {
            return Err(StorageError::invalid_input(
                "Archive migration requires two different destinations",
            ));
        }
        Ok(Self {
            window: raw.window,
            source: raw.source,
            replacement: raw.replacement,
        })
    }
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
enum WarmMigrationCatalogLocation {
    Source,
    Replacement,
    Other,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
struct WarmMigrationMember {
    identity: StorageRecordIdentity,
    valid_from: DateTime<Utc>,
    valid_to: DateTime<Utc>,
    location: WarmMigrationCatalogLocation,
}

/// The catalog's authoritative assignment for every selected version at one generation.
#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct HistoryArchiveMigrationPreview {
    selection: HistoryArchiveMigrationSelection,
    #[cfg_attr(feature = "openapi", schema(value_type = i64, minimum = 0))]
    catalog_generation: HistoryArchiveCatalogGeneration,
    #[cfg_attr(feature = "openapi", schema(value_type = String, min_length = 43, max_length = 43))]
    fingerprint: ArchiveInventoryFingerprint,
    #[cfg_attr(feature = "openapi", schema(max_items = 1000))]
    members: Vec<WarmMigrationMember>,
    catalog_intervals: ArchiveCatalogIntervals,
}

/// The original selector and the exact fingerprint returned by its catalog review.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct HistoryArchiveMigrationConfirmation {
    selection: HistoryArchiveMigrationSelection,
    #[cfg_attr(feature = "openapi", schema(value_type = String, min_length = 43, max_length = 43))]
    fingerprint: ArchiveInventoryFingerprint,
}

impl HistoryArchiveMigrationConfirmation {
    pub const fn selection(&self) -> HistoryArchiveMigrationSelection {
        self.selection
    }

    pub fn confirm<'a>(
        &self,
        catalog: &'a HistoryArchiveCatalog,
        fence: ApplicationFence,
    ) -> Result<HistoryArchiveMigrationPlan<'a>, StorageError> {
        self.selection.confirm(catalog, fence, &self.fingerprint)
    }
}

/// Original catalog assignments that still need a copy on the replacement.
/// Changes anywhere in the reviewed selection invalidate its confirmation.
pub struct HistoryArchiveMigrationPlan<'a> {
    selection: HistoryArchiveMigrationSelection,
    sources: HistoryArchiveWindowPlan<'a>,
    fingerprint: ArchiveInventoryFingerprint,
    fence: ApplicationFence,
}

impl HistoryArchiveMigrationPlan<'_> {
    pub const fn selection(&self) -> HistoryArchiveMigrationSelection {
        self.selection
    }
    pub const fn sources(&self) -> &HistoryArchiveWindowPlan<'_> {
        &self.sources
    }
    pub const fn fingerprint(&self) -> &ArchiveInventoryFingerprint {
        &self.fingerprint
    }
    /// Commitment for the durable replacement attempt. The reviewed generation protects
    /// the logical assignments, and the manifest digests bind the exact storage bytes.
    pub fn copy_commitment(&self) -> [u8; 32] {
        let mut digest = Sha256::new();
        digest.update(b"hubuum/warm-migration-copy/v1\0");
        digest.update(self.fingerprint.as_str().as_bytes());
        for member in self.sources.members() {
            digest.update(member.identity().version().as_bytes());
            digest.update(member.location().manifest_digest());
        }
        digest.finalize().into()
    }

    pub const fn fence(&self) -> ApplicationFence {
        self.fence
    }
}

impl HistoryArchiveMigrationPreview {
    pub const fn fingerprint(&self) -> &ArchiveInventoryFingerprint {
        &self.fingerprint
    }
}

impl HistoryArchiveMigrationSelection {
    pub const fn window(self) -> HistoryArchiveCatalogWindow {
        self.window
    }
    pub const fn source(self) -> DestinationId {
        self.source
    }
    pub const fn replacement(self) -> DestinationId {
        self.replacement
    }

    fn fingerprint(
        self,
        generation: HistoryArchiveCatalogGeneration,
        fence: ApplicationFence,
        members: &[&HistoryArchiveDescriptor],
    ) -> ArchiveInventoryFingerprint {
        let mut digest = Sha256::new();
        digest.update(b"hubuum/warm-archive-migration-preview/v1\0");
        self.window.hash_scope(&mut digest, generation, fence);
        digest.update(self.source.as_bytes());
        digest.update(self.replacement.as_bytes());
        for descriptor in members {
            digest.update(descriptor.identity().version().as_bytes());
            digest.update(descriptor.location().identity().destination().as_bytes());
        }
        ArchiveInventoryFingerprint::from_digest(digest.finalize().into())
    }

    pub fn confirm<'a>(
        self,
        catalog: &'a HistoryArchiveCatalog,
        fence: ApplicationFence,
        expected: &ArchiveInventoryFingerprint,
    ) -> Result<HistoryArchiveMigrationPlan<'a>, StorageError> {
        let selected = self.window.selected(catalog)?;
        let fingerprint = self.fingerprint(catalog.generation(), fence, &selected);
        if &fingerprint != expected {
            return Err(StorageError::conflict(
                "Archive migration preview no longer matches the current selection",
            ));
        }
        let sources =
            HistoryArchiveWindowPlan::ordered(self.window, catalog.generation(), selected)
                .ok_or_else(|| {
                    StorageError::conflict("Archive migration has overlapping catalog intervals")
                })?
                .at_destination(self.source);
        Ok(HistoryArchiveMigrationPlan {
            selection: self,
            sources,
            fingerprint,
            fence,
        })
    }

    pub fn preview(
        self,
        catalog: &HistoryArchiveCatalog,
        fence: ApplicationFence,
    ) -> Result<HistoryArchiveMigrationPreview, StorageError> {
        let selected = self.window.selected(catalog)?;
        let fingerprint = self.fingerprint(catalog.generation(), fence, &selected);
        let members = selected
            .iter()
            .copied()
            .map(|descriptor| {
                let destination = descriptor.location().identity().destination();
                WarmMigrationMember {
                    identity: descriptor.identity(),
                    valid_from: descriptor.valid_from(),
                    valid_to: descriptor.valid_to(),
                    location: if destination == self.source {
                        WarmMigrationCatalogLocation::Source
                    } else if destination == self.replacement {
                        WarmMigrationCatalogLocation::Replacement
                    } else {
                        WarmMigrationCatalogLocation::Other
                    },
                }
            })
            .collect();
        Ok(HistoryArchiveMigrationPreview {
            selection: self,
            catalog_generation: catalog.generation(),
            fingerprint,
            members,
            catalog_intervals: self
                .window
                .catalog_intervals(catalog.generation(), selected),
        })
    }
}
