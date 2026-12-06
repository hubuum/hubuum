//! Catalog evidence for a scoped migration between two warm destinations.
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::catalog_window::ArchiveCatalogIntervals;
use super::{
    ArchiveInventoryFingerprint, DestinationId, HistoryArchiveCatalog,
    HistoryArchiveCatalogGeneration, HistoryArchiveCatalogWindow,
};
use crate::{ApplicationFence, StorageError, StorageRecordIdentity};

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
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

    pub fn preview(
        self,
        catalog: &HistoryArchiveCatalog,
        fence: ApplicationFence,
    ) -> Result<HistoryArchiveMigrationPreview, StorageError> {
        let selected = self.window.selected(catalog)?;
        let mut digest = Sha256::new();
        digest.update(b"hubuum/warm-archive-migration-preview/v1\0");
        self.window
            .hash_scope(&mut digest, catalog.generation(), fence);
        digest.update(self.source.as_bytes());
        digest.update(self.replacement.as_bytes());
        let members = selected
            .iter()
            .copied()
            .map(|descriptor| {
                let destination = descriptor.location().identity().destination();
                digest.update(descriptor.identity().version().as_bytes());
                digest.update(destination.as_bytes());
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
            fingerprint: ArchiveInventoryFingerprint::from_digest(digest.finalize().into()),
            members,
            catalog_intervals: self
                .window
                .catalog_intervals(catalog.generation(), selected),
        })
    }
}
