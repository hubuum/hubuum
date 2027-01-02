//! Collection-only archive query snapshots. These catalog values are not lifecycle
//! authorization proofs. Source retirement requires independent evidence.
use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Write};
use std::ops::Range;

use async_trait::async_trait;
use chrono::{DateTime, Duration, Utc};
use hubuum_budget::{ByteLimit, LimitedWriter};
use hubuum_domain::{
    CollectionId, PrincipalIdentity, ResourceId, ResourceIdentity, ResourceRevision, TaskId,
    TaskIdentity, VersionIdentity,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::artifacts::{ArtifactReference, DestinationId};
use crate::{
    ApplicationFence, StorageBackupHistorySection, StorageCollection, StorageError,
    StorageExecutionPermit, StorageIdentityEvidence, StorageRecordIdentity, StorageRecordMetadata,
};
use execution::HistoryArchiveExecutionBinding;

/// The combined adapter supports original publication/producer ownership for
/// both protocols. Production must still qualify every producer before enabling
/// online expiry; this compatibility fact does not authorize physical deletion.
pub const HISTORY_ARCHIVE_REQUIRES_LEGACY_RUNTIME: bool = false;
pub const HISTORY_ARCHIVE_ROW_BYTES: usize = 4 * 1024 * 1024;
pub const HISTORY_ARCHIVE_CATALOG_BYTES: usize = 4 * 1024 * 1024;
pub const HISTORY_ARCHIVE_MAX_VERSIONS: usize = 10_000;
pub const HISTORY_ARCHIVE_MAX_SEGMENT_RECORDS: usize = 10_000;
pub const HISTORY_ARCHIVE_BATCH_ROWS: usize = 1_000;
pub const HISTORY_ARCHIVE_BATCH_BYTES: usize = 16 * 1024 * 1024;
pub const HISTORY_ARCHIVE_CAPTURE_BYTES: usize = 5 * 1024 * 1024;
pub const HISTORY_ARCHIVE_MAX_CAPTURES: usize = 1_024;
pub const HISTORY_ARCHIVE_STAGING_BYTES: usize = 1024 * 1024 * 1024;
pub const HISTORY_ARCHIVE_READ_BYTES: u64 = 64 * 1024 * 1024;

/// Opt in at capture creation. A root gets its ID from storage. Joining one
/// does not confer access to it or authorize any dependency.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HistoryArchiveReadGroup {
    existing_root: Option<Uuid>,
}

impl HistoryArchiveReadGroup {
    pub const fn start() -> Self {
        Self {
            existing_root: None,
        }
    }

    pub fn join(root: Uuid) -> Result<Self, StorageError> {
        if root.is_nil() {
            return Err(invalid("Archive read budget requires a root capture"));
        }
        Ok(Self {
            existing_root: Some(root),
        })
    }
}

// Only omission denotes a legacy independent capture. A damaged explicit
// binding must never silently grant the member a fresh independent budget.
fn read_budget_root<'de, D: serde::Deserializer<'de>>(input: D) -> Result<Option<Uuid>, D::Error> {
    Uuid::deserialize(input).map(Some)
}

fn invalid(message: &str) -> StorageError {
    StorageError::invalid_input(message)
}

pub fn history_archive_encoded_bytes(
    value: &impl Serialize,
    limit: usize,
) -> Result<Vec<u8>, StorageError> {
    Ok(encode_archive(value, limit, Vec::new())?.into_inner())
}

/// Count the canonical publication input without allocating a copy of the JSON.
pub fn history_archive_encoded_size(
    value: &impl Serialize,
    limit: usize,
) -> Result<usize, StorageError> {
    Ok(encode_archive(value, limit, io::sink())?.budget().used())
}

fn encode_archive<W: Write>(
    value: &impl Serialize,
    limit: usize,
    destination: W,
) -> Result<LimitedWriter<W>, StorageError> {
    let mut writer = LimitedWriter::new(destination, ByteLimit::new(limit));
    let encoded = serde_json::to_writer(&mut writer, value);
    if writer.budget().exceeded() {
        return Err(StorageError::input_too_large(
            "History archive encoded input exceeds budget",
        ));
    }
    encoded.map_err(|_| invalid("History archive encoding failed"))?;
    Ok(writer)
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(try_from = "i64", into = "i64")]
pub struct HistoryArchiveCatalogGeneration(i64);
impl TryFrom<i64> for HistoryArchiveCatalogGeneration {
    type Error = StorageError;
    fn try_from(value: i64) -> Result<Self, Self::Error> {
        if value < 0 {
            return Err(invalid("Catalog generation must not be negative"));
        }
        Ok(Self(value))
    }
}
impl From<HistoryArchiveCatalogGeneration> for i64 {
    fn from(value: HistoryArchiveCatalogGeneration) -> Self {
        value.0
    }
}
impl HistoryArchiveCatalogGeneration {
    fn successor(self) -> Result<Self, StorageError> {
        self.0
            .checked_add(1)
            .map(Self)
            .ok_or_else(|| invalid("Catalog generation exhausted"))
    }

    pub const fn value(self) -> i64 {
        self.0
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub enum HistoryArchivePoint {
    Exact { version: VersionIdentity },
    AsOf { at: DateTime<Utc> },
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct HistoryArchiveSelection {
    family: StorageBackupHistorySection,
    resource: ResourceIdentity,
    point: HistoryArchivePoint,
}
impl HistoryArchiveSelection {
    pub const fn new(
        family: StorageBackupHistorySection,
        resource: ResourceIdentity,
        point: HistoryArchivePoint,
    ) -> Self {
        Self {
            family,
            resource,
            point,
        }
    }
    pub const fn family(&self) -> StorageBackupHistorySection {
        self.family
    }
    pub const fn resource(&self) -> ResourceIdentity {
        self.resource
    }
    pub const fn point(&self) -> &HistoryArchivePoint {
        &self.point
    }
    fn covers_descriptor(&self, entry: &HistoryArchiveDescriptor) -> bool {
        self.matches_interval(entry.identity, entry.valid_from, Some(entry.valid_to))
    }

    pub fn matches(&self, row: &HistoryArchiveRow) -> bool {
        self.matches_interval(row.identity, row.valid_from, row.valid_to)
    }

    /// Match an adapter candidate before materializing the stored payload.
    pub fn matches_interval(
        &self,
        identity: StorageRecordIdentity,
        from: DateTime<Utc>,
        to: Option<DateTime<Utc>>,
    ) -> bool {
        self.resource == identity.resource()
            && match self.point {
                HistoryArchivePoint::Exact { version } => identity.version() == version,
                HistoryArchivePoint::AsOf { at } => from <= at && to.is_none_or(|end| at < end),
            }
    }
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "RowInput")]
pub struct HistoryArchiveRow {
    identity: StorageRecordIdentity,
    valid_from: DateTime<Utc>,
    valid_to: Option<DateTime<Utc>>,
    payload: Value,
    #[serde(skip)]
    collection: StorageCollection,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RowInput {
    identity: StorageRecordIdentity,
    valid_from: DateTime<Utc>,
    valid_to: Option<DateTime<Utc>>,
    payload: Value,
}
impl TryFrom<RowInput> for HistoryArchiveRow {
    type Error = StorageError;
    fn try_from(value: RowInput) -> Result<Self, Self::Error> {
        Self::new(
            value.identity,
            value.valid_from,
            value.valid_to,
            value.payload,
        )
    }
}
impl HistoryArchiveRow {
    /// Adapters supply the canonical collection snapshot, including identity evidence.
    pub fn new(
        identity: StorageRecordIdentity,
        valid_from: DateTime<Utc>,
        valid_to: Option<DateTime<Utc>>,
        mut payload: Value,
    ) -> Result<Self, StorageError> {
        let id: CollectionId = serde_json::from_value(payload["id"].clone())
            .map_err(|_| invalid("Invalid captured collection id"))?;
        let created_at: DateTime<Utc> = serde_json::from_value(payload["created_at"].clone())
            .map_err(|_| invalid("Invalid captured creation clock"))?;
        let updated_at: DateTime<Utc> = serde_json::from_value(payload["updated_at"].clone())
            .map_err(|_| invalid("Invalid captured update clock"))?;
        let revision: ResourceRevision = serde_json::from_value(payload["revision"].clone())
            .map_err(|_| invalid("Invalid captured revision"))?;
        let parent: Option<CollectionId> =
            serde_json::from_value(payload["parent_collection_id"].clone())
                .map_err(|_| invalid("Invalid captured parent collection"))?;
        let metadata =
            StorageRecordMetadata::try_new(ResourceId::from(id), created_at, updated_at, revision)
                .map_err(|error| invalid(&error.to_string()))?;
        let collection = StorageCollection::try_new(
            metadata,
            payload["name"]
                .as_str()
                .ok_or_else(|| invalid("Captured collection name missing"))?,
            payload["description"]
                .as_str()
                .ok_or_else(|| invalid("Captured collection description missing"))?,
            parent,
        )
        .map_err(|error| invalid(&error.to_string()))?;
        payload["created_at"] =
            serde_json::to_value(created_at).map_err(|_| invalid("Invalid captured clock"))?;
        payload["updated_at"] =
            serde_json::to_value(updated_at).map_err(|_| invalid("Invalid captured clock"))?;
        if valid_to.is_some_and(|end| end <= valid_from) {
            return Err(invalid("Invalid captured history interval"));
        }
        let evidence: StorageIdentityEvidence =
            serde_json::from_value(payload["logical_identity"].clone())
                .map_err(|_| invalid("Captured history lacks identity evidence"))?;
        if evidence
            .subject()
            .and_then(|subject| subject.record_identity())
            != Some(identity)
        {
            return Err(invalid(
                "Captured history identity differs from its evidence",
            ));
        }
        let row = Self {
            identity,
            valid_from,
            valid_to,
            payload,
            collection,
        };
        history_archive_encoded_size(&row, HISTORY_ARCHIVE_ROW_BYTES)?;
        Ok(row)
    }
    pub const fn collection(&self) -> &StorageCollection {
        &self.collection
    }
    pub const fn identity(&self) -> StorageRecordIdentity {
        self.identity
    }
    pub const fn valid_from(&self) -> DateTime<Utc> {
        self.valid_from
    }
    pub const fn valid_to(&self) -> Option<DateTime<Utc>> {
        self.valid_to
    }
    pub const fn payload(&self) -> &Value {
        &self.payload
    }
}

impl std::fmt::Debug for HistoryArchiveRow {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("HistoryArchiveRow")
            .field("identity", &self.identity)
            .field("valid_from", &self.valid_from)
            .field("valid_to", &self.valid_to)
            .finish_non_exhaustive()
    }
}

/// A decoded archive member before row construction normalizes its payload.
pub struct HistoryArchiveFrame<'a> {
    identity: StorageRecordIdentity,
    interval: Range<DateTime<Utc>>,
    dependencies: &'a [VersionIdentity],
    payload: &'a Value,
}

impl<'a> HistoryArchiveFrame<'a> {
    pub fn new(
        identity: StorageRecordIdentity,
        interval: Range<DateTime<Utc>>,
        dependencies: &'a [VersionIdentity],
        payload: &'a Value,
    ) -> Self {
        Self {
            identity,
            interval,
            dependencies,
            payload,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "DescriptorInput")]
pub struct HistoryArchiveDescriptor {
    identity: StorageRecordIdentity,
    valid_from: DateTime<Utc>,
    valid_to: DateTime<Utc>,
    payload_digest: [u8; 32],
    #[serde(skip_serializing_if = "Option::is_none")]
    primary_commitment_v1: Option<[u8; 32]>,
    dependencies: Vec<VersionIdentity>,
    format_version: u16,
    location: ArtifactReference,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DescriptorInput {
    identity: StorageRecordIdentity,
    valid_from: DateTime<Utc>,
    valid_to: DateTime<Utc>,
    payload_digest: [u8; 32],
    primary_commitment_v1: Option<[u8; 32]>,
    dependencies: Vec<VersionIdentity>,
    format_version: u16,
    location: ArtifactReference,
}
impl TryFrom<DescriptorInput> for HistoryArchiveDescriptor {
    type Error = StorageError;
    fn try_from(value: DescriptorInput) -> Result<Self, Self::Error> {
        let descriptor = Self {
            identity: value.identity,
            valid_from: value.valid_from,
            valid_to: value.valid_to,
            payload_digest: value.payload_digest,
            primary_commitment_v1: value.primary_commitment_v1,
            dependencies: value.dependencies,
            format_version: value.format_version,
            location: value.location,
        };
        descriptor.validate()?;
        Ok(descriptor)
    }
}
impl HistoryArchiveDescriptor {
    pub fn new(
        row: &HistoryArchiveRow,
        dependencies: Vec<VersionIdentity>,
        format_version: u16,
        location: ArtifactReference,
    ) -> Result<Self, StorageError> {
        let descriptor = Self {
            identity: row.identity,
            valid_from: row.valid_from,
            valid_to: row
                .valid_to
                .ok_or_else(|| invalid("Only closed versions can be catalogued"))?,
            primary_commitment_v1: Self::primary_commitment(row)?,
            payload_digest: Sha256::digest(history_archive_encoded_bytes(
                &row.payload,
                HISTORY_ARCHIVE_ROW_BYTES,
            )?)
            .into(),
            dependencies,
            format_version,
            location,
        };
        descriptor.validate()?;
        Ok(descriptor)
    }
    fn validate(&self) -> Result<(), StorageError> {
        if self.valid_to <= self.valid_from
            || self.dependencies.len() > 128
            || self.dependencies.contains(&self.identity.version())
            || self.dependencies.iter().collect::<BTreeSet<_>>().len() != self.dependencies.len()
            || self.format_version == 0
        {
            return Err(invalid("Invalid archive version descriptor"));
        }
        Ok(())
    }
    pub fn matches_row(&self, row: &HistoryArchiveRow) -> Result<bool, StorageError> {
        Ok(self.identity == row.identity
            && self.valid_from == row.valid_from
            && Some(self.valid_to) == row.valid_to
            && self.matches_payload(&row.payload)?)
    }

    pub fn matches_frame(&self, frame: &HistoryArchiveFrame<'_>) -> Result<bool, StorageError> {
        Ok(self.identity == frame.identity
            && self.valid_from == frame.interval.start
            && self.valid_to == frame.interval.end
            && self.dependencies == frame.dependencies
            && self.matches_payload(frame.payload)?)
    }

    /// Preserve the logical commitments when switching a member to a verified frame.
    pub fn relocate_to_frame(
        &self,
        frame: &HistoryArchiveFrame<'_>,
        format_version: u16,
        location: &ArtifactReference,
    ) -> Result<Self, StorageError> {
        if !self.matches_frame(frame)? {
            return Err(StorageError::conflict(
                "Replacement frame differs from the catalogued version",
            ));
        }
        let mut replacement = self.clone();
        replacement.location = location.clone();
        replacement.format_version = format_version;
        replacement.validate()?;
        Ok(replacement)
    }

    pub(crate) fn same_relocated_version(&self, other: &Self) -> bool {
        self.identity == other.identity
            && self.valid_from == other.valid_from
            && self.valid_to == other.valid_to
            && self.payload_digest == other.payload_digest
            && self.primary_commitment_v1 == other.primary_commitment_v1
            && self.dependencies == other.dependencies
            && other.supported_format()
    }

    fn matches_payload(&self, payload: &Value) -> Result<bool, StorageError> {
        Ok(self.matches_primary_commitment(payload)?
            && self.payload_digest
                == <[u8; 32]>::from(Sha256::digest(history_archive_encoded_bytes(
                    payload,
                    HISTORY_ARCHIVE_ROW_BYTES,
                )?)))
    }
    pub const fn identity(&self) -> StorageRecordIdentity {
        self.identity
    }
    pub const fn valid_from(&self) -> DateTime<Utc> {
        self.valid_from
    }
    pub const fn valid_to(&self) -> DateTime<Utc> {
        self.valid_to
    }
    pub const fn location(&self) -> &ArtifactReference {
        &self.location
    }
    const fn supported_format(&self) -> bool {
        matches!(self.format_version, 1..=3)
    }
    pub const fn format_version(&self) -> u16 {
        self.format_version
    }
    pub fn dependencies(&self) -> &[VersionIdentity] {
        &self.dependencies
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub enum HistoryArchiveCoverageState {
    Complete,
    Unavailable,
    Expired,
    Corrupt,
    DependencyIncomplete,
    BudgetLimited,
    Unsupported,
}

impl HistoryArchiveCoverageState {
    fn allows_frame(self, grouped: bool) -> bool {
        self == Self::Complete || (grouped && self == Self::DependencyIncomplete)
    }

    fn matches_verified_frame(self, entry: &HistoryArchiveDescriptor, grouped: bool) -> bool {
        let expected = if entry.dependencies().is_empty() {
            Self::Complete
        } else {
            Self::DependencyIncomplete
        };
        entry.supported_format()
            && expected.allows_frame(grouped)
            && (self == expected || self == Self::Expired)
    }
}

/// Coverage requires independent evidence of the original primary, either a
/// hot row or its verified retirement. A catalog miss cannot prove an empty query.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum HistoryArchiveCatalogCoverage {
    PrimaryCopiesRequired,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(try_from = "CatalogInput")]
pub struct HistoryArchiveCatalog {
    resource: ResourceIdentity,
    generation: HistoryArchiveCatalogGeneration,
    coverage: HistoryArchiveCatalogCoverage,
    versions: Vec<HistoryArchiveDescriptor>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CatalogInput {
    resource: ResourceIdentity,
    generation: HistoryArchiveCatalogGeneration,
    coverage: HistoryArchiveCatalogCoverage,
    versions: Vec<HistoryArchiveDescriptor>,
}
impl TryFrom<CatalogInput> for HistoryArchiveCatalog {
    type Error = StorageError;
    fn try_from(raw: CatalogInput) -> Result<Self, Self::Error> {
        let catalog = Self {
            resource: raw.resource,
            generation: raw.generation,
            coverage: raw.coverage,
            versions: raw.versions,
        };
        catalog.validate()?;
        Ok(catalog)
    }
}
impl HistoryArchiveCatalog {
    pub const fn empty(resource: ResourceIdentity) -> Self {
        Self {
            resource,
            generation: HistoryArchiveCatalogGeneration(0),
            coverage: HistoryArchiveCatalogCoverage::PrimaryCopiesRequired,
            versions: Vec::new(),
        }
    }
    pub const fn resource(&self) -> ResourceIdentity {
        self.resource
    }
    pub const fn generation(&self) -> HistoryArchiveCatalogGeneration {
        self.generation
    }
    pub fn versions(&self) -> &[HistoryArchiveDescriptor] {
        &self.versions
    }

    /// Find the version and detect other members intersecting its entire half-open interval.
    fn member_in_interval(
        &self,
        identity: StorageRecordIdentity,
        start: DateTime<Utc>,
        end: Option<DateTime<Utc>>,
    ) -> (Option<&HistoryArchiveDescriptor>, bool) {
        let mut member = None;
        let mut overlap = false;
        for entry in &self.versions {
            if entry.identity == identity {
                member = Some(entry);
            } else if start < entry.valid_to && end.is_none_or(|end| entry.valid_from < end) {
                overlap = true;
            }
        }
        (member, overlap)
    }
    pub fn validate(&self) -> Result<(), StorageError> {
        if self.versions.len() > HISTORY_ARCHIVE_MAX_VERSIONS {
            return Err(StorageError::input_too_large(
                "History catalog candidate budget exceeded",
            ));
        }
        let mut versions = BTreeSet::new();
        for descriptor in &self.versions {
            if descriptor.identity.resource() != self.resource
                || !versions.insert(descriptor.identity.version())
            {
                return Err(invalid("Catalog identities are ambiguous"));
            }
        }
        history_archive_encoded_size(self, HISTORY_ARCHIVE_CATALOG_BYTES)?;
        Ok(())
    }
    pub(crate) fn withdraw_reviewed(
        &self,
        versions: &BTreeSet<VersionIdentity>,
    ) -> Result<Option<HistoryArchiveCatalogUpdate>, StorageError> {
        let mut next = self.clone();
        let mut displaced = Vec::new();
        next.versions.retain(|descriptor| {
            let selected = versions.contains(&descriptor.identity().version());
            if selected {
                displaced.push((
                    descriptor.identity().version(),
                    descriptor.location().clone(),
                ));
            }
            !selected
        });
        if displaced.is_empty() {
            return Ok(None);
        }
        next.generation = self.generation.successor()?;
        next.validate()?;
        Ok(Some(HistoryArchiveCatalogUpdate {
            catalog: next,
            displaced,
        }))
    }

    pub fn publish(
        &self,
        expected: HistoryArchiveCatalogGeneration,
        additions: Vec<HistoryArchiveDescriptor>,
    ) -> Result<Self, StorageError> {
        Ok(self.publication(expected, additions)?.into_catalog())
    }

    /// Compute the new catalog and any previously committed locations it displaces.
    pub fn publication(
        &self,
        expected: HistoryArchiveCatalogGeneration,
        additions: Vec<HistoryArchiveDescriptor>,
    ) -> Result<HistoryArchiveCatalogUpdate, StorageError> {
        self.validate()?;
        if self.generation != expected {
            return Err(StorageError::conflict(
                "History catalog generation changed; replan",
            ));
        }
        if additions.is_empty() || additions.len() > HISTORY_ARCHIVE_BATCH_ROWS {
            return Err(invalid("Archive publication requires 1..1000 versions"));
        }
        history_archive_encoded_size(&additions, HISTORY_ARCHIVE_BATCH_BYTES)?;
        let mut submitted = BTreeMap::new();
        for descriptor in &additions {
            if let Some(previous) = submitted.insert(descriptor.identity.version(), descriptor)
                && previous != descriptor
            {
                return Err(invalid(
                    "Conflicting descriptors for one version in an archive publication",
                ));
            }
        }
        let mut next = self.clone();
        for addition in additions {
            if let Some(old) = next
                .versions
                .iter_mut()
                .find(|v| v.identity == addition.identity)
            {
                if old.identity != addition.identity
                    || old.valid_from != addition.valid_from
                    || old.valid_to != addition.valid_to
                    || old.payload_digest != addition.payload_digest
                    || old.dependencies != addition.dependencies
                {
                    return Err(invalid(
                        "Catalog replacement changed logical version content",
                    ));
                }
                *old = addition;
            } else {
                next.versions.push(addition);
            }
        }
        next.generation = self.generation.successor()?;
        next.validate()?;
        // Replacements keep their original slot and new versions append. Compare
        // the committed endpoints, including when a batch revisits a slot.
        let displaced = self
            .versions
            .iter()
            .zip(&next.versions)
            .filter(|(old, new)| old.location() != new.location())
            .map(|(old, _)| (old.identity().version(), old.location().clone()))
            .collect();
        Ok(HistoryArchiveCatalogUpdate {
            catalog: next,
            displaced,
        })
    }
}

/// Accumulates the wire size of primary rows and the descriptor array for a catalog write.
pub struct HistoryArchivePublicationBudget {
    rows: usize,
    bytes: usize,
}

impl Default for HistoryArchivePublicationBudget {
    fn default() -> Self {
        Self { rows: 0, bytes: 2 } // JSON array brackets
    }
}

impl HistoryArchivePublicationBudget {
    /// A candidate that would exceed either ceiling is left for a fresh batch.
    pub fn try_include(
        &mut self,
        descriptor: &HistoryArchiveDescriptor,
        primary: &HistoryArchiveRow,
    ) -> Result<bool, StorageError> {
        if self.rows == HISTORY_ARCHIVE_BATCH_ROWS {
            return Ok(false);
        }
        let bytes = history_archive_encoded_size(primary, HISTORY_ARCHIVE_ROW_BYTES)?
            + history_archive_encoded_size(descriptor, HISTORY_ARCHIVE_BATCH_BYTES)?
            + usize::from(self.rows != 0);
        if self.bytes + bytes > HISTORY_ARCHIVE_BATCH_BYTES {
            return Ok(false);
        }
        self.rows += 1;
        self.bytes += bytes;
        Ok(true)
    }
}

/// A validated generation change and the former locations it must account for.
pub struct HistoryArchiveCatalogUpdate {
    catalog: HistoryArchiveCatalog,
    displaced: Vec<(VersionIdentity, ArtifactReference)>,
}

impl HistoryArchiveCatalogUpdate {
    pub fn catalog(&self) -> &HistoryArchiveCatalog {
        &self.catalog
    }

    pub fn displaced(&self) -> &[(VersionIdentity, ArtifactReference)] {
        &self.displaced
    }

    pub fn into_catalog(self) -> HistoryArchiveCatalog {
        self.catalog
    }
}

/// Bounded historical facts usable for configured authorization even when the
/// payload cannot fit capture. This is not an authorization decision.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(try_from = "AuthorizationInput")]
pub struct HistoryArchiveAuthorization {
    collection: CollectionId,
    identity: StorageRecordIdentity,
    name: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AuthorizationInput {
    collection: CollectionId,
    identity: StorageRecordIdentity,
    name: String,
}
impl TryFrom<AuthorizationInput> for HistoryArchiveAuthorization {
    type Error = StorageError;
    fn try_from(value: AuthorizationInput) -> Result<Self, Self::Error> {
        Self::new(value.collection, value.identity, value.name)
    }
}
impl HistoryArchiveAuthorization {
    pub fn new(
        collection: CollectionId,
        identity: StorageRecordIdentity,
        name: impl Into<String>,
    ) -> Result<Self, StorageError> {
        let facts = Self {
            collection,
            identity,
            name: name.into(),
        };
        history_archive_encoded_size(&facts, 4096)?;
        Ok(facts)
    }
    pub const fn collection(&self) -> CollectionId {
        self.collection
    }
    pub const fn identity(&self) -> StorageRecordIdentity {
        self.identity
    }
    pub fn name(&self) -> &str {
        &self.name
    }
}

/// Correlated source observations; an overflow retains only bounded auth facts.
pub enum HistoryArchiveInput {
    ObservedPrimary(HistoryArchiveObservedPrimary),
    RetiredPrimary(HistoryArchiveRetiredPrimary),
    CorruptPrimary(HistoryArchiveAuthorization),
    Available(HistoryArchiveRow),
    CompleteEmpty,
    Unavailable,
    BudgetLimited(HistoryArchiveAuthorization),
}

#[derive(Clone, Debug)]
pub struct HistoryArchiveCaptureRequest {
    principal: PrincipalIdentity,
    selection: HistoryArchiveSelection,
    generation: HistoryArchiveCatalogGeneration,
    available_until: Option<DateTime<Utc>>,
    retained_read: bool,
    read_group: Option<HistoryArchiveReadGroup>,
    reviewed_source: Option<(CollectionId, task::ReviewedArchiveSource)>,
    movement: Option<movement::WarmCaptureRequest>,
}
impl HistoryArchiveCaptureRequest {
    pub const fn new(
        principal: PrincipalIdentity,
        selection: HistoryArchiveSelection,
        generation: HistoryArchiveCatalogGeneration,
        available_until: DateTime<Utc>,
    ) -> Self {
        let mut request = Self::with_default_lifetime(principal, selection, generation);
        request.available_until = Some(available_until);
        request
    }

    /// Start the 48-hour source window at the adapter's first capture timestamp.
    pub const fn with_default_lifetime(
        principal: PrincipalIdentity,
        selection: HistoryArchiveSelection,
        generation: HistoryArchiveCatalogGeneration,
    ) -> Self {
        Self {
            principal,
            selection,
            generation,
            available_until: None,
            retained_read: false,
            read_group: None,
            reviewed_source: None,
            movement: None,
        }
    }

    fn deadline_at(&self, captured_at: DateTime<Utc>) -> DateTime<Utc> {
        self.available_until
            .unwrap_or_else(|| captured_at + Duration::hours(48))
    }
    /// A retained query can reconstruct an already verified closed primary from
    /// its pinned segment. Publication and other callers still retain full rows.
    #[must_use]
    pub const fn for_retained_read(mut self) -> Self {
        self.retained_read = true;
        self
    }

    /// Bind a retained, non-task collection read to one durable allowance.
    #[must_use]
    pub const fn with_read_group(mut self, group: HistoryArchiveReadGroup) -> Self {
        self.retained_read = true;
        self.read_group = Some(group);
        self
    }

    /// A native adapter can project a large description only for the single
    /// supported descriptor selected by this opted-in read. Legacy catalogs,
    /// publication and ambiguous matches take the full source path.
    pub fn retained_primary_descriptor<'a>(
        &self,
        catalog: &'a HistoryArchiveCatalog,
    ) -> Option<&'a HistoryArchiveDescriptor> {
        self.retained_member(catalog)
            .filter(|entry| entry.primary_commitment_v1.is_some())
    }

    /// The single supported member eligible for this retained read.
    pub fn retained_member<'a>(
        &self,
        catalog: &'a HistoryArchiveCatalog,
    ) -> Option<&'a HistoryArchiveDescriptor> {
        if !self.retained_read
            || self.generation != catalog.generation
            || self.selection.family != StorageBackupHistorySection::CollectionHistory
        {
            return None;
        }
        let mut matches = catalog
            .versions
            .iter()
            .filter(|entry| self.selection.covers_descriptor(entry));
        let entry = matches.next()?;
        (matches.next().is_none()
            && entry.supported_format()
            && (entry.dependencies.is_empty() || self.read_group.is_some()))
        .then_some(entry)
    }

    pub const fn principal(&self) -> PrincipalIdentity {
        self.principal
    }
    pub const fn selection(&self) -> &HistoryArchiveSelection {
        &self.selection
    }
    pub const fn generation(&self) -> HistoryArchiveCatalogGeneration {
        self.generation
    }
}

/// Bounded source facts retained after preparation when capture persistence
/// exhausts capacity. This is neither authorization nor a persisted query pin.
/// Construction is private to a validated capture; it has no wire format.
#[derive(Clone, Eq, PartialEq)]
pub struct HistoryArchiveBudgetEvidence {
    read_group: Option<HistoryArchiveReadGroup>,
    principal: PrincipalIdentity,
    selection: HistoryArchiveSelection,
    generation: HistoryArchiveCatalogGeneration,
    fence: ApplicationFence,
    runtime: Uuid,
    captured_at: DateTime<Utc>,
    available_until: DateTime<Utc>,
    authorization: Option<HistoryArchiveAuthorization>,
    execution: Option<HistoryArchiveExecutionBinding>,
}
impl std::fmt::Debug for HistoryArchiveBudgetEvidence {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("HistoryArchiveBudgetEvidence([redacted])")
    }
}
impl HistoryArchiveBudgetEvidence {
    pub fn validate_execution(
        &self,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<(), StorageError> {
        if self.execution.as_ref() != Some(&permit.binding()) {
            return Err(StorageError::unavailable(
                "Archive budget facts belong to a different original producer",
            ));
        }
        Ok(())
    }
    pub fn authorization(&self) -> Option<&HistoryArchiveAuthorization> {
        self.authorization.as_ref()
    }
    /// Recheck immutable request bindings and the original lifetime. The caller
    /// must separately recheck live authority and configured authorization.
    pub fn validate_request(
        &self,
        request: &HistoryArchiveCaptureRequest,
        permit: &StorageExecutionPermit,
        now: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        if self.principal != request.principal
            || self.read_group != request.read_group
            || self.selection != request.selection
            || self.generation != request.generation
            || self.available_until != request.deadline_at(self.captured_at)
            || self.fence != permit.fence()
            || permit
                .owner()
                .is_none_or(|owner| owner.id() != self.runtime)
            || now < self.captured_at
            || now >= self.available_until
        {
            return Err(StorageError::unavailable(
                "Archive budget evidence unavailable",
            ));
        }
        Ok(())
    }
}

/// A full primary remains the legacy wire shape. Only an exact, observed match
/// between a closed primary and its pinned descriptor can produce a read proof.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(untagged, deny_unknown_fields)]
enum CapturedPrimary {
    Full(HistoryArchiveRow),
    Verified {
        #[serde(rename = "verified_primary_v1")]
        proof: VerifiedPrimary,
    },
}

impl CapturedPrimary {
    fn interval(&self) -> (DateTime<Utc>, Option<DateTime<Utc>>) {
        match self {
            Self::Full(row) => (row.valid_from, row.valid_to),
            Self::Verified { proof } => (proof.valid_from, Some(proof.valid_to)),
        }
    }

    fn identity(&self) -> StorageRecordIdentity {
        match self {
            Self::Full(row) => row.identity(),
            Self::Verified { proof } => proof.authorization.identity(),
        }
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct VerifiedPrimary {
    authorization: HistoryArchiveAuthorization,
    valid_from: DateTime<Utc>,
    valid_to: DateTime<Utc>,
    payload_digest: [u8; 32],
}

impl VerifiedPrimary {
    fn from_observation(
        row: &HistoryArchiveRow,
        descriptor: &HistoryArchiveDescriptor,
        authorization: &HistoryArchiveAuthorization,
    ) -> Option<Self> {
        descriptor.matches_row(row).ok()?.then(|| Self {
            authorization: authorization.clone(),
            valid_from: row.valid_from,
            valid_to: descriptor.valid_to,
            payload_digest: descriptor.payload_digest,
        })
    }

    fn matches(
        &self,
        descriptor: &HistoryArchiveDescriptor,
        selection: &HistoryArchiveSelection,
    ) -> bool {
        self.authorization.identity() == descriptor.identity
            && self.valid_from == descriptor.valid_from
            && self.valid_to == descriptor.valid_to
            && self.payload_digest == descriptor.payload_digest
            && selection.matches_interval(descriptor.identity, self.valid_from, Some(self.valid_to))
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(try_from = "CaptureInput")]
pub struct HistoryArchiveCapture {
    id: Uuid,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    task_id: Option<TaskId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    receipt_scope: Option<HistoryArchiveReceiptScope>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    movement: Option<movement::HistoryArchiveMovement>,
    principal: PrincipalIdentity,
    selection: HistoryArchiveSelection,
    generation: HistoryArchiveCatalogGeneration,
    fence: ApplicationFence,
    runtime: Uuid,
    captured_at: DateTime<Utc>,
    available_until: DateTime<Utc>,
    hot: Option<CapturedPrimary>,
    authorization: Option<HistoryArchiveAuthorization>,
    archive: Option<HistoryArchiveDescriptor>,
    coverage: HistoryArchiveCoverageState,
    reserved_read_bytes: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    read_budget_root: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    execution: Option<HistoryArchiveExecutionBinding>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CaptureInput {
    id: Uuid,
    #[serde(default)]
    task_id: Option<TaskId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    receipt_scope: Option<HistoryArchiveReceiptScope>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    movement: Option<movement::HistoryArchiveMovement>,
    principal: PrincipalIdentity,
    selection: HistoryArchiveSelection,
    generation: HistoryArchiveCatalogGeneration,
    fence: ApplicationFence,
    runtime: Uuid,
    captured_at: DateTime<Utc>,
    available_until: DateTime<Utc>,
    hot: Option<CapturedPrimary>,
    authorization: Option<HistoryArchiveAuthorization>,
    archive: Option<HistoryArchiveDescriptor>,
    coverage: HistoryArchiveCoverageState,
    reserved_read_bytes: u64,
    #[serde(default, deserialize_with = "read_budget_root")]
    read_budget_root: Option<Uuid>,
    #[serde(default)]
    execution: Option<HistoryArchiveExecutionBinding>,
}
impl TryFrom<CaptureInput> for HistoryArchiveCapture {
    type Error = StorageError;
    fn try_from(raw: CaptureInput) -> Result<Self, Self::Error> {
        let capture = Self {
            id: raw.id,
            task_id: raw.task_id,
            receipt_scope: raw.receipt_scope,
            movement: raw.movement,
            principal: raw.principal,
            selection: raw.selection,
            generation: raw.generation,
            fence: raw.fence,
            runtime: raw.runtime,
            captured_at: raw.captured_at,
            available_until: raw.available_until,
            hot: raw.hot,
            authorization: raw.authorization,
            archive: raw.archive,
            coverage: raw.coverage,
            reserved_read_bytes: raw.reserved_read_bytes,
            read_budget_root: raw.read_budget_root,
            execution: raw.execution,
        };
        capture.validate()?;
        Ok(capture)
    }
}
impl HistoryArchiveCapture {
    /// Adapter boundary after the single authority/snapshot/catalog lock order.
    pub fn capture(
        request: HistoryArchiveCaptureRequest,
        catalog: &HistoryArchiveCatalog,
        permit: &StorageExecutionPermit,
        input: HistoryArchiveInput,
        now: DateTime<Utc>,
    ) -> Result<Self, StorageError> {
        if request.read_group.is_some() {
            return Err(StorageError::conflict(
                "Grouped archive reads require a registered execution",
            ));
        }
        let capture = Self::observe(request, catalog, permit, input, now)?;
        capture.validate()?;
        Ok(capture)
    }

    // Preserve the read group while checking the adapter's primary projection.
    // Both admission paths validate the resulting capture before returning it.
    fn observe(
        request: HistoryArchiveCaptureRequest,
        catalog: &HistoryArchiveCatalog,
        permit: &StorageExecutionPermit,
        input: HistoryArchiveInput,
        now: DateTime<Utc>,
    ) -> Result<Self, StorageError> {
        if request.movement.is_some() {
            return Err(StorageError::conflict(
                "Warm archive capture requires its original worker execution",
            ));
        }
        let owner = permit.owner().ok_or_else(|| {
            StorageError::unavailable("Archive reads require their original registered runtime")
        })?;
        catalog.validate()?;
        if request.generation != catalog.generation
            || request.selection.resource != catalog.resource
        {
            return Err(StorageError::conflict(
                "History catalog changed before capture",
            ));
        }
        let available_until = request.deadline_at(now);
        if available_until <= now || available_until > now + Duration::hours(48) {
            return Err(invalid(
                "Archive result lifetime must be positive and at most 48 hours",
            ));
        }
        let (hot, authorization, source_coverage) = match input {
            HistoryArchiveInput::Available(row) => {
                let facts = HistoryArchiveAuthorization::new(
                    row.collection().id(),
                    row.identity(),
                    row.collection().name(),
                )?;
                (
                    Some(CapturedPrimary::Full(row)),
                    Some(facts),
                    HistoryArchiveCoverageState::Complete,
                )
            }
            HistoryArchiveInput::ObservedPrimary(observed) => {
                let proof = observed.proof;
                if request
                    .retained_primary_descriptor(catalog)
                    .is_none_or(|descriptor| {
                        descriptor.primary_commitment_v1 != Some(observed.commitment)
                            || !proof.matches(descriptor, &request.selection)
                    })
                {
                    return Err(invalid(
                        "Primary observation differs from the selected descriptor",
                    ));
                }
                let facts = proof.authorization.clone();
                (
                    Some(CapturedPrimary::Verified { proof }),
                    Some(facts),
                    HistoryArchiveCoverageState::Complete,
                )
            }
            HistoryArchiveInput::RetiredPrimary(observed) => {
                let (member, overlaps) = catalog.member_in_interval(
                    observed.primary.authorization.identity(),
                    observed.primary.valid_from,
                    Some(observed.primary.valid_to),
                );
                if !request.retained_read
                    || observed.image != permit.fence().incarnation()
                    || observed.generation != request.generation
                    || overlaps
                    || member.is_none_or(|entry| {
                        entry.location() != &observed.location
                            || !observed.primary.matches(entry, &request.selection)
                    })
                {
                    return Err(StorageError::conflict(
                        "Retired primary does not cover this archive read",
                    ));
                }
                let facts = observed.authorization().clone();
                (
                    Some(CapturedPrimary::Verified {
                        proof: observed.primary,
                    }),
                    Some(facts),
                    HistoryArchiveCoverageState::Complete,
                )
            }
            HistoryArchiveInput::CorruptPrimary(facts) => {
                (None, Some(facts), HistoryArchiveCoverageState::Corrupt)
            }
            HistoryArchiveInput::BudgetLimited(facts) => (
                None,
                Some(facts),
                HistoryArchiveCoverageState::BudgetLimited,
            ),
            HistoryArchiveInput::CompleteEmpty => {
                (None, None, HistoryArchiveCoverageState::Complete)
            }
            HistoryArchiveInput::Unavailable => {
                (None, None, HistoryArchiveCoverageState::Unavailable)
            }
        };
        if request
            .reviewed_source
            .as_ref()
            .is_some_and(|(_, source)| source.authorization != authorization)
        {
            return Err(StorageError::conflict(
                "Historical archive task source changed after authorization",
            ));
        }
        if hot.as_ref().is_some_and(|primary| {
            let (start, end) = primary.interval();
            !request
                .selection
                .matches_interval(primary.identity(), start, end)
        }) {
            return Err(invalid("Captured input differs from selection"));
        }
        // Resolve retained coverage from the immutable request, never from a
        // possibly older hot version supplied by a logical restore.
        let mut candidates = catalog
            .versions
            .iter()
            .filter(|entry| request.selection.covers_descriptor(entry));
        let candidate = candidates.next();
        let ambiguous = candidates.next().is_some();
        let missing_primary = candidate.is_some_and(|entry| {
            hot.as_ref()
                .is_none_or(|primary| primary.identity() != entry.identity)
        });
        // A restored open primary can outlive its own retained closure even
        // when no descriptor covers the requested instant. That gap cannot
        // be filled by the older primary's payload.
        let (hot_descriptor, retained_overlap) = hot.as_ref().map_or((None, false), |primary| {
            let (start, end) = primary.interval();
            catalog.member_in_interval(primary.identity(), start, end)
        });
        let retained_closure_gap = hot_descriptor.is_some_and(|entry| {
            matches!(request.selection.point, HistoryArchivePoint::AsOf { at }
                if at < entry.valid_from || at >= entry.valid_to)
        });
        let verified = hot_descriptor
            .zip(hot.as_ref())
            .zip(authorization.as_ref())
            .and_then(|((descriptor, primary), facts)| match primary {
                CapturedPrimary::Full(row) => {
                    VerifiedPrimary::from_observation(row, descriptor, facts)
                }
                CapturedPrimary::Verified { proof }
                    if proof.matches(descriptor, &request.selection) =>
                {
                    Some(proof.clone())
                }
                CapturedPrimary::Verified { .. } => None,
            });
        let hot_content_changed = hot_descriptor.is_some() && verified.is_none();
        let archive = candidate
            .filter(|_| {
                !ambiguous && !missing_primary && !retained_closure_gap && !retained_overlap
            })
            .cloned();
        let coverage = if request.selection.family != StorageBackupHistorySection::CollectionHistory
        {
            HistoryArchiveCoverageState::Unsupported
        } else if source_coverage != HistoryArchiveCoverageState::Complete {
            source_coverage
        } else if ambiguous {
            HistoryArchiveCoverageState::Corrupt
        } else if missing_primary || retained_closure_gap || retained_overlap {
            HistoryArchiveCoverageState::Unavailable
        } else if hot_content_changed {
            HistoryArchiveCoverageState::Corrupt
        } else if archive
            .as_ref()
            .is_some_and(|entry| !entry.supported_format())
        {
            HistoryArchiveCoverageState::Unsupported
        } else if archive
            .as_ref()
            .is_some_and(|entry| !entry.dependencies.is_empty())
        {
            HistoryArchiveCoverageState::DependencyIncomplete
        } else {
            HistoryArchiveCoverageState::Complete
        };
        let prepare = coverage.allows_frame(request.read_group.is_some());
        let (hot, archive) = match (request.retained_read && prepare, archive, verified) {
            (true, Some(entry), Some(proof)) => {
                (Some(CapturedPrimary::Verified { proof }), Some(entry))
            }
            _ if matches!(hot, Some(CapturedPrimary::Verified { .. })) => (None, None),
            (_, entry, _) => (hot, entry),
        };
        Ok(Self {
            id: Uuid::new_v4(),
            task_id: None,
            receipt_scope: None,
            movement: None,
            principal: request.principal,
            selection: request.selection,
            generation: catalog.generation,
            fence: permit.fence(),
            runtime: owner.id(),
            captured_at: now,
            available_until,
            hot,
            authorization,
            archive,
            coverage,
            reserved_read_bytes: 0,
            read_budget_root: None,
            execution: None,
        })
    }
    /// Retain only bounded authorization facts, never the hot payload or location.
    pub fn staging_budget_error(&self) -> StorageError {
        StorageError::history_archive_capacity(self.read_evidence())
    }

    fn read_evidence(&self) -> HistoryArchiveBudgetEvidence {
        HistoryArchiveBudgetEvidence {
            read_group: self.read_budget_root.map(|id| HistoryArchiveReadGroup {
                existing_root: (id != self.id).then_some(id),
            }),
            principal: self.principal,
            selection: self.selection.clone(),
            generation: self.generation,
            fence: self.fence,
            runtime: self.runtime,
            captured_at: self.captured_at,
            available_until: self.available_until,
            authorization: self.authorization.clone(),
            execution: self.execution.clone(),
        }
    }
    pub const fn id(&self) -> Uuid {
        self.id
    }
    pub const fn principal(&self) -> PrincipalIdentity {
        self.principal
    }
    pub const fn selection(&self) -> &HistoryArchiveSelection {
        &self.selection
    }
    pub const fn generation(&self) -> HistoryArchiveCatalogGeneration {
        self.generation
    }
    pub const fn hot(&self) -> Option<&HistoryArchiveRow> {
        match &self.hot {
            Some(CapturedPrimary::Full(row)) => Some(row),
            _ => None,
        }
    }

    /// Whether the capture admits work on its own retained frame. Group
    /// membership allows a dependency-bearing frame to be verified, but it
    /// cannot establish complete coverage or authorize disclosure.
    pub fn can_read_retained(&self, now: DateTime<Utc>) -> bool {
        now < self.available_until && self.has_readable_frame()
    }

    fn has_readable_frame(&self) -> bool {
        self.archive.is_some() && self.coverage.allows_frame(self.read_budget_root.is_some())
    }

    /// Resolve a verified segment frame against the captured primary. Compare the
    /// raw payload before the row constructor normalizes timestamp spellings.
    /// A grouped frame with dependencies remains private until the service
    /// validates all required versions and rechecks the readers together.
    pub fn resolve_retained_row(
        &self,
        identity: StorageRecordIdentity,
        interval: Range<DateTime<Utc>>,
        dependencies: &[VersionIdentity],
        payload: Value,
    ) -> Result<HistoryArchiveRow, StorageError> {
        let descriptor = self
            .archive
            .as_ref()
            .ok_or_else(|| invalid("Missing pinned archive descriptor"))?;
        if !self.has_readable_frame()
            || !descriptor.matches_frame(&HistoryArchiveFrame::new(
                identity,
                interval,
                dependencies,
                &payload,
            ))?
        {
            return Err(invalid("Retained record differs from the pinned version"));
        }
        match &self.hot {
            Some(CapturedPrimary::Full(row))
                if row.identity == descriptor.identity
                    && row.valid_from == descriptor.valid_from
                    && row.valid_to == Some(descriptor.valid_to)
                    && payload == row.payload =>
            {
                Ok(row.clone())
            }
            Some(CapturedPrimary::Verified { proof }) => {
                let row = HistoryArchiveRow::new(
                    descriptor.identity,
                    descriptor.valid_from,
                    Some(descriptor.valid_to),
                    payload,
                )?;
                if proof.authorization.collection() != row.collection().id()
                    || proof.authorization.name() != row.collection().name()
                {
                    return Err(invalid(
                        "Retained authorization differs from the captured primary",
                    ));
                }
                Ok(row)
            }
            _ => Err(invalid("Pinned primary capture missing or inconsistent")),
        }
    }
    pub const fn authorization(&self) -> Option<&HistoryArchiveAuthorization> {
        self.authorization.as_ref()
    }
    pub const fn archive(&self) -> Option<&HistoryArchiveDescriptor> {
        self.archive.as_ref()
    }
    pub const fn available_until(&self) -> DateTime<Utc> {
        self.available_until
    }
    /// A root counts every debit, including its members. Member counters
    /// are included in that total and must not be added a second time.
    pub const fn reserved_read_bytes(&self) -> u64 {
        self.reserved_read_bytes
    }

    pub const fn read_budget_root(&self) -> Option<Uuid> {
        self.read_budget_root
    }

    /// Three discoveries (4 MiB each) and two reads of each pin must fit
    /// the original 64 MiB even if every reader loses its completion reply.
    pub const fn read_attempt_bytes(&self) -> usize {
        if self.read_budget_root.is_some() {
            8 * 1024 * 1024
        } else {
            HISTORY_ARCHIVE_READ_ATTEMPT_BYTES
        }
    }

    /// The adapter must hold both records through admission or debit and
    /// independently reject withdrawal and pending expiry of either source.
    pub fn validate_read_root(&self, root: &Self, now: DateTime<Utc>) -> Result<(), StorageError> {
        if self.read_budget_root != Some(root.id)
            || root.read_budget_root != Some(root.id)
            || self.principal != root.principal
            || self.fence != root.fence
            || self
                .execution
                .as_ref()
                .zip(root.execution.as_ref())
                .is_none_or(|(a, b)| a.history != b.history || a.generation != b.generation)
            || self.available_until > root.available_until
            || self.reserved_read_bytes > root.reserved_read_bytes
            || !self.can_read_retained(now)
            || !root.can_read_retained(now)
        {
            return Err(StorageError::unavailable(
                "Archive read budget is unavailable",
            ));
        }
        Ok(())
    }
    pub const fn captured_at(&self) -> DateTime<Utc> {
        self.captured_at
    }
    /// Adapter-owned clock observation may shorten exposure, never renew it.
    pub fn observe_expiry(mut self, now: DateTime<Utc>) -> Self {
        if now >= self.available_until {
            self.coverage = HistoryArchiveCoverageState::Expired;
        }
        self
    }
    pub fn coverage(&self, now: DateTime<Utc>) -> HistoryArchiveCoverageState {
        if now >= self.available_until {
            HistoryArchiveCoverageState::Expired
        } else {
            self.coverage
        }
    }
    fn validate(&self) -> Result<usize, StorageError> {
        if let Some(root) = self.read_budget_root
            && (root.is_nil()
                || self.execution.is_none()
                || self.task_id.is_some()
                || self.movement.is_some()
                || self.receipt_scope.is_some()
                || !matches!(self.hot, Some(CapturedPrimary::Verified { .. })))
        {
            return Err(invalid("Invalid grouped archive capture"));
        }
        if let Some(movement) = &self.movement {
            movement.validate_capture(self)?;
        }
        if let Some(scope) = self.receipt_scope
            && HistoryArchiveReceiptScope::from_capture(self, scope.collection())? != scope
        {
            return Err(invalid(
                "Archive receipt scope differs from its bound source",
            ));
        }
        if self
            .execution
            .as_ref()
            .is_some_and(|binding| !binding.valid_for(self.fence))
        {
            return Err(invalid("Invalid persisted archive execution binding"));
        }
        if self
            .authorization
            .as_ref()
            .is_some_and(|facts| facts.identity().resource() != self.selection.resource())
            || self.hot().is_some_and(|row| {
                self.authorization.as_ref().is_none_or(|facts| {
                    facts.identity() != row.identity()
                        || facts.collection() != row.collection().id()
                        || facts.name() != row.collection().name()
                })
            })
        {
            return Err(invalid(
                "Captured authorization facts differ from source identity",
            ));
        }
        if let Some(CapturedPrimary::Verified { proof }) = &self.hot
            && (self.authorization.as_ref() != Some(&proof.authorization)
                || self.selection.family() != StorageBackupHistorySection::CollectionHistory
                || self.archive.as_ref().is_none_or(|entry| {
                    !self
                        .coverage
                        .matches_verified_frame(entry, self.read_budget_root.is_some())
                        || !proof.matches(entry, &self.selection)
                }))
        {
            return Err(invalid(
                "Verified primary differs from the pinned archive capture",
            ));
        }
        if self.id.is_nil()
            || self.runtime.is_nil()
            || self.available_until <= self.captured_at
            || self.available_until > self.captured_at + Duration::hours(48)
            || self.reserved_read_bytes > HISTORY_ARCHIVE_READ_BYTES
            || self.hot().is_some_and(|row| !self.selection.matches(row))
            || self.archive.as_ref().is_some_and(|entry| {
                self.hot
                    .as_ref()
                    .is_none_or(|primary| primary.identity() != entry.identity())
            })
        {
            return Err(invalid("Invalid persisted archive capture"));
        }
        if self.coverage == HistoryArchiveCoverageState::Complete
            && (self.selection.family() != StorageBackupHistorySection::CollectionHistory
                || self.archive.as_ref().is_some_and(|entry| {
                    !entry.supported_format() || !entry.dependencies().is_empty()
                })
                || (self.hot.is_none()
                    && !matches!(self.selection.point(), HistoryArchivePoint::AsOf { .. })))
        {
            return Err(invalid(
                "Unsupported capture cannot claim complete coverage",
            ));
        }
        history_archive_encoded_size(self, HISTORY_ARCHIVE_CAPTURE_BYTES)
    }
    /// Trusted adapter initial preparation, before persistence. Reload never
    /// calls this to replace an old capture's binding with a fresh producer.
    pub fn bind_execution(
        mut self,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<Self, StorageError> {
        self.validate_access(self.principal, permit.application())?;
        let binding = permit.binding();
        if self.execution.as_ref().is_some_and(|old| old != &binding) {
            return Err(StorageError::unavailable(
                "Archive capture cannot change execution ownership",
            ));
        }
        self.execution = Some(binding);
        if let Err(error) = self.validate() {
            return Err(if error.kind() == crate::StorageErrorKind::InputTooLarge {
                self.staging_budget_error()
            } else {
                error
            });
        }
        Ok(self)
    }
    pub fn validate_execution(
        &self,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<(), StorageError> {
        self.validated_execution_size(permit).map(|_| ())
    }

    fn validated_execution_size(
        &self,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<usize, StorageError> {
        let size = self.validated_access_size(self.principal, permit.application())?;
        if self.execution.as_ref() != Some(&permit.binding())
            || self
                .movement
                .as_ref()
                .is_some_and(|decision| !decision.validates_worker(permit))
        {
            return Err(StorageError::unavailable(
                "Archive capture belongs to a different original producer",
            ));
        }
        Ok(size)
    }
    pub fn validate_access(
        &self,
        principal: PrincipalIdentity,
        permit: &StorageExecutionPermit,
    ) -> Result<(), StorageError> {
        self.validated_access_size(principal, permit).map(|_| ())
    }

    fn validated_access_size(
        &self,
        principal: PrincipalIdentity,
        permit: &StorageExecutionPermit,
    ) -> Result<usize, StorageError> {
        let size = self.validate()?;
        if self.principal != principal
            || self.fence != permit.fence()
            || permit
                .owner()
                .is_none_or(|owner| owner.id() != self.runtime)
        {
            return Err(StorageError::unavailable(
                "Archive capture owner or original application fence is unavailable",
            ));
        }
        Ok(size)
    }
    pub fn reserve(&mut self, bytes: u64, now: DateTime<Utc>) -> Result<(), StorageError> {
        if self.coverage == HistoryArchiveCoverageState::Expired || now >= self.available_until {
            return Err(StorageError::unavailable("Archive result expired"));
        }
        let total = self
            .reserved_read_bytes
            .checked_add(bytes)
            .filter(|&sum| sum <= HISTORY_ARCHIVE_READ_BYTES)
            .ok_or_else(|| {
                StorageError::input_too_large("Archive cumulative read work exhausted")
            })?;
        self.reserved_read_bytes = total;
        Ok(())
    }
}

mod pins;
pub use pins::{
    ArchiveInventoryFingerprint, ArchiveRewriteFingerprint, HistoryArchiveCopyCatalog,
    HistoryArchiveCopyHistory, HistoryArchiveDestinationUsage, HistoryArchiveRetrievalInventory,
    HistoryArchiveSourceRetirement,
};
mod catalog_window;
mod destination_review;
pub use destination_review::{ArchiveDestinationReference, HistoryArchiveDestinationReview};
mod migration_attempt;
mod migration_preview;
mod migration_publication;
pub use migration_attempt::{HistoryWarmMigrationAttempt, HistoryWarmMigrationAttemptRequest};
pub use migration_publication::HistoryWarmMigrationPublication;
mod migration_sources;
mod migration_task;
pub use migration_preview::{
    HistoryArchiveMigrationConfirmation, HistoryArchiveMigrationPlan,
    HistoryArchiveMigrationPreview, HistoryArchiveMigrationSelection,
};
pub use migration_sources::{HistoryWarmMigrationSources, HistoryWarmMigrationSubmission};
pub use migration_task::{
    CurrentWarmMigration, HistoryWarmMigrationOutput, HistoryWarmMigrationTask,
};
mod declared_copies;
pub use declared_copies::{
    DeclaredArchiveCopies, DeclaredArchiveCopy, DeclaredArchiveCopyFingerprint,
    DeclaredArchiveCopyKind,
};
mod rewrite_inventory;
pub use catalog_window::{
    ArchiveCatalogWindowConfirmation, ArchiveCatalogWindowFingerprint, HistoryArchiveCatalogWindow,
    HistoryArchiveCatalogWindowReview, HistoryArchiveWindowPlan,
};
pub use rewrite_inventory::{
    HistoryArchiveInventoryScan, HistoryArchiveRewriteInventory, HistoryArchiveRewriteTargets,
};
mod retrieval;
pub use retrieval::{
    HISTORY_ARCHIVE_READ_ATTEMPT_BYTES, HistoryArchiveDispatchReceipt,
    HistoryArchiveRetrievalAccess, HistoryArchiveRetrievalAdmission,
    HistoryArchiveRetrievalAttempt, HistoryArchiveRetrievalBlock,
    HistoryArchiveRetrievalObservation, HistoryArchiveRetrievalPlan, HistoryArchiveRetrievalPoll,
    HistoryArchiveRetrievalRequest, HistoryArchiveRetrievalSnapshot, HistoryArchiveRetrievalSource,
    HistoryArchiveRetrievalState,
};

#[async_trait]
pub trait HistoryArchiveStorage: Send + Sync {
    /// Recheck original frame identities, the reviewed catalog and effective policy in
    /// the admission transaction. Coalesce the same principal's active assignment.
    async fn submit_history_warm_migration_task(
        &self,
        request: HistoryWarmMigrationSubmission,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<crate::HistoryExpiryTaskAdmission, StorageError>;

    /// Reserve the original filesystem intent under the assigned task's current lease.
    /// The durable physical obligation survives ordinary task retention.
    async fn reserve_history_warm_migration_attempt(
        &self,
        request: HistoryWarmMigrationAttemptRequest,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryWarmMigrationAttempt, StorageError>;

    /// Transfer catalog authority and keep protected original locations and pending
    /// source cleanup together under the original task, policy and producer fences.
    async fn handoff_history_warm_migration(
        &self,
        publication: &HistoryWarmMigrationPublication,
    ) -> Result<HistoryArchiveCatalogGeneration, StorageError>;

    /// Look up the original task before consulting the mutable catalog. Return only
    /// the candidate identity needed to check visibility or complete receipt processing.
    async fn lookup_history_archive_submission(
        &self,
        key: &HistoryArchiveSubmissionKey,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchiveKeyResolution, StorageError>;

    /// Project only the historical collection identity and permission attributes before
    /// task admission. No queue entry, receipt, source pin or read reservation is created.
    async fn review_history_archive_task(
        &self,
        request: HistoryArchiveCaptureRequest,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchiveTaskReview, StorageError>;

    /// Return the leased task's settled publication once pre-handoff readers have drained.
    /// Verification of retained provider bytes takes place after this short read.
    async fn review_warm_archive_retirement(
        &self,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<Option<HistoryArchiveSettledPublication>, StorageError>;

    /// Revalidate the leased publication, retention authority and exact hot source,
    /// then atomically retire the source and retain its read projection and receipt.
    async fn retire_warm_archive_source(
        &self,
        readback: &HistoryWarmArchiveReadback,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<(), StorageError>;

    /// Resolve submission retries before creating any capture. Commit the new
    /// task, original source pin and its reservation in the same transaction.
    async fn admit_history_archive_task(
        &self,
        admission: HistoryArchiveTaskAdmission,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchiveTaskOutcome, StorageError>;

    /// Find the live, verified output by its stable task and submitting principal.
    async fn history_archive_task_result(
        &self,
        task: TaskIdentity,
        principal: PrincipalIdentity,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<Option<HistoryArchiveReadyResult>, StorageError>;

    /// Inspect, debit a read, or withdraw the principal’s subscription under a fresh reader.
    /// Serialize reads and idempotent withdrawal on the capture and retain shared physical work.
    async fn resume_history_archive_retrieval(
        &self,
        id: Uuid,
        principal: PrincipalIdentity,
        access: HistoryArchiveRetrievalAccess,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<Option<HistoryArchiveRetrievalSnapshot>, StorageError>;

    /// Lease one due physical observation under a current archive worker.
    async fn claim_history_archive_retrieval_poll(
        &self,
        destination: DestinationId,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<Option<HistoryArchiveRetrievalPoll>, StorageError>;

    /// Fence observations obtained before acknowledgement of the original provider dispatch.
    async fn confirm_history_archive_dispatch(
        &self,
        receipt: &HistoryArchiveDispatchReceipt,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<(), StorageError>;

    /// Commit exact-version metadata only while this worker still owns the lease.
    async fn record_history_archive_retrieval_observation(
        &self,
        poll: &HistoryArchiveRetrievalPoll,
        observation: HistoryArchiveRetrievalObservation,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<(), StorageError>;

    /// Detach every consumer of this capture and fence subsequent attachments.
    /// Physical attempts and bytes survive until provider reconciliation.
    async fn withdraw_history_archive_retrieval(
        &self,
        capture: Uuid,
        principal: PrincipalIdentity,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<(), StorageError>;

    /// Reserve a provider block once across live, independently admitted captures.
    async fn reserve_history_archive_retrieval(
        &self,
        request: &HistoryArchiveRetrievalRequest,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchiveRetrievalAdmission, StorageError>;

    /// Observe one exact version in a single operator snapshot under the application fence.
    /// Include its catalog, pins (also readers of other versions sharing a location),
    /// displacements, pending claims, retained provider attempts, derived result copies,
    /// source retirement and erasable authorization, and the settled handoff with the
    /// greatest (committed catalog generation, publication UUID).
    async fn history_archive_copy_history(
        &self,
        target: StorageRecordIdentity,
        fence: ApplicationFence,
    ) -> Result<HistoryArchiveCopyHistory, StorageError>;

    /// Observe durable references across all resources in one fenced operator snapshot.
    async fn review_history_archive_destination(
        &self,
        destination: DestinationId,
        fence: ApplicationFence,
    ) -> Result<HistoryArchiveDestinationReview, StorageError>;

    /// Enumerate exact closed versions intersecting a half-open interval in one
    /// resource's current archive catalog, in a fenced operator snapshot.
    async fn review_history_archive_catalog_window(
        &self,
        window: HistoryArchiveCatalogWindow,
        fence: ApplicationFence,
    ) -> Result<HistoryArchiveCatalogWindowReview, StorageError>;
    /// Observe every requested version and its pending claims in one operator snapshot.
    /// Release the snapshot before artifact I/O. Rewrite admission requires settled observations.
    async fn history_archive_rewrite_inventory(
        &self,
        targets: &HistoryArchiveRewriteTargets,
        fence: ApplicationFence,
    ) -> Result<HistoryArchiveRewriteInventory, StorageError>;
    /// Inspect a catalog-committed handoff or its durable completion under offline isolation.
    async fn load_history_archive_handoff(
        &self,
        request: &HistoryArchiveCleanupRequest,
    ) -> Result<HistoryArchiveHandoffStatus, StorageError>;
    /// Preserve the committed receipt and release transient ownership after published readback.
    async fn settle_history_archive_handoff(
        &self,
        settlement: HistoryArchiveHandoffSettlement,
    ) -> Result<(), StorageError>;
    /// Confirm the live producer's published receipt and atomically release its original claim.
    async fn complete_history_archive_handoff(
        &self,
        completion: &HistoryArchiveLiveHandoff,
    ) -> Result<(), StorageError>;
    /// Offline control transaction under exclusive process isolation.
    async fn load_history_archive_cleanup(
        &self,
        request: &HistoryArchiveCleanupRequest,
    ) -> Result<HistoryArchiveCleanupClaim, StorageError>;
    /// Re-read the exact pinned obligation under the original recovery fence and
    /// atomically release its claim, child, parent and capture pin.
    async fn settle_history_archive_cleanup(
        &self,
        settlement: HistoryArchiveCleanupSettlement,
    ) -> Result<(), StorageError>;
    /// Record the verified manifest digest once on the original live claim.
    /// Exact retries must still validate ownership, deadline and catalog generation.
    async fn checkpoint_verified_history_archive(
        &self,
        checkpoint: HistoryArchiveVerifiedCheckpoint<'_>,
    ) -> Result<(), StorageError>;
    /// Publish one verified owned copy and record the resulting catalog generation on its
    /// original claim in the same transaction. The source and reservation remain retained.
    async fn handoff_history_archive(
        &self,
        handoff: HistoryArchiveCatalogHandoff<'_>,
    ) -> Result<HistoryArchiveCatalog, StorageError>;
    async fn claim_history_archive_publication(
        &self,
        request: HistoryArchivePublicationRequest,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchivePublicationClaim, StorageError>;

    async fn history_archive_catalog(
        &self,
        resource: ResourceIdentity,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchiveCatalog, StorageError>;
    async fn publish_history_archive(
        &self,
        expected: HistoryArchiveCatalogGeneration,
        descriptors: Vec<HistoryArchiveDescriptor>,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchiveCatalog, StorageError>;
    async fn capture_history_archive(
        &self,
        request: HistoryArchiveCaptureRequest,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchiveCapture, StorageError>;
    /// Capture the known part of a window in order. Stop at the first
    /// refusal and preserve its evidence separately from the saved prefix.
    /// Adapters may share a catalog lock within this bounded operation.
    async fn capture_history_archive_timeline_batch(
        &self,
        batch: HistoryArchiveTimelineBatch<'_>,
    ) -> Result<HistoryArchiveTimelineAdmissions, StorageError> {
        let mut pins = Vec::with_capacity(batch.requests().len());
        for request in batch.requests() {
            match self
                .capture_history_archive(request.clone(), batch.permit())
                .await
            {
                Ok(pin) => pins.push(pin),
                Err(error) => return batch.refused(pins, error),
            }
        }
        batch.complete(pins)
    }
    async fn history_archive_capture(
        &self,
        id: Uuid,
        principal: PrincipalIdentity,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<Option<HistoryArchiveCapture>, StorageError>;
    /// Recheck all prepared readers and live authorization facts in one
    /// snapshot. The caller installs the leaf scope after checking every pin
    /// against its original ambient context. Never charge read work here.
    async fn validate_history_archive_path(
        &self,
        check: &HistoryArchivePathCheck,
    ) -> Result<(), StorageError>;
    /// Recheck the principal, collection, grants and catalog generation in
    /// one snapshot before disclosing a refusal, even without a saved pin.
    /// Adapters without this check must keep capacity private.
    async fn validate_history_archive_refusal(
        &self,
        _check: &HistoryArchiveRefusalCheck<'_>,
    ) -> Result<(), StorageError> {
        Err(StorageError::unavailable("History request unavailable"))
    }
    /// Recheck the principal, collection, applicable grants, entire catalog
    /// and all direct captures together. This decision never debits a reader
    /// or returns history. No policy or provider call may hold the snapshot.
    async fn validate_history_archive_timeline(
        &self,
        check: &HistoryArchiveTimelineCheck<'_>,
    ) -> Result<(), StorageError>;
    /// Enroll the entire prepared projection exactly once under its original
    /// reader. Reclaim each charged fragment with its corresponding source.
    async fn stage_history_archive_timeline(
        &self,
        stage: &HistoryArchiveTimelineStage<'_>,
    ) -> Result<(), StorageError>;
    /// Recover private inputs for an original principal under a new reader.
    /// No disclosure is authorized until the caller rechecks every name and pin.
    async fn load_history_archive_timeline(
        &self,
        id: Uuid,
        principal: PrincipalIdentity,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<Option<HistoryArchiveTimelineSnapshot>, StorageError>;
    async fn reserve_history_archive_read(
        &self,
        id: Uuid,
        principal: PrincipalIdentity,
        bytes: u64,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchiveCapture, StorageError>;
}

#[cfg(test)]
mod tests;

mod primary_observation;
pub use primary_observation::HistoryArchiveObservedPrimary;

mod execution;
mod path;
mod timeline;
pub use execution::{
    HistoryArchiveExecutionOwner, HistoryArchiveExecutionPermit, HistoryArchiveExecutionSettlement,
};
pub use path::{HistoryArchivePathCheck, HistoryArchivePathPin};
pub use timeline::{
    HistoryArchiveRefusalCheck, HistoryArchiveTimelineAdmissions, HistoryArchiveTimelineBatch,
    HistoryArchiveTimelineCheck, HistoryArchiveTimelineFragments, HistoryArchiveTimelineSnapshot,
    HistoryArchiveTimelineSources, HistoryArchiveTimelineStage,
};

mod publication;
pub use publication::{
    HISTORY_ARCHIVE_PUBLICATION_BYTES, HISTORY_ARCHIVE_PUBLICATION_MANIFEST_BYTES,
    HistoryArchiveCatalogHandoff, HistoryArchiveLiveHandoff, HistoryArchivePublicationClaim,
    HistoryArchivePublicationManifest, HistoryArchiveVerifiedCheckpoint,
};

mod artifact_intent;
mod audit;
pub use artifact_intent::{HistoryArchiveEncodedArtifactIntent, HistoryArchivePublicationRequest};
pub use audit::{
    HistoryArchiveMovementPolicy, HistoryArchiveMovementTransition, HistoryArchiveRequestEvent,
    HistoryArchiveResultWindow,
};

mod cleanup;
pub use cleanup::*;

mod movement;
pub use movement::HistoryWarmArchiveTask;
mod movement_admission;
pub use movement_admission::{HistoryLifecycleQueuePayload, HistoryWarmArchiveSubmission};
mod retirement;
pub use retirement::{
    HistoryArchiveMigratedCustody, HistoryArchiveRetiredPrimary, HistoryArchiveRetiredSource,
    HistoryArchiveSourceReceipt, HistoryWarmArchiveReadback,
};

mod receipt;
pub use receipt::HistoryArchiveReceiptScope;

mod result;
pub use result::{
    HistoryArchiveReadOutcome, HistoryArchiveReadWindow, HistoryArchiveReadyResult,
    HistoryArchiveTaskResultPublication,
};

mod task;
pub use task::{
    HistoryArchiveKeyResolution, HistoryArchiveKeySource, HistoryArchiveReceiptReview,
    HistoryArchiveSubmissionKey, HistoryArchiveTaskAdmission, HistoryArchiveTaskOutcome,
    HistoryArchiveTaskQuery, HistoryArchiveTaskReview,
};
