//! A private checkpoint is part of the existing bounded capture store. Hot
//! rows stay on their original pins. Only a selected, verified retained row
//! needs additional bytes, charged to that same version until reclamation.
use super::*;
use hubuum_domain::canonical_json_sha256;

const HEADER_BYTES: usize = 256 * 1024;

fn changed() -> StorageError {
    StorageError::conflict("Archive timeline changed. Request a new window")
}

fn oversized() -> StorageError {
    StorageError::input_too_large("Archive timeline checkpoint exceeds its budget")
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    id: Uuid,
    collection: CollectionId,
    selected: Vec<bool>,
    metadata: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields, tag = "format")]
enum Header {
    V1 {
        manifest: Manifest,
        digest: [u8; 32],
    },
}

// Database JSON can reorder object keys. Hash one canonical input at a time
// to keep both the live and restored orderings independent of that detail.
fn commitment(
    manifest: &Manifest,
    catalog: &HistoryArchiveCatalog,
    pins: &[&HistoryArchiveCapture],
    rows: &[Option<Vec<u8>>],
) -> Result<[u8; 32], StorageError> {
    fn canonical(value: &impl Serialize) -> Result<String, StorageError> {
        canonical_json_sha256(&serde_json::to_value(value).map_err(|_| changed())?)
            .map_err(|_| changed())
    }
    let mut digest = Sha256::new();
    digest.update(b"hubuum/collection-timeline/v1\0");
    digest.update(canonical(manifest)?);
    digest.update(canonical(catalog)?);
    for (pin, row) in pins.iter().zip(rows) {
        digest.update(canonical(pin)?);
        let bytes = row.as_deref().unwrap_or_default();
        digest.update((bytes.len() as u64).to_be_bytes());
        digest.update(bytes);
    }
    Ok(digest.finalize().into())
}

fn check_result_row(
    pin: &HistoryArchiveCapture,
    row: &HistoryArchiveRow,
) -> Result<(), StorageError> {
    if pin.coverage != HistoryArchiveCoverageState::Complete
        || pin.authorization().is_none_or(|auth| {
            auth.identity() != row.identity()
                || auth.collection() != row.collection().id()
                || auth.name() != row.collection().name()
        })
    {
        return Err(changed());
    }
    if let Some(descriptor) = pin.archive() {
        if pin.reserved_read_bytes() < pin.read_attempt_bytes() as u64
            || !descriptor.matches_row(row)?
        {
            return Err(changed());
        }
    } else if pin.hot() != Some(row) {
        return Err(changed());
    }
    Ok(())
}

/// All-or-nothing staging under the original execution. The ordinal of an
/// omitted row is still present, so a filtered pin cannot disappear on replay.
pub struct HistoryArchiveTimelineStage<'a> {
    check: HistoryArchiveTimelineCheck<'a>,
    id: Uuid,
    header: Vec<u8>,
    rows: Vec<Option<Vec<u8>>>,
}

impl<'a> HistoryArchiveTimelineStage<'a> {
    pub fn new(
        check: HistoryArchiveTimelineCheck<'a>,
        id: Uuid,
        metadata: Vec<u8>,
        rows: Vec<Option<&HistoryArchiveRow>>,
    ) -> Result<Self, StorageError> {
        if id.is_nil() || check.checkpoint().is_some() || rows.len() != check.pins.len() {
            return Err(changed());
        }
        if metadata.is_empty() || metadata.len() > HEADER_BYTES {
            return Err(oversized());
        }
        let manifest = Manifest {
            id,
            collection: check.collection,
            selected: rows.iter().map(Option::is_some).collect(),
            metadata: String::from_utf8(metadata).map_err(|_| changed())?,
        };
        let mut encoded = Vec::with_capacity(rows.len());
        let mut remaining = HISTORY_ARCHIVE_BATCH_BYTES;
        for (&pin, row) in check.pins.iter().zip(rows) {
            let Some(row) = row else {
                encoded.push(None);
                continue;
            };
            check_result_row(pin, row)?;
            if pin.hot().is_some() {
                remaining = remaining
                    .checked_sub(history_archive_encoded_size(
                        row,
                        HISTORY_ARCHIVE_ROW_BYTES,
                    )?)
                    .ok_or_else(oversized)?;
                encoded.push(None);
            } else {
                let bytes = history_archive_encoded_bytes(row, HISTORY_ARCHIVE_ROW_BYTES)?;
                remaining = remaining.checked_sub(bytes.len()).ok_or_else(oversized)?;
                encoded.push(Some(bytes));
            }
        }
        let digest = commitment(&manifest, check.catalog, &check.pins, &encoded)?;
        let header = history_archive_encoded_bytes(
            &Header::V1 { manifest, digest },
            remaining.min(HEADER_BYTES),
        )?;
        Ok(Self {
            check,
            id,
            header,
            rows: encoded,
        })
    }

    pub const fn check(&self) -> &HistoryArchiveTimelineCheck<'a> {
        &self.check
    }
    pub const fn id(&self) -> Uuid {
        self.id
    }
    pub fn header(&self) -> &[u8] {
        &self.header
    }
    pub fn rows(&self) -> &[Option<Vec<u8>>] {
        &self.rows
    }
    /// Includes the fixed membership charge and the header on ordinal zero.
    pub fn member_bytes(&self, ordinal: usize) -> usize {
        32 + self.rows[ordinal].as_ref().map_or(0, Vec::len)
            + if ordinal == 0 { self.header.len() } else { 0 }
    }
}

/// The only source of a resumed page check. Captures and their original
/// execution bindings are immutable, including the exact read debits.
pub struct HistoryArchiveTimelineSources {
    id: Uuid,
    collection: CollectionId,
    catalog: HistoryArchiveCatalog,
    pins: Vec<HistoryArchiveCapture>,
    until: DateTime<Utc>,
}

impl HistoryArchiveTimelineSources {
    pub const fn collection(&self) -> CollectionId {
        self.collection
    }
    pub fn pins(&self) -> &[HistoryArchiveCapture] {
        &self.pins
    }
    pub const fn catalog(&self) -> &HistoryArchiveCatalog {
        &self.catalog
    }
    pub const fn available_until(&self) -> DateTime<Utc> {
        self.until
    }
    /// Build a new access decision without granting the new runtime permission
    /// to reserve, mutate or replace any direct capture.
    pub fn check<'a>(
        &'a self,
        principal: StorageAuthorizationPrincipal,
        local_admin: Option<StorageAuthorizationGroupMembershipQuery>,
        current_name: String,
        permit: &'a HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchiveTimelineCheck<'a>, StorageError> {
        self.validate_epoch(permit)?;
        if current_name.is_empty()
            || local_admin
                .as_ref()
                .is_some_and(|query| query.principal_id() != principal.principal_id())
        {
            return Err(changed());
        }
        Ok(HistoryArchiveTimelineCheck {
            pins: self.pins.iter().collect(),
            catalog: &self.catalog,
            principal,
            local_admin,
            collection: self.collection,
            current_name,
            permit,
            until: permit
                .execution_deadline()
                .map_or(self.until, |end| end.min(self.until)),
            checkpoint: Some(self.id),
        })
    }

    fn validate_epoch(&self, permit: &HistoryArchiveExecutionPermit) -> Result<(), StorageError> {
        let original = &self.pins[0];
        let epoch = permit.producer().parent().epoch();
        if original.fence != permit.application().fence()
            || original.execution.as_ref().is_none_or(|binding| {
                binding.history != epoch.history() || binding.generation != epoch.generation()
            })
        {
            return Err(changed());
        }
        Ok(())
    }
}

/// A protected result loaded by a complete adapter. It is still private to
/// the service until a fresh policy decision and a joint storage check.
pub struct HistoryArchiveTimelineSnapshot {
    sources: HistoryArchiveTimelineSources,
    metadata: Vec<u8>,
    rows: Vec<HistoryArchiveRow>,
}

/// Bounded serialized fragments supplied by an adapter in capture order.
/// The manifest distinguishes absent output from a reference to a hot row.
pub struct HistoryArchiveTimelineFragments {
    header: Vec<u8>,
    rows: Vec<Option<Vec<u8>>>,
}

impl HistoryArchiveTimelineFragments {
    pub fn new(header: Vec<u8>, rows: Vec<Option<Vec<u8>>>) -> Result<Self, StorageError> {
        if header.is_empty()
            || header.len() > HEADER_BYTES
            || rows.is_empty()
            || rows.len() > HISTORY_ARCHIVE_BATCH_ROWS
        {
            return Err(changed());
        }
        let mut remaining = HISTORY_ARCHIVE_BATCH_BYTES - header.len();
        for row in rows.iter().flatten() {
            if row.is_empty() || row.len() > HISTORY_ARCHIVE_ROW_BYTES {
                return Err(oversized());
            }
            remaining = remaining.checked_sub(row.len()).ok_or_else(oversized)?;
        }
        Ok(Self { header, rows })
    }

    /// Called after the adapter has checked membership, actor and liveness in
    /// ordinal order under the current execution's consistent snapshot.
    pub fn restore(
        self,
        id: Uuid,
        principal: PrincipalIdentity,
        catalog: HistoryArchiveCatalog,
        pins: Vec<HistoryArchiveCapture>,
        permit: &HistoryArchiveExecutionPermit,
        now: DateTime<Utc>,
    ) -> Result<HistoryArchiveTimelineSnapshot, StorageError> {
        let Self { header, rows } = self;
        if id.is_nil() || pins.len() != rows.len() {
            return Err(changed());
        }
        let Header::V1 { manifest, digest } =
            serde_json::from_slice(&header).map_err(|_| changed())?;
        if manifest.id != id || manifest.selected.len() != pins.len() {
            return Err(changed());
        }
        let mut input = HISTORY_ARCHIVE_READ_BYTES as usize
            - history_archive_encoded_size(&catalog, HISTORY_ARCHIVE_CATALOG_BYTES)?;
        let mut result = HISTORY_ARCHIVE_BATCH_BYTES - header.len();
        let first = &pins[0];
        let mut until = first.available_until;
        let mut ids = BTreeSet::new();
        let mut output = Vec::new();
        for ((pin, bytes), &selected) in pins.iter().zip(&rows).zip(&manifest.selected) {
            if !ids.insert(pin.id)
                || pin.principal != principal
                || pin.fence != first.fence
                || pin.execution != first.execution
                || pin.runtime != first.runtime
                || pin.selection.resource != catalog.resource()
                || pin.selection.family != StorageBackupHistorySection::CollectionHistory
                || pin.generation != catalog.generation()
                || pin.task_id.is_some()
                || pin.receipt_scope.is_some()
                || pin.movement.is_some()
                || pin.read_budget_root.is_some()
                || pin
                    .authorization()
                    .is_some_and(|auth| auth.collection() != manifest.collection)
                || pin.coverage(now) == HistoryArchiveCoverageState::Expired
            {
                return Err(changed());
            }
            until = until.min(pin.available_until);
            input = input.checked_sub(pin.validate()?).ok_or_else(oversized)?;
            let row = match (selected, pin.hot(), bytes) {
                (false, _, None) => continue,
                (true, Some(hot), None) => {
                    result = result
                        .checked_sub(history_archive_encoded_size(
                            hot,
                            HISTORY_ARCHIVE_ROW_BYTES,
                        )?)
                        .ok_or_else(oversized)?;
                    hot.clone()
                }
                (true, None, Some(bytes)) if bytes.len() <= HISTORY_ARCHIVE_ROW_BYTES => {
                    result = result.checked_sub(bytes.len()).ok_or_else(oversized)?;
                    serde_json::from_slice(bytes).map_err(|_| changed())?
                }
                _ => return Err(changed()),
            };
            check_result_row(pin, &row)?;
            output.push(row);
        }
        if commitment(&manifest, &catalog, &pins.iter().collect::<Vec<_>>(), &rows)? != digest {
            return Err(changed());
        }
        let sources = HistoryArchiveTimelineSources {
            id,
            collection: manifest.collection,
            catalog,
            pins,
            until,
        };
        sources.validate_epoch(permit)?;
        permit.validate_scope(permit.execution_scope())?;
        if permit.execution_deadline().is_some_and(|end| now >= end) {
            return Err(changed());
        }
        Ok(HistoryArchiveTimelineSnapshot {
            sources,
            metadata: manifest.metadata.into_bytes(),
            rows: output,
        })
    }
}

impl HistoryArchiveTimelineSnapshot {
    pub fn into_parts(
        self,
    ) -> (
        HistoryArchiveTimelineSources,
        Vec<u8>,
        Vec<HistoryArchiveRow>,
    ) {
        (self.sources, self.metadata, self.rows)
    }
}
