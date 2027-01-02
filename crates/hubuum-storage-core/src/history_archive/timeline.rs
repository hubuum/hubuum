//! Final authorization evidence for a collection timeline. The caller still
//! owns the immutable inputs and proves coverage separately.
mod admission;
mod checkpoint;
use super::*;
use crate::{StorageAuthorizationGroupMembershipQuery, StorageAuthorizationPrincipal};
pub use admission::{
    HistoryArchiveRefusalCheck, HistoryArchiveTimelineAdmissions, HistoryArchiveTimelineBatch,
};
pub use checkpoint::{
    HistoryArchiveTimelineFragments, HistoryArchiveTimelineSnapshot, HistoryArchiveTimelineSources,
    HistoryArchiveTimelineStage,
};

/// One bounded set of independent captures under one original reader. Borrow
/// the catalog and rows so a page check never duplicates a window of payloads.
pub struct HistoryArchiveTimelineCheck<'a> {
    pins: Vec<&'a HistoryArchiveCapture>,
    catalog: &'a HistoryArchiveCatalog,
    principal: StorageAuthorizationPrincipal,
    local_admin: Option<StorageAuthorizationGroupMembershipQuery>,
    collection: CollectionId,
    current_name: String,
    permit: &'a HistoryArchiveExecutionPermit,
    until: DateTime<Utc>,
    checkpoint: Option<Uuid>,
}

impl<'a> HistoryArchiveTimelineCheck<'a> {
    /// Supply the exact subject, group set and live name evaluated by policy.
    /// A local policy must also supply its administrator membership query.
    pub fn new(
        pins: Vec<&'a HistoryArchiveCapture>,
        catalog: &'a HistoryArchiveCatalog,
        principal: StorageAuthorizationPrincipal,
        local_admin: Option<StorageAuthorizationGroupMembershipQuery>,
        collection: CollectionId,
        current_name: String,
        permit: &'a HistoryArchiveExecutionPermit,
    ) -> Result<Self, StorageError> {
        let unavailable = || StorageError::not_found("History request unavailable");
        let first = pins.first().ok_or_else(unavailable)?;
        if pins.len() > HISTORY_ARCHIVE_BATCH_ROWS {
            return Err(StorageError::input_too_large("Too many timeline captures"));
        }
        if current_name.is_empty()
            || local_admin
                .as_ref()
                .is_some_and(|query| query.principal_id() != principal.principal_id())
        {
            return Err(unavailable());
        }
        let mut remaining = HISTORY_ARCHIVE_READ_BYTES as usize
            - history_archive_encoded_size(catalog, HISTORY_ARCHIVE_CATALOG_BYTES)?;
        let mut ids = BTreeSet::new();
        let mut until = permit.execution_deadline().unwrap_or(first.available_until);
        for capture in &pins {
            if !ids.insert(capture.id)
                || capture.principal != first.principal
                || capture.selection.family != StorageBackupHistorySection::CollectionHistory
                || capture.selection.resource != catalog.resource
                || capture.generation != catalog.generation
                || capture
                    .authorization()
                    .is_some_and(|facts| facts.collection() != collection)
                || capture.read_budget_root.is_some()
                || capture.movement.is_some()
                || capture.receipt_scope.is_some()
                || capture.task_id.is_some()
                || capture.coverage == HistoryArchiveCoverageState::Expired
            {
                return Err(unavailable());
            }
            remaining = remaining
                .checked_sub(capture.validated_execution_size(permit)?)
                .ok_or_else(|| StorageError::input_too_large("Timeline capture budget exceeded"))?;
            until = until.min(capture.available_until);
        }
        Ok(Self {
            pins,
            catalog,
            principal,
            local_admin,
            collection,
            current_name,
            permit,
            until,
            checkpoint: None,
        })
    }

    /// A resumed reader must still prove every member's registered ordinal.
    pub const fn checkpoint(&self) -> Option<Uuid> {
        self.checkpoint
    }

    pub fn pins(&self) -> &[&HistoryArchiveCapture] {
        &self.pins
    }
    pub fn actor(&self) -> PrincipalIdentity {
        self.pins[0].principal
    }
    pub fn principal(&self) -> &StorageAuthorizationPrincipal {
        &self.principal
    }
    pub fn local_admin(&self) -> Option<&StorageAuthorizationGroupMembershipQuery> {
        self.local_admin.as_ref()
    }
    pub const fn collection(&self) -> CollectionId {
        self.collection
    }
    pub fn current_name(&self) -> &str {
        &self.current_name
    }
    pub const fn resource(&self) -> ResourceIdentity {
        self.catalog.resource
    }
    pub const fn catalog(&self) -> &HistoryArchiveCatalog {
        self.catalog
    }
    pub const fn permit(&self) -> &HistoryArchiveExecutionPermit {
        self.permit
    }

    /// Sample the adapter clock after checking the last member. No access
    /// extends a capture or its execution deadline.
    pub fn validate_time(&self, now: DateTime<Utc>) -> Result<(), StorageError> {
        self.permit.validate_scope(self.permit.execution_scope())?;
        if now >= self.until {
            return Err(StorageError::not_found("History request unavailable"));
        }
        Ok(())
    }
}
