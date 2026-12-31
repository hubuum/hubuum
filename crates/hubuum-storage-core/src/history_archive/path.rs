//! Bounded inputs to the final collection path check. No payloads, storage
//! connections or serialized execution capabilities cross this boundary.
use super::*;
use crate::{
    StorageAuthorizationGroupMembershipQuery, StorageAuthorizationPrincipal, StorageExecutionScope,
};

fn unavailable() -> StorageError {
    StorageError::unavailable("Archive path is unavailable")
}

/// Immutable evidence from one prepared reader. Concurrent readers can spend
/// more of the allowance without changing the selection or its ownership.
pub struct HistoryArchivePathPin {
    id: Uuid,
    facts: HistoryArchiveBudgetEvidence,
    descriptor: HistoryArchiveDescriptor,
    current_name: String,
    permit: HistoryArchiveExecutionPermit,
    window: Option<HistoryArchiveReadWindow>,
}

impl HistoryArchivePathPin {
    pub fn new(
        capture: &HistoryArchiveCapture,
        current_name: String,
        permit: HistoryArchiveExecutionPermit,
        window: Option<HistoryArchiveReadWindow>,
    ) -> Result<Self, StorageError> {
        let epoch = permit.producer().parent().epoch();
        if capture.read_budget_root.is_none()
            || capture.fence != permit.application().fence()
            || capture.execution.as_ref().is_none_or(|original| {
                original.history != epoch.history() || original.generation != epoch.generation()
            })
            || current_name.is_empty()
        {
            return Err(unavailable());
        }
        match window {
            None => capture.validate_execution(&permit)?,
            Some(HistoryArchiveReadWindow::Retrieved(until))
                if until <= capture.available_until => {}
            Some(_) => return Err(unavailable()),
        }
        Ok(Self {
            id: capture.id,
            facts: capture.read_evidence(),
            descriptor: capture.archive.clone().ok_or_else(unavailable)?,
            current_name,
            permit,
            window,
        })
    }

    pub const fn id(&self) -> Uuid {
        self.id
    }
    pub fn collection(&self) -> CollectionId {
        self.historical().collection()
    }
    pub const fn resource(&self) -> ResourceIdentity {
        self.facts.selection.resource()
    }
    pub fn current_name(&self) -> &str {
        &self.current_name
    }
    pub fn historical(&self) -> &HistoryArchiveAuthorization {
        self.facts
            .authorization
            .as_ref()
            .expect("grouped capture authorization")
    }
    pub fn permit(&self) -> &HistoryArchiveExecutionPermit {
        &self.permit
    }
    pub const fn window(&self) -> Option<HistoryArchiveReadWindow> {
        self.window
    }

    fn validate_time(&self, now: DateTime<Utc>) -> Result<(), StorageError> {
        self.permit.validate_scope(self.permit.execution_scope())?;
        if now >= self.facts.available_until
            || self.window.is_some_and(|window| now >= window.until())
            || self
                .permit
                .execution_deadline()
                .is_some_and(|deadline| now >= deadline)
        {
            return Err(unavailable());
        }
        Ok(())
    }

    /// Validate the actual source and subscription from the same adapter
    /// snapshot. Only a direct reader with no subscription can pass None.
    pub fn validate(
        &self,
        capture: &HistoryArchiveCapture,
        subscription: Option<&HistoryArchiveRetrievalSnapshot>,
        now: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        self.validate_time(now)?;
        if self.id != capture.id
            || self.facts != capture.read_evidence()
            || capture.archive.as_ref() != Some(&self.descriptor)
            || capture.coverage(now) != HistoryArchiveCoverageState::Complete
        {
            return Err(unavailable());
        }
        match (self.window, subscription) {
            (None, None) => capture.validate_execution(&self.permit),
            (Some(window), Some(observed))
                if window.permits(observed, now) && observed.capture() == capture =>
            {
                Ok(())
            }
            _ => Err(unavailable()),
        }
    }
}

/// A single leaf and its prepared readers. An adapter must check the live
/// subject, group membership, collection identities, names, root boundary
/// and all reader states together. Local policy also requires either current
/// admin membership or current read grants covering every collection.
pub struct HistoryArchivePathCheck {
    pins: Vec<HistoryArchivePathPin>,
    principal: StorageAuthorizationPrincipal,
    local_admin: Option<StorageAuthorizationGroupMembershipQuery>,
    boundary: CollectionId,
    boundary_resource: ResourceIdentity,
}

impl HistoryArchivePathCheck {
    /// Even without discovery at most eight 8 MiB attempts fit in 64 MiB.
    pub const MAX_PINS: usize = 8;

    pub fn new(
        pins: Vec<HistoryArchivePathPin>,
        principal: StorageAuthorizationPrincipal,
        local_admin: Option<StorageAuthorizationGroupMembershipQuery>,
        boundary: CollectionId,
        boundary_resource: ResourceIdentity,
        ambient: &StorageExecutionScope,
    ) -> Result<Self, StorageError> {
        let leaf = pins.first().ok_or_else(unavailable)?;
        if pins.len() > Self::MAX_PINS
            || local_admin
                .as_ref()
                .is_some_and(|query| query.principal_id() != principal.principal_id())
        {
            return Err(unavailable());
        }
        let epoch = leaf.permit.producer().parent().epoch();
        // The adapter enters the snapshot under the leaf's request slot.
        // No sibling can borrow it, even when the ambient scope is empty.
        let request = leaf.permit.execution_scope().api_request_override();
        for (index, pin) in pins.iter().enumerate() {
            // Sibling owners cannot be nested. Check each one against the
            // same caller before installing the first execution scope.
            pin.permit
                .validate_scope(&pin.permit.reenter_scope(ambient)?)?;
            let current = pin.permit.producer().parent().epoch();
            let group = pin.facts.read_group.ok_or_else(unavailable)?;
            if group.existing_root != (index != 0).then_some(leaf.id)
                || pin.facts.principal != leaf.facts.principal
                || pin.permit.application() != leaf.permit.application()
                || pin.permit.execution_scope().api_request_override() != request
                || pin.facts.available_until > leaf.facts.available_until
                || current.history() != epoch.history()
                || current.generation() != epoch.generation()
                || pins[..index].iter().any(|earlier| earlier.id == pin.id)
            {
                return Err(unavailable());
            }
        }
        Ok(Self {
            pins,
            principal,
            local_admin,
            boundary,
            boundary_resource,
        })
    }

    pub fn permit(&self) -> &HistoryArchiveExecutionPermit {
        self.pins[0].permit()
    }
    pub fn pins(&self) -> &[HistoryArchivePathPin] {
        &self.pins
    }
    pub fn actor(&self) -> PrincipalIdentity {
        self.pins[0].facts.principal
    }
    pub fn principal(&self) -> &StorageAuthorizationPrincipal {
        &self.principal
    }
    pub fn local_admin(&self) -> Option<&StorageAuthorizationGroupMembershipQuery> {
        self.local_admin.as_ref()
    }
    pub const fn boundary(&self) -> CollectionId {
        self.boundary
    }
    pub const fn boundary_resource(&self) -> ResourceIdentity {
        self.boundary_resource
    }

    /// Check the shortest source, subscription or execution deadline at
    /// one instant, including the time spent loading all other members.
    pub fn validate_time(&self, now: DateTime<Utc>) -> Result<(), StorageError> {
        self.pins.iter().try_for_each(|pin| pin.validate_time(now))
    }
}
