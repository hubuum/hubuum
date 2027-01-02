use super::*;

/// One bounded run of retained points for a single execution. A hot lookup
/// must end the run because only its observed interval proves where to resume.
pub struct HistoryArchiveTimelineBatch<'a> {
    requests: &'a [HistoryArchiveCaptureRequest],
    permit: &'a HistoryArchiveExecutionPermit,
}

/// An authorized caller must still check both the persisted prefix and any
/// refused point before disclosing a limit. A refusal is never a durable pin.
pub struct HistoryArchiveTimelineAdmissions {
    pins: Vec<HistoryArchiveCapture>,
    refusal: Option<HistoryArchiveBudgetEvidence>,
}

impl<'a> HistoryArchiveTimelineBatch<'a> {
    /// Reserve room for the largest possible capture before requesting it.
    pub const MAX_POINTS: usize = HISTORY_ARCHIVE_BATCH_BYTES / HISTORY_ARCHIVE_CAPTURE_BYTES;

    pub fn new(
        requests: &'a [HistoryArchiveCaptureRequest],
        permit: &'a HistoryArchiveExecutionPermit,
    ) -> Result<Self, StorageError> {
        let first = requests
            .first()
            .ok_or_else(|| invalid("Empty timeline batch"))?;
        if requests.len() > Self::MAX_POINTS {
            return Err(StorageError::input_too_large(
                "Too many timeline batch points",
            ));
        }
        for (index, request) in requests.iter().enumerate() {
            if !request.retained_read
                || request.read_group.is_some()
                || request.movement.is_some()
                || request.reviewed_source.is_some()
                || request.principal != first.principal
                || request.selection.family != StorageBackupHistorySection::CollectionHistory
                || request.selection.resource != first.selection.resource
                || request.generation != first.generation
                || request.available_until.is_none()
                || request.available_until != first.available_until
                || (index + 1 < requests.len()
                    && matches!(request.selection.point(), HistoryArchivePoint::AsOf { .. }))
            {
                return Err(invalid("Incompatible timeline batch point"));
            }
        }
        Ok(Self { requests, permit })
    }

    pub fn requests(&self) -> &[HistoryArchiveCaptureRequest] {
        self.requests
    }

    pub fn permit(&self) -> &'a HistoryArchiveExecutionPermit {
        self.permit
    }

    pub fn complete(
        self,
        pins: Vec<HistoryArchiveCapture>,
    ) -> Result<HistoryArchiveTimelineAdmissions, StorageError> {
        self.finish(pins, None)
    }

    /// Preserve only capacity evidence. All other failures abort the operation.
    pub fn refused(
        self,
        pins: Vec<HistoryArchiveCapture>,
        error: StorageError,
    ) -> Result<HistoryArchiveTimelineAdmissions, StorageError> {
        let Some(evidence) = error.history_archive_budget_evidence() else {
            return Err(error);
        };
        self.finish(pins, Some(evidence.clone()))
    }

    fn finish(
        self,
        pins: Vec<HistoryArchiveCapture>,
        refusal: Option<HistoryArchiveBudgetEvidence>,
    ) -> Result<HistoryArchiveTimelineAdmissions, StorageError> {
        if refusal.is_none() && pins.len() != self.requests.len() {
            return Err(invalid("Incomplete timeline batch"));
        }
        let binding = self.permit.binding();
        for (pin, request) in pins.iter().zip(self.requests) {
            if pin.selection() != request.selection()
                || pin.principal != request.principal
                || pin.generation != request.generation
                || Some(pin.available_until) != request.available_until
                || pin.execution.as_ref() != Some(&binding)
                || pin.read_budget_root.is_some()
                || pin.task_id.is_some()
                || pin.receipt_scope.is_some()
                || pin.movement.is_some()
                || pin.reserved_read_bytes != 0
            {
                return Err(StorageError::conflict("Timeline batch point changed"));
            }
        }
        if let Some(evidence) = &refusal {
            let request = self
                .requests
                .get(pins.len())
                .ok_or_else(|| invalid("Unexpected timeline refusal"))?;
            evidence.validate_request(request, self.permit.application(), evidence.captured_at)?;
            evidence.validate_execution(self.permit)?;
        }
        Ok(HistoryArchiveTimelineAdmissions { pins, refusal })
    }
}

impl HistoryArchiveTimelineAdmissions {
    pub fn into_parts(
        self,
    ) -> (
        Vec<HistoryArchiveCapture>,
        Option<HistoryArchiveBudgetEvidence>,
    ) {
        (self.pins, self.refusal)
    }
}

/// Bind the authority evaluated by the caller to a refused point. In
/// particular, the first point can be refused before any durable pin exists.
pub struct HistoryArchiveRefusalCheck<'a> {
    evidence: &'a HistoryArchiveBudgetEvidence,
    principal: StorageAuthorizationPrincipal,
    local_admin: Option<StorageAuthorizationGroupMembershipQuery>,
    collection: CollectionId,
    current_name: String,
    permit: &'a HistoryArchiveExecutionPermit,
}

impl<'a> HistoryArchiveRefusalCheck<'a> {
    pub fn new(
        evidence: &'a HistoryArchiveBudgetEvidence,
        request: &HistoryArchiveCaptureRequest,
        permit: &'a HistoryArchiveExecutionPermit,
        principal: StorageAuthorizationPrincipal,
        local_admin: Option<StorageAuthorizationGroupMembershipQuery>,
        collection: CollectionId,
        current_name: String,
    ) -> Result<Self, StorageError> {
        evidence.validate_request(request, permit.application(), evidence.captured_at)?;
        evidence.validate_execution(permit)?;
        if current_name.is_empty()
            || request.selection.family != StorageBackupHistorySection::CollectionHistory
            || evidence
                .authorization()
                .is_some_and(|facts| facts.collection() != collection)
            || local_admin
                .as_ref()
                .is_some_and(|query| query.principal_id() != principal.principal_id())
        {
            return Err(StorageError::not_found("History request unavailable"));
        }
        Ok(Self {
            evidence,
            principal,
            local_admin,
            collection,
            current_name,
            permit,
        })
    }

    pub fn actor(&self) -> PrincipalIdentity {
        self.evidence.principal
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
    pub const fn resource(&self) -> ResourceIdentity {
        self.evidence.selection.resource
    }
    pub fn current_name(&self) -> &str {
        &self.current_name
    }
    pub const fn permit(&self) -> &HistoryArchiveExecutionPermit {
        self.permit
    }
    pub fn validate_catalog(
        &self,
        catalog: &HistoryArchiveCatalog,
        now: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        if catalog.resource() != self.resource() || catalog.generation() != self.evidence.generation
        {
            return Err(StorageError::not_found("History request unavailable"));
        }
        self.validate_time(now)
    }
    pub fn validate_time(&self, now: DateTime<Utc>) -> Result<(), StorageError> {
        self.permit.validate_scope(self.permit.execution_scope())?;
        if now < self.evidence.captured_at
            || now >= self.evidence.available_until
            || self
                .permit
                .execution_deadline()
                .is_some_and(|deadline| now >= deadline)
        {
            return Err(StorageError::not_found("History request unavailable"));
        }
        Ok(())
    }
}
