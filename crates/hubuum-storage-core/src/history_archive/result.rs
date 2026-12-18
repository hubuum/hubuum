use super::*;
use crate::StorageOutputAvailability;
use crate::artifacts::VerifiedArtifact;

/// The outcome encoded in a prepared result. A missing pinned artifact has
/// unavailable public coverage and also carries evidence of an integrity failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HistoryArchiveReadOutcome {
    Coverage(HistoryArchiveCoverageState),
    MissingPinnedArtifact,
}

impl HistoryArchiveReadOutcome {
    pub const fn coverage(self) -> HistoryArchiveCoverageState {
        match self {
            Self::Coverage(coverage) => coverage,
            Self::MissingPinnedArtifact => HistoryArchiveCoverageState::Unavailable,
        }
    }

    pub(super) const fn integrity_reasons(self) -> Option<&'static [&'static str]> {
        match self {
            Self::Coverage(HistoryArchiveCoverageState::Corrupt) => Some(&["verification_failed"]),
            Self::MissingPinnedArtifact
            | Self::Coverage(HistoryArchiveCoverageState::DependencyIncomplete) => {
                Some(&["evidence_unavailable"])
            }
            Self::Coverage(_) => None,
        }
    }
}

/// The source lifetime a reader verified before preparing a result.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HistoryArchiveReadWindow {
    Direct(DateTime<Utc>),
    Retrieved(DateTime<Utc>),
}

impl HistoryArchiveReadWindow {
    pub fn until(self) -> DateTime<Utc> {
        match self {
            Self::Direct(until) | Self::Retrieved(until) => until,
        }
    }
    pub fn permits(self, source: &HistoryArchiveRetrievalSnapshot, now: DateTime<Utc>) -> bool {
        let current = match self {
            Self::Direct(_) => source.preparation_until(),
            Self::Retrieved(_) => source.readable_until(),
        };
        current.is_some_and(|until| until >= self.until()) && now < self.until()
    }
}

/// A verified result and its original authorization, to be committed under the
/// task lease and archive reader in one transaction with the terminal event.
#[derive(Clone, Debug, PartialEq)]
pub struct HistoryArchiveTaskResultPublication {
    capture: Uuid,
    actor: PrincipalIdentity,
    scope: HistoryArchiveReceiptScope,
    window: HistoryArchiveReadWindow,
    outcome: HistoryArchiveReadOutcome,
    permit: HistoryArchiveExecutionPermit,
    artifact: VerifiedArtifact,
    availability: StorageOutputAvailability,
}

impl HistoryArchiveTaskResultPublication {
    pub fn new(
        capture: &HistoryArchiveCapture,
        window: HistoryArchiveReadWindow,
        outcome: HistoryArchiveReadOutcome,
        permit: &HistoryArchiveExecutionPermit,
        artifact: VerifiedArtifact,
        retention_seconds: u64,
    ) -> Result<Self, StorageError> {
        let scope = capture
            .receipt_scope()
            .ok_or_else(|| invalid("Archive result requires a reviewed task source"))?;
        if window.until() > capture.available_until() {
            return Err(invalid(
                "Archive result exceeds the original source lifetime",
            ));
        }
        Ok(Self {
            capture: capture.id(),
            actor: capture.principal(),
            scope,
            window,
            outcome,
            permit: permit.clone(),
            artifact,
            availability: StorageOutputAvailability::after_ready_seconds(retention_seconds)?,
        })
    }

    pub fn capture(&self) -> Uuid {
        self.capture
    }
    pub fn actor(&self) -> PrincipalIdentity {
        self.actor
    }
    pub const fn outcome(&self) -> HistoryArchiveReadOutcome {
        self.outcome
    }
    pub fn source_until(&self) -> DateTime<Utc> {
        self.window.until()
    }
    pub fn permit(&self) -> &HistoryArchiveExecutionPermit {
        &self.permit
    }
    pub fn artifact(&self) -> &VerifiedArtifact {
        &self.artifact
    }
    pub fn scope(&self) -> HistoryArchiveReceiptScope {
        self.scope
    }

    pub fn expires_at_publication(
        &self,
        task: TaskId,
        snapshot: &HistoryArchiveRetrievalSnapshot,
        now: DateTime<Utc>,
    ) -> Result<DateTime<Utc>, StorageError> {
        let capture = snapshot.capture();
        if capture.id() != self.capture
            || capture.principal() != self.actor
            || capture.task_id() != Some(task)
            || capture.receipt_scope() != Some(self.scope)
            || !self.window.permits(snapshot, now)
        {
            return Err(StorageError::conflict(
                "Archive result source or availability changed before publication",
            ));
        }
        self.availability.expires_at(now)
    }
}

/// A physical result still attached to its succeeded task. The application must
/// reproduce the captured source authority before it discloses any bytes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HistoryArchiveReadyResult {
    task_id: TaskId,
    scope: HistoryArchiveReceiptScope,
    reference: ArtifactReference,
    ready_at: DateTime<Utc>,
    expires_at: DateTime<Utc>,
}

impl HistoryArchiveReadyResult {
    pub fn from_published(
        task_id: TaskId,
        scope: HistoryArchiveReceiptScope,
        reference: ArtifactReference,
        ready_at: DateTime<Utc>,
        expires_at: DateTime<Utc>,
    ) -> Result<Self, StorageError> {
        if ready_at >= expires_at {
            return Err(StorageError::unavailable(
                "Invalid retained archive result lifetime",
            ));
        }
        Ok(Self {
            task_id,
            scope,
            reference,
            ready_at,
            expires_at,
        })
    }
    pub fn task_id(&self) -> TaskId {
        self.task_id
    }
    pub fn scope(&self) -> HistoryArchiveReceiptScope {
        self.scope
    }
    pub fn reference(&self) -> &ArtifactReference {
        &self.reference
    }
    pub fn ready_at(&self) -> DateTime<Utc> {
        self.ready_at
    }
    pub fn expires_at(&self) -> DateTime<Utc> {
        self.expires_at
    }
}
