use super::*;
use crate::StorageOutputAvailability;
use crate::artifacts::VerifiedArtifact;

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
    permit: HistoryArchiveExecutionPermit,
    artifact: VerifiedArtifact,
    availability: StorageOutputAvailability,
}

impl HistoryArchiveTaskResultPublication {
    pub fn new(
        capture: &HistoryArchiveCapture,
        window: HistoryArchiveReadWindow,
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
