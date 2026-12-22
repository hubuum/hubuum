//! One exact collection version assigned to a manual or scheduled archive publication.
use super::*;
use crate::artifacts::ArtifactIdentity;
use crate::{
    HistoryExpiryOrigin, HistoryReviewFence, HistoryWarmArchiveSample, HistoryWarmArchiveSelection,
};

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum MovementAction {
    ArchiveSelectedWarmHistory,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct Assignment {
    version: u8,
    action: MovementAction,
    origin: HistoryExpiryOrigin,
    fence: HistoryReviewFence,
    sample: HistoryWarmArchiveSample,
    selected_at: DateTime<Utc>,
    recheck_at: Option<DateTime<Utc>>,
    location: ArtifactIdentity,
}

/// Persist this assignment before starting file I/O. A later worker must present
/// its own execution lease and the same task, version, policy and artifact attempt.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(try_from = "Assignment")]
pub struct HistoryWarmArchiveTask(Assignment);

impl TryFrom<Assignment> for HistoryWarmArchiveTask {
    type Error = StorageError;
    fn try_from(value: Assignment) -> Result<Self, Self::Error> {
        value
            .sample
            .validate_selection(value.selected_at)
            .map_err(|error| invalid(&error.to_string()))?;
        if value.version != 3
            || value.location.destination() != value.sample.destination()
            || value
                .recheck_at
                .is_some_and(|cutoff| cutoff <= value.selected_at)
            || matches!(&value.origin, HistoryExpiryOrigin::Scheduled { initiator, policy }
                if initiator.is_none() || policy.as_ref() != Some(value.sample.policy()))
        {
            return Err(invalid("Invalid warm archive task assignment"));
        }
        Ok(Self(value))
    }
}

impl HistoryWarmArchiveTask {
    /// Revisit one parked movement per qualified worker poll after this interval.
    pub const RETIREMENT_RECHECK_INTERVAL: chrono::TimeDelta = chrono::TimeDelta::seconds(30);

    pub fn new(
        selection: &HistoryWarmArchiveSelection,
        origin: HistoryExpiryOrigin,
    ) -> Result<Self, StorageError> {
        Assignment {
            version: 3,
            action: MovementAction::ArchiveSelectedWarmHistory,
            origin,
            fence: selection.fence(),
            sample: selection.sample().clone(),
            selected_at: selection.observed_at(),
            recheck_at: selection.recheck_at(),
            location: ArtifactIdentity::new(selection.sample().destination()),
        }
        .try_into()
    }

    pub fn decode(payload: &Value) -> Result<Option<Self>, StorageError> {
        if payload.get("version").and_then(Value::as_u64) != Some(3) {
            return Ok(None);
        }
        Self::deserialize(payload)
            .map(Some)
            .map_err(|_| invalid("Invalid version 3 warm archive assignment"))
    }

    /// Verify the queue's durable scope and original logical submitter before claiming work.
    pub fn from_task(
        task: &crate::StorageTask,
        evidence: &StorageIdentityEvidence,
    ) -> Result<Option<Self>, StorageError> {
        use crate::{
            StorageCapturedIdentity, StorageIdentitySubject, StorageTaskKind, TaskMetadataDetails,
        };
        let Some(work) = task
            .request_payload()
            .map(Self::decode)
            .transpose()?
            .flatten()
        else {
            return Ok(None);
        };
        let metadata = task.metadata().map(|metadata| metadata.details());
        if task.kind() != StorageTaskKind::HistoryExpiry
            || task.scope_snapshot().scoped()
            || evidence.has_unknown_task_restore_source()
            || !matches!(evidence.subject(), Some(StorageIdentitySubject::Task { identity }) if identity.known_identity().is_some())
            || !matches!(
                metadata,
                Some(TaskMetadataDetails::HistoryExpiry {
                    recovery_batch: None,
                    admission_scope: None
                })
            )
        {
            return Err(invalid(
                "Warm archive task admission does not match its scope or identity",
            ));
        }
        let original_submitter = match work.origin() {
            HistoryExpiryOrigin::Manual { principal } => {
                task.submitted_by().is_some()
                    && matches!(evidence.references().get("/submitted_by"), Some(StorageCapturedIdentity::Principal { reference })
                    if reference.known_identity() == Some(*principal))
            }
            HistoryExpiryOrigin::Scheduled { .. } => task.submitted_by().is_none(),
        };
        if !original_submitter {
            return Err(invalid("Warm archive task initiator changed"));
        }
        if let Some(checkpoint) = task.checkpoint()
            && checkpoint != &work.publication_checkpoint()?
        {
            return Err(invalid(
                "Warm archive task checkpoint differs from its assigned publication",
            ));
        }
        Ok(Some(work))
    }

    /// Adapters commit this only when the assigned verified handoff actually settles.
    pub fn publication_checkpoint(&self) -> Result<crate::StorageTaskCheckpoint, StorageError> {
        crate::StorageTaskCheckpoint::try_new("hubuum.history_archive_published", 1, serde_json::json!({
            "target": self.sample().target(), "location": self.location(), "policy": self.sample().policy()
        })).map_err(|error| invalid(&error.to_string()))
    }

    /// Canonical queue payload used to correlate the original assignment at capture and settlement.
    pub fn queue_payload(&self) -> Result<Value, StorageError> {
        serde_json::to_value(self).map_err(|_| invalid("Cannot encode warm archive assignment"))
    }

    pub fn origin(&self) -> &HistoryExpiryOrigin {
        &self.0.origin
    }
    pub fn sample(&self) -> &HistoryWarmArchiveSample {
        &self.0.sample
    }
    pub fn location(&self) -> &ArtifactIdentity {
        &self.0.location
    }
    pub fn principal(&self) -> PrincipalIdentity {
        match &self.0.origin {
            HistoryExpiryOrigin::Manual { principal } => *principal,
            HistoryExpiryOrigin::Scheduled { initiator, .. } => {
                initiator.expect("validated scheduled policy initiator")
            }
        }
    }

    /// A later review may shorten the original authorization window.
    pub(super) fn retirement_cutoff(
        &self,
        current: &HistoryWarmArchiveSelection,
    ) -> Result<Option<DateTime<Utc>>, StorageError> {
        self.validate_selection(current)?;
        Ok(self
            .0
            .recheck_at
            .into_iter()
            .chain(current.recheck_at())
            .min())
    }

    pub fn validate_selection(
        &self,
        current: &HistoryWarmArchiveSelection,
    ) -> Result<(), StorageError> {
        if self.0.fence != current.fence()
            || self.sample() != current.sample()
            || current.observed_at() < self.0.selected_at
            || self
                .0
                .recheck_at
                .is_some_and(|deadline| current.observed_at() >= deadline)
        {
            return Err(StorageError::conflict(
                "Warm archive task requires its original current policy selection",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct HistoryArchiveMovement {
    task: TaskId,
    run: TaskIdentity,
    assignment: HistoryWarmArchiveTask,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) task_deadline: Option<DateTime<Utc>>,
}

impl HistoryArchiveMovement {
    pub(super) fn owner(&self) -> (TaskId, TaskIdentity) {
        (self.task, self.run)
    }

    pub(super) fn assignment(&self) -> &HistoryWarmArchiveTask {
        &self.assignment
    }
    pub(super) fn validates_worker(&self, permit: &HistoryArchiveExecutionPermit) -> bool {
        permit
            .execution_scope()
            .task_lease()
            .is_some_and(|lease| lease.task_id() == self.task)
    }

    pub(super) fn validate_source(
        &self,
        selection: &HistoryArchiveSelection,
        identity: StorageRecordIdentity,
        valid_to: DateTime<Utc>,
        captured_at: DateTime<Utc>,
        available_until: DateTime<Utc>,
        execution: &HistoryArchiveExecutionBinding,
    ) -> Result<(), StorageError> {
        let assignment = &self.assignment.0;
        if selection.family() != StorageBackupHistorySection::CollectionHistory
            || selection.resource() != identity.resource()
            || !matches!(selection.point(), HistoryArchivePoint::Exact {version} if *version == identity.version())
            || assignment.sample.target() != identity
            || assignment.sample.closed_at() != valid_to
            || assignment.fence != execution.history
            || assignment.selected_at > captured_at
            || self
                .task_deadline
                .is_some_and(|cutoff| available_until > cutoff)
            || assignment
                .recheck_at
                .is_some_and(|cutoff| available_until > cutoff)
            || execution
                .deadline
                .is_none_or(|deadline| available_until > deadline)
        {
            return Err(StorageError::conflict(
                "Warm archive source differs from its task assignment",
            ));
        }
        Ok(())
    }

    pub(super) fn validate_capture(
        &self,
        capture: &HistoryArchiveCapture,
    ) -> Result<(), StorageError> {
        let row = capture.hot().ok_or_else(|| {
            StorageError::conflict("Warm archive movement requires its original hot version")
        })?;
        if capture.archive().is_some()
            || capture.task_id().is_some()
            || capture.principal() != self.assignment.principal()
            || !matches!(
                capture.coverage,
                HistoryArchiveCoverageState::Complete | HistoryArchiveCoverageState::Expired
            )
        {
            return Err(StorageError::conflict(
                "Warm archive source is unavailable or already archived",
            ));
        }
        self.validate_source(
            capture.selection(),
            row.identity(),
            row.valid_to()
                .ok_or_else(|| StorageError::conflict("Warm archive source must be closed"))?,
            capture.captured_at(),
            capture.available_until(),
            capture
                .execution
                .as_ref()
                .ok_or_else(|| invalid("Warm archive capture lacks its worker execution"))?,
        )
    }
}

#[derive(Clone, Debug)]
pub(super) struct WarmCaptureRequest {
    pub(super) movement: HistoryArchiveMovement,
    pub(super) execution: HistoryArchiveExecutionBinding,
    pub(super) reviewed_at: Option<DateTime<Utc>>,
}

impl HistoryArchiveCaptureRequest {
    pub fn for_warm_movement(
        assignment: &HistoryWarmArchiveTask,
        run: TaskIdentity,
        generation: HistoryArchiveCatalogGeneration,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<Self, StorageError> {
        let lease = permit.execution_scope().task_lease().ok_or_else(|| {
            StorageError::conflict("Warm archive movement requires a leased worker")
        })?;
        let deadline = permit.execution_deadline().ok_or_else(|| {
            StorageError::conflict("Warm archive movement requires a pinned execution deadline")
        })?;
        if assignment.0.fence != permit.producer().parent().epoch().history() {
            return Err(StorageError::conflict(
                "Warm archive selection belongs to a different lifecycle authority",
            ));
        }
        let available_until = assignment
            .0
            .recheck_at
            .unwrap_or(deadline)
            .min(deadline)
            .min(assignment.0.selected_at + Duration::hours(48));
        let identity = assignment.sample().target();
        let mut request = Self::new(
            assignment.principal(),
            HistoryArchiveSelection::new(
                StorageBackupHistorySection::CollectionHistory,
                identity.resource(),
                HistoryArchivePoint::Exact {
                    version: identity.version(),
                },
            ),
            generation,
            available_until,
        );
        request.movement = Some(WarmCaptureRequest {
            movement: HistoryArchiveMovement {
                task: lease.task_id(),
                run,
                assignment: assignment.clone(),
                task_deadline: None,
            },
            execution: permit.binding(),
            reviewed_at: None,
        });
        Ok(request)
    }

    pub fn movement_task(&self) -> Option<TaskId> {
        self.movement.as_ref().map(|request| request.movement.task)
    }

    /// Complete adapters use the same transaction for the task, policy, dependency,
    /// current source and capture. The persisted assignment cannot grant itself authority.
    pub fn authorize_movement(
        &mut self,
        stored: (TaskIdentity, Option<&Value>),
        task_deadline: DateTime<Utc>,
        snapshot: &crate::HistoryLifecycleSnapshot,
        candidate: &crate::HistoryExpiryCandidate,
    ) -> Result<(), StorageError> {
        let request = self
            .movement
            .as_mut()
            .ok_or_else(|| invalid("Not a warm archive capture"))?;
        let assignment = &request.movement.assignment;
        let expected = assignment.queue_payload()?;
        if stored != (request.movement.run, Some(&expected)) {
            return Err(StorageError::conflict(
                "Leased history task did not authorize this archive assignment",
            ));
        }
        let selected = snapshot
            .select_warm_archive(candidate, assignment.sample().destination())
            .map_err(|error| invalid(&error.to_string()))?
            .ok_or_else(|| {
                StorageError::conflict("Current policy or dependencies prevent archive movement")
            })?;
        assignment.validate_selection(&selected)?;
        if let HistoryExpiryOrigin::Scheduled { .. } = assignment.origin()
            && !snapshot
                .control()
                .authority()
                .policies()
                .records()
                .iter()
                .any(|record| {
                    crate::HistoryPolicyReference::from(record) == *assignment.sample().policy()
                        && record.principal() == assignment.principal()
                })
        {
            return Err(StorageError::conflict(
                "Scheduled archive policy initiator differs from its retained root",
            ));
        }
        let cutoff = selected
            .recheck_at()
            .map_or(task_deadline, |at| at.min(task_deadline));
        self.available_until = Some(
            self.available_until
                .map_or(cutoff, |original| original.min(cutoff)),
        );
        request.movement.task_deadline = Some(task_deadline);
        request.reviewed_at = Some(selected.observed_at());
        Ok(())
    }
}
