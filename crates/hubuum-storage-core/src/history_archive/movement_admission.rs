//! Admission binds an exact retained version to its policy and original initiator.
use super::*;
use crate::artifacts::DestinationId;
use crate::{
    HistoryExpiryCandidate, HistoryExpiryOrigin, HistoryExpiryTaskPayload,
    HistoryLifecycleSnapshot, HistoryPolicyReference, HistoryWarmArchiveSelection,
    StorageIdentitySubject, StorageTaskEventInput, StorageTaskKind, StorageTaskMetadata,
    StorageValidationError, TaskMetadataDetails,
};
use hubuum_domain::PrincipalId;

#[derive(Clone, Debug)]
pub struct HistoryWarmArchiveSubmission {
    target: StorageRecordIdentity,
    destination: DestinationId,
    initiator: Initiator,
}

#[derive(Clone, Debug)]
enum Initiator {
    Manual(PrincipalId, PrincipalIdentity),
    Scheduled(HistoryPolicyReference, PrincipalIdentity),
}

impl crate::StorageExecutionScope {
    /// Admission reads current history authority and writes the queue only. Keep the
    /// original HTTP or scheduler publication across both operations.
    pub fn warm_archive_submission_permit(&self) -> Result<&StorageExecutionPermit, StorageError> {
        let history = self.history_read_override().ok_or_else(|| {
            StorageError::unavailable(
                "Warm archive admission requires its original history publication",
            )
        })?;
        history.validate_scope(self)?;
        let application = history.epoch().application();
        if self.storage_callback_active()
            || self.application_access_override() != Some(application)
            || !application
                .owner()
                .is_some_and(|owner| owner.history_protocol().supports_online())
        {
            return Err(StorageError::unavailable(
                "Warm archive admission requires an admitted history-aware runtime",
            ));
        }
        Ok(application)
    }
}

impl HistoryWarmArchiveSubmission {
    /// Bound the native source page before filtering for eligible history.
    pub const SCAN_ROWS: usize = 4;

    pub fn has_policy(snapshot: &HistoryLifecycleSnapshot, destination: DestinationId) -> bool {
        snapshot.control().authority().policies().records().iter().any(|record| {
            matches!(record.proposal().warm_archive(), Some(crate::HistoryWarmArchiveBinding::Archive { destination: assigned, .. }) if *assigned == destination)
        })
    }

    /// Resolve the policy that governed the original closure. Admission checks
    /// this observation again under the current application and task authority.
    pub fn discover(
        snapshot: &HistoryLifecycleSnapshot,
        candidate: &HistoryExpiryCandidate,
        destination: DestinationId,
    ) -> Result<Option<Self>, StorageError> {
        let Some(selected) = snapshot
            .select_warm_archive(candidate, destination)
            .map_err(|e| invalid(&e.to_string()))?
        else {
            return Ok(None);
        };
        let policy = snapshot
            .control()
            .authority()
            .policies()
            .records()
            .iter()
            .find(|policy| HistoryPolicyReference::from(*policy) == *selected.sample().policy())
            .ok_or_else(|| StorageError::conflict("Selected archive policy is unavailable"))?;
        Self::scheduled(candidate.target(), destination, policy).map(Some)
    }

    pub fn manual(
        target: StorageRecordIdentity,
        destination: DestinationId,
        submitter: PrincipalId,
        principal: PrincipalIdentity,
    ) -> Self {
        Self {
            target,
            destination,
            initiator: Initiator::Manual(submitter, principal),
        }
    }

    pub fn scheduled(
        target: StorageRecordIdentity,
        destination: DestinationId,
        policy: &crate::HistoryPolicyRecord,
    ) -> Result<Self, StorageError> {
        if !matches!(policy.proposal().warm_archive(), Some(crate::HistoryWarmArchiveBinding::Archive { destination: assigned, .. }) if *assigned == destination)
        {
            return Err(invalid(
                "Scheduled movement requires the original warm policy destination",
            ));
        }
        Ok(Self {
            target,
            destination,
            initiator: Initiator::Scheduled(
                HistoryPolicyReference::from(policy),
                policy.principal(),
            ),
        })
    }

    pub fn target(&self) -> StorageRecordIdentity {
        self.target
    }
    pub fn submitter(&self) -> Option<PrincipalId> {
        match self.initiator {
            Initiator::Manual(id, _) => Some(id),
            Initiator::Scheduled(..) => None,
        }
    }

    pub fn validate_principal(
        &self,
        evidence: &StorageIdentityEvidence,
    ) -> Result<(), StorageError> {
        if !matches!(self.initiator, Initiator::Manual(_, expected) if matches!(evidence.subject(), Some(StorageIdentitySubject::Principal {identity}) if identity.known_identity() == Some(expected)))
        {
            return Err(StorageError::conflict(
                "Warm archive initiating principal changed",
            ));
        }
        Ok(())
    }

    pub fn select(
        &self,
        snapshot: &HistoryLifecycleSnapshot,
        candidate: &HistoryExpiryCandidate,
    ) -> Result<HistoryWarmArchiveSelection, StorageError> {
        if candidate.target() != self.target {
            return Err(StorageError::conflict(
                "Warm archive source identity changed",
            ));
        }
        let selected = snapshot
            .select_warm_archive(candidate, self.destination)
            .map_err(|e| invalid(&e.to_string()))?
            .ok_or_else(|| {
                StorageError::conflict("Current policy or dependencies prevent archive movement")
            })?;
        if let Initiator::Scheduled(root, principal) = &self.initiator
            && (selected.sample().policy() != root
                || !snapshot
                    .control()
                    .authority()
                    .policies()
                    .records()
                    .iter()
                    .any(|p| {
                        HistoryPolicyReference::from(p) == *root && p.principal() == *principal
                    }))
        {
            return Err(StorageError::conflict(
                "Scheduled movement requires its original governing policy",
            ));
        }
        Ok(selected)
    }

    pub fn assign(
        &self,
        selected: &HistoryWarmArchiveSelection,
    ) -> Result<HistoryWarmArchiveTask, StorageError> {
        if selected.sample().target() != self.target
            || selected.sample().destination() != self.destination
        {
            return Err(StorageError::conflict(
                "Warm archive selection differs from the requested version or destination",
            ));
        }
        let origin = match &self.initiator {
            Initiator::Manual(_, principal) => HistoryExpiryOrigin::Manual {
                principal: *principal,
            },
            Initiator::Scheduled(policy, principal) => HistoryExpiryOrigin::Scheduled {
                policy: Some(policy.clone()),
                initiator: Some(*principal),
            },
        };
        HistoryWarmArchiveTask::new(selected, origin)
    }
}

/// One queued lifecycle action. Both adapters persist the same metadata and admission event.
#[derive(Serialize)]
#[serde(untagged)]
pub enum HistoryLifecycleQueuePayload<'a> {
    Expiry(&'a HistoryExpiryTaskPayload),
    WarmArchive(&'a HistoryWarmArchiveTask),
    WarmMigration(&'a super::HistoryWarmMigrationTask),
}
impl HistoryLifecycleQueuePayload<'_> {
    pub fn metadata(&self) -> Result<StorageTaskMetadata, StorageValidationError> {
        match self {
            Self::Expiry(work) => StorageTaskMetadata::new(TaskMetadataDetails::HistoryExpiry {
                recovery_batch: work.recovery_batch(),
                admission_scope: Some(work.scan().key()),
            }),
            Self::WarmArchive(_) | Self::WarmMigration(_) => {
                Ok(StorageTaskMetadata::unknown(StorageTaskKind::HistoryExpiry))
            }
        }
    }
    pub fn admission_event(&self) -> StorageTaskEventInput {
        match self {
            Self::Expiry(work) => work.admission_event(),
            Self::WarmMigration(work) => StorageTaskEventInput::new("queued", "Reviewed warm archive migration queued")
                .with_data(Some(serde_json::json!({"source": work.selection().source(), "replacement": work.selection().replacement(), "member_count":work.sources().len()}))),
            Self::WarmArchive(work) => StorageTaskEventInput::new("queued", "Policy-selected collection version queued for archive publication")
                .with_data(Some(serde_json::json!({"target":work.sample().target(), "policy":work.sample().policy(), "destination":work.location().destination()}))),
        }
    }
}
