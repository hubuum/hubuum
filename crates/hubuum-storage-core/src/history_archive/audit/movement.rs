use super::*;
use crate::{
    HistoryExpiryOrigin, HistoryPolicyCatalog, HistoryPolicyReference, HistoryPolicyRevision,
    LifecycleAuditMembership,
};
use std::num::NonZeroU64;

/// The stable policy and the review attached to the applied revision.
pub struct HistoryArchiveMovementPolicy {
    policy_id: Uuid,
    revision: HistoryPolicyRevision,
    review_id: Option<Uuid>,
}

impl HistoryArchiveMovementPolicy {
    pub fn new(
        policy_id: Uuid,
        revision: HistoryPolicyRevision,
        review_id: Option<Uuid>,
    ) -> Result<Self, StorageError> {
        if policy_id.is_nil()
            || revision.value() == 0
            || review_id.is_some_and(|review| review.is_nil())
        {
            return Err(invalid("Invalid archive movement policy evidence"));
        }
        Ok(Self {
            policy_id,
            revision,
            review_id,
        })
    }
}

#[derive(Clone, Copy)]
enum Phase {
    Started,
    Verified,
    Published,
    Retired,
}

/// A transition bound to its original immutable publication and task assignment.
/// Adapters receive it from the operation whose state they are committing.
pub struct HistoryArchiveMovementTransition<'a> {
    manifest: &'a HistoryArchivePublicationManifest,
    run: TaskIdentity,
    assignment: &'a HistoryWarmArchiveTask,
    phase: Phase,
}

impl<'a> HistoryArchiveMovementTransition<'a> {
    fn new(manifest: &'a HistoryArchivePublicationManifest, phase: Phase) -> Option<Self> {
        let (_, run, assignment) = manifest.movement_task()?;
        Some(Self {
            manifest,
            run,
            assignment,
            phase,
        })
    }

    pub fn publication(&self) -> Uuid {
        self.manifest.publication_id()
    }

    pub const fn run(&self) -> TaskIdentity {
        self.run
    }

    pub fn name(&self) -> &'static str {
        match self.phase {
            Phase::Started => "lifecycle.archive.transfer_started",
            Phase::Verified => "lifecycle.archive.verified",
            Phase::Published => "lifecycle.archive.published",
            Phase::Retired => "lifecycle.archive.source_retired",
        }
    }
}

impl HistoryArchivePublicationRequest {
    pub fn movement_started(&self) -> Option<HistoryArchiveMovementTransition<'_>> {
        HistoryArchiveMovementTransition::new(self.manifest(), Phase::Started)
    }
}

impl HistoryArchiveVerifiedCheckpoint<'_> {
    pub fn movement_verified(&self) -> Option<HistoryArchiveMovementTransition<'_>> {
        HistoryArchiveMovementTransition::new(self.claim().manifest(), Phase::Verified)
    }
}

impl HistoryArchiveCatalogHandoff<'_> {
    pub fn movement_published(&self) -> Option<HistoryArchiveMovementTransition<'_>> {
        HistoryArchiveMovementTransition::new(
            self.checkpoint().claim().manifest(),
            Phase::Published,
        )
    }
}

impl LifecycleAuditMembership {
    /// The hot collection row and its warm destination share one stable resource
    /// and version. The original publication identifies this one-member manifest.
    pub fn collection_archive_movement(
        run: TaskIdentity,
        publication: Uuid,
        target: StorageRecordIdentity,
    ) -> Result<Self, StorageError> {
        if publication.is_nil() {
            return Err(invalid(
                "Archive movement requires its original publication",
            ));
        }
        Ok(Self::retained(
            Uuid::from_bytes(*run.as_bytes()),
            publication,
            target.resource(),
            vec![target],
        ))
    }
}

impl HistoryWarmArchiveReadback {
    pub fn movement_retired(&self) -> Result<HistoryArchiveMovementTransition<'_>, StorageError> {
        HistoryArchiveMovementTransition::new(self.publication().manifest(), Phase::Retired)
            .ok_or_else(|| {
                StorageError::conflict("Source retirement requires the original movement task")
            })
    }
}

impl HistoryArchiveMovementTransition<'_> {
    pub fn resolve_policy(
        &self,
        policies: &HistoryPolicyCatalog,
    ) -> Result<HistoryArchiveMovementPolicy, StorageError> {
        let policy = self.assignment.sample().policy();
        let id = policies
            .audit_policy_id(policy.key())
            .ok_or_else(|| StorageError::conflict("The archive movement policy is unavailable"))?;
        let applied = policies
            .records()
            .iter()
            .find(|record| HistoryPolicyReference::from(*record) == *policy)
            .ok_or_else(|| {
                StorageError::conflict("The original archive policy revision is unavailable")
            })?;
        HistoryArchiveMovementPolicy::new(
            id,
            applied.revision(),
            applied
                .review()
                .map(|review| review.reference().preview_id()),
        )
    }

    pub fn event(
        &self,
        authority: HistoryArchiveMovementPolicy,
        revision: NonZeroU64,
        occurred_at: DateTime<Utc>,
    ) -> Result<(HistoryArchiveRequestEvent, LifecycleAuditMembership), StorageError> {
        let (manifest, run, assignment) = (self.manifest, self.run, self.assignment);
        let name = self.name();
        let publication = self.publication();
        let (action, summary) = match self.phase {
            Phase::Started => (
                Action::Started,
                "Started transferring a collection version to warm storage",
            ),
            Phase::Verified => (
                Action::Updated,
                "Verified the warm copy of a collection version",
            ),
            Phase::Published => (
                Action::Updated,
                "Published the verified warm copy of a collection version",
            ),
            Phase::Retired => (
                Action::Updated,
                "Archived collection version retired from hot storage",
            ),
        };
        // The original publication is the stable lookup key for the persisted
        // verification checkpoint and the authoritative catalog handoff receipt.
        let verification =
            matches!(self.phase, Phase::Verified | Phase::Published).then_some(publication);
        let receipt =
            matches!(self.phase, Phase::Published | Phase::Retired).then_some(publication);
        let membership = LifecycleAuditMembership::collection_archive_movement(
            run,
            manifest.publication_id(),
            manifest.identity(),
        )?;
        let operation = membership.operation();
        let collection = membership.collection();
        let policy = assignment.sample().policy();
        if policy.revision() != authority.revision {
            return Err(StorageError::conflict(
                "The archive movement audit requires its assigned policy revision",
            ));
        }
        let trigger = match assignment.origin() {
            HistoryExpiryOrigin::Manual { .. } => "manual",
            HistoryExpiryOrigin::Scheduled { .. } => "scheduled",
        };
        let deletion = manifest.original_history().deletion_revision();
        let metadata = json!({"lifecycle":{
            "contract_version":1, "name":name, "projection":"audit",
            "operation_id":operation, "operation_revision":revision.to_string(),
            "scope":{"kind":"collection","collection_uuid":collection},
            "attribution":{"actor_principal_uuid":null,"initiator_principal_uuid":assignment.principal(),"trigger":trigger},
            "authority":{"policy_id":authority.policy_id,"policy_revision":policy.revision(),"review_id":authority.review_id,
                "hold_generation":null,"deletion_generation":(deletion.value()>0).then_some(deletion)},
            "state":{"outcome":"committed","reasons":[]},
            "counts":{"versions":1,"logical_bytes":manifest.source_bytes(),"physical_bytes":null,"transferred_bytes":null},
            "run_id":run, "batch_id":membership.membership(), "attempt_id":manifest.location().attempt(),
            "caused_by_event_id":null, "observed_at":null, "availability":null,
            "copies":{"source_tier":"hot","destination_tier":"warm","source_destination_id":null,"source_artifact_id":null,
                "destination_id":manifest.location().destination(),"artifact_id":manifest.location().artifact()},
            "evidence":{"membership":membership.canonical_evidence(),"verification_id":verification,"receipt_id":receipt},
            "delivery":null
        }});
        let document = AuditDocument::builder(summary)
            .metadata(metadata)
            .try_build()
            .map_err(|error| invalid(&error.to_string()))?;
        let event =
            NewEvent::from_document(EntityType::Lifecycle, action, ActorKind::Worker, document)
                .map_err(|error| invalid(&error.to_string()))?
                .with_recorded_identity(event_identity(publication, name), occurred_at);
        Ok((HistoryArchiveRequestEvent { collection, event }, membership))
    }
}
