use super::*;
use crate::{
    StorageIdentityResourceKind, StorageTaskCheckpoint, history_lifecycle::event_identity,
};
use hubuum_events_core::{Action, ActorKind, AuditDocument, EntityType, NewEvent};
use serde_json::json;

enum RequestTransition<'a> {
    Requested(DateTime<Utc>),
    ProviderWait(DateTime<Utc>),
    Ready(&'a HistoryArchiveReadyResult),
}

/// One immutable audit fact for a principal-owned request against a single
/// collection. The retained UUID is authoritative across compatibility ID reuse.
pub struct HistoryArchiveRequestEvent {
    event: NewEvent,
    collection: ResourceIdentity,
}

impl HistoryArchiveRequestEvent {
    pub const fn collection(&self) -> ResourceIdentity {
        self.collection
    }

    /// Without a live collection correspondence the original fact remains
    /// available through the protected system audit only.
    pub fn for_current_collection(
        self,
        current: Option<(CollectionId, &StorageIdentityEvidence)>,
    ) -> Result<NewEvent, StorageError> {
        let Some((id, current)) = current else {
            return Ok(self.event);
        };
        if current
            .subject()
            .and_then(|subject| subject.record_identity())
            .is_none_or(|identity| identity.resource() != self.collection)
        {
            return Err(StorageError::conflict(
                "Archive audit collection correspondence changed",
            ));
        }
        Ok(self.event.with_collection_id(id))
    }
}

struct ArchiveRequestAudit {
    operation: Uuid,
    principal: PrincipalIdentity,
    collection: ResourceIdentity,
}

impl StorageIdentityEvidence {
    /// Accepted request evidence from the queued task, including after protected admission activates.
    pub fn archive_request_accepted_event(
        &self,
        at: DateTime<Utc>,
    ) -> Result<HistoryArchiveRequestEvent, StorageError> {
        let principal = self.principal_reference("/submitted_by").ok_or_else(|| {
            StorageError::conflict("Archive request has no original submitting principal")
        })?;
        let collection = self
            .resource_reference(
                "/discovery_metadata/data/target/collection_id",
                StorageIdentityResourceKind::Collection,
            )
            .ok_or_else(|| StorageError::conflict("Archive request has no original collection"))?;
        let task = self.archive_task_identity(principal, collection)?;
        ArchiveRequestAudit {
            operation: Uuid::from_bytes(*task.as_bytes()),
            principal,
            collection,
        }
        .event(RequestTransition::Requested(at))
    }
}

impl ArchiveRequestAudit {
    fn event(
        &self,
        transition: RequestTransition<'_>,
    ) -> Result<HistoryArchiveRequestEvent, StorageError> {
        let (name, summary, action, actor, revision, at, availability) = match transition {
            RequestTransition::Requested(at) => (
                "lifecycle.data_request.requested",
                "Archive data request accepted",
                Action::Queued,
                ActorKind::User,
                "1",
                at,
                None,
            ),
            RequestTransition::ProviderWait(at) => (
                "lifecycle.data_request.provider_wait",
                "Archive request waiting for provider",
                Action::Updated,
                ActorKind::Worker,
                "3",
                at,
                None,
            ),
            RequestTransition::Ready(result) => (
                "lifecycle.data_request.ready",
                "Verified archive result available",
                Action::Succeeded,
                ActorKind::Worker,
                "6",
                result.ready_at(),
                Some(json!({"ready_at":result.ready_at(), "available_until":result.expires_at()})),
            ),
        };
        let Self {
            operation,
            principal,
            collection,
        } = self;
        let metadata = json!({"lifecycle":{
            "contract_version":1, "name":name, "projection":"audit",
            "operation_id":operation, "operation_revision":revision,
            "scope":{"kind":"collection","collection_uuid":collection},
            "attribution":{"actor_principal_uuid":(actor == ActorKind::User).then_some(principal),
                "initiator_principal_uuid":principal,"trigger":"manual"},
            "authority":{"policy_id":null,"policy_revision":null,"review_id":null,
                "hold_generation":null,"deletion_generation":null},
            "state":{"outcome":"committed","reasons":[]},
            "counts":{"versions":null,"logical_bytes":null,"physical_bytes":null,"transferred_bytes":null},
            "run_id":null,"batch_id":null,"attempt_id":null,"caused_by_event_id":null,
            "observed_at":null,"availability":availability,
            "copies":{"source_tier":null,"destination_tier":null,"destination_id":null,"artifact_id":null,
                "source_destination_id":null,"source_artifact_id":null},
            "evidence":{"membership":null,"verification_id":null,"receipt_id":null},"delivery":null
        }});
        let document = AuditDocument::builder(summary)
            .metadata(metadata)
            .try_build()
            .map_err(|error| invalid(&error.to_string()))?;
        NewEvent::from_document(EntityType::Lifecycle, action, actor, document)
            .map(|event| HistoryArchiveRequestEvent {
                collection: *collection,
                event: event.with_recorded_identity(event_identity(*operation, name), at),
            })
            .map_err(|error| invalid(&error.to_string()))
    }
}

impl From<&HistoryArchiveCapture> for ArchiveRequestAudit {
    fn from(capture: &HistoryArchiveCapture) -> Self {
        Self {
            operation: capture.id(),
            principal: capture.principal(),
            collection: capture.selection().resource(),
        }
    }
}

impl HistoryArchiveRetrievalSnapshot {
    /// Verify the source before parking. The first committed checkpoint releases
    /// execution capacity and records the wait. Later rechecks retain that checkpoint.
    pub fn provider_wait_audit_event(
        &self,
        task: TaskId,
        previous: Option<&StorageTaskCheckpoint>,
        at: DateTime<Utc>,
    ) -> Result<Option<HistoryArchiveRequestEvent>, StorageError> {
        self.validate_task_wait(task)?;
        let capture = self.capture();
        if let Some(checkpoint) = previous {
            let identity = TaskIdentity::from_bytes(*capture.id().as_bytes())
                .map_err(|error| invalid(&error.to_string()))?;
            checkpoint
                .validate_archive_retrieval(identity)
                .map_err(|_| {
                    StorageError::conflict(
                        "Stored provider wait checkpoint differs from its capture",
                    )
                })?;
            return Ok(None);
        }
        ArchiveRequestAudit::from(capture)
            .event(RequestTransition::ProviderWait(at))
            .map(Some)
    }
}

impl HistoryArchiveReadyResult {
    /// The publication transaction records the actual ready time and its persisted output deadline.
    pub fn ready_audit_event(
        &self,
        capture: &HistoryArchiveCapture,
    ) -> Result<HistoryArchiveRequestEvent, StorageError> {
        if capture.task_id() != Some(self.task_id())
            || capture.receipt_scope() != Some(self.scope())
        {
            return Err(StorageError::conflict(
                "Archive result belongs to a different request",
            ));
        }
        ArchiveRequestAudit::from(capture).event(RequestTransition::Ready(self))
    }
}
