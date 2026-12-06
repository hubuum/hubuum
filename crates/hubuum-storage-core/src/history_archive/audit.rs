use super::*;
use crate::{
    StorageIdentityResourceKind, StorageTaskCheckpoint, history_lifecycle::event_identity,
};
use hubuum_events_core::{Action, ActorKind, AuditDocument, EntityType, NewEvent};
use hubuum_task_core::TaskStopReason;
use serde_json::json;

mod movement;
pub use movement::{HistoryArchiveMovementPolicy, HistoryArchiveMovementTransition};

enum RequestTransition<'a> {
    Requested(DateTime<Utc>),
    Preparing {
        at: DateTime<Utc>,
        retrieved: bool,
    },
    ProviderWait(DateTime<Utc>),
    IntegrityFailure {
        at: DateTime<Utc>,
        reasons: &'static [&'static str],
    },
    Ready(&'a HistoryArchiveResultWindow),
    ResultExpired(&'a HistoryArchiveResultWindow),
    Failed(DateTime<Utc>),
    Stopped {
        at: DateTime<Utc>,
        actor: ActorKind,
        cancelled_by: Option<PrincipalIdentity>,
        reason: TaskStopReason,
    },
}

/// A committed archive task fact for one collection. The retained UUID is
/// authoritative across compatibility ID reuse.
pub struct HistoryArchiveRequestEvent {
    event: NewEvent,
    collection: ResourceIdentity,
}

impl HistoryArchiveRequestEvent {
    pub fn event_id(&self) -> Uuid {
        self.event.event_id().as_uuid()
    }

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

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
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
        ArchiveRequestAudit::from_evidence(self)
            .ok_or_else(|| StorageError::conflict("Archive request requires its original task, principal and collection identities"))?
            .event(RequestTransition::Requested(at))
    }

    /// A lease-owning worker settled this request as failed. The task's private
    /// error text and provider details do not belong in the collection audit.
    /// A legacy task with unresolved identity can still settle its ordinary failure.
    pub fn archive_request_failed_event(
        &self,
        at: DateTime<Utc>,
    ) -> Result<Option<HistoryArchiveRequestEvent>, StorageError> {
        ArchiveRequestAudit::from_evidence(self)
            .map(|origin| origin.event(RequestTransition::Failed(at)))
            .transpose()
    }

    /// The original request and cancellation actor are independent identities.
    /// A recovered task may be stopped by the worker or the system after logout.
    pub fn archive_request_stopped_event(
        &self,
        at: DateTime<Utc>,
        reason: TaskStopReason,
        actor: ActorKind,
    ) -> Result<Option<HistoryArchiveRequestEvent>, StorageError> {
        ArchiveRequestAudit::from_evidence(self)
            .map(|origin| {
                origin.event(RequestTransition::Stopped {
                    at,
                    reason,
                    actor,
                    cancelled_by: self.principal_reference("/cancel_requested_by"),
                })
            })
            .transpose()
    }
}

impl ArchiveRequestAudit {
    fn from_evidence(evidence: &StorageIdentityEvidence) -> Option<Self> {
        let principal = evidence.principal_reference("/submitted_by")?;
        let collection = evidence.resource_reference(
            "/discovery_metadata/data/target/collection_id",
            StorageIdentityResourceKind::Collection,
        )?;
        let task = evidence.archive_task_identity(principal, collection).ok()?;
        Some(Self {
            operation: Uuid::from_bytes(*task.as_bytes()),
            principal,
            collection,
        })
    }

    fn event(
        &self,
        transition: RequestTransition<'_>,
    ) -> Result<HistoryArchiveRequestEvent, StorageError> {
        let actor_principal = match transition {
            RequestTransition::Requested(_) => Some(self.principal),
            RequestTransition::Stopped {
                actor: ActorKind::User,
                reason: TaskStopReason::Cancelled,
                cancelled_by,
                ..
            } => cancelled_by,
            _ => None,
        };
        let (outcome, reasons): (_, &[&str]) = match transition {
            RequestTransition::IntegrityFailure { reasons, .. } => ("failed", reasons),
            RequestTransition::Failed(_) => ("failed", &[]),
            RequestTransition::Stopped {
                reason: TaskStopReason::Cancelled,
                ..
            } => ("cancelled", &["cancel_requested"]),
            RequestTransition::Stopped {
                reason: TaskStopReason::DeadlineExceeded,
                ..
            } => ("cancelled", &["deadline"]),
            _ => ("committed", &[]),
        };
        let trigger = if matches!(transition, RequestTransition::ResultExpired(_)) {
            "scheduled"
        } else {
            "manual"
        };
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
            RequestTransition::Preparing { at, retrieved } => (
                "lifecycle.data_request.preparing",
                "Archive worker began preparing the result",
                Action::Running,
                ActorKind::Worker,
                if retrieved { "4" } else { "2" },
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
            RequestTransition::Failed(at) => (
                "lifecycle.data_request.failed",
                "Archive request failed",
                Action::Failed,
                ActorKind::Worker,
                "6",
                at,
                None,
            ),
            RequestTransition::Stopped {
                at, actor, reason, ..
            } => (
                "lifecycle.data_request.cancelled",
                "Archive request stopped",
                Action::Cancelled,
                if reason == TaskStopReason::DeadlineExceeded {
                    ActorKind::System
                } else {
                    actor
                },
                "6",
                at,
                None,
            ),
            RequestTransition::IntegrityFailure { at, .. } => (
                "lifecycle.archive.integrity_failed",
                "Archive read found incomplete integrity evidence",
                Action::Failed,
                ActorKind::Worker,
                "5",
                at,
                None,
            ),
            RequestTransition::Ready(result) => (
                "lifecycle.data_request.ready",
                "Verified archive result available",
                Action::Succeeded,
                ActorKind::Worker,
                "6",
                result.ready_at,
                Some(result.availability()),
            ),
            RequestTransition::ResultExpired(result) => (
                "lifecycle.data_request.result_expired",
                "Archive result download window expired",
                Action::Updated,
                ActorKind::System,
                "7",
                result.available_until,
                Some(result.availability()),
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
            "attribution":{"actor_principal_uuid":actor_principal,
                "initiator_principal_uuid":principal,"trigger":trigger},
            "authority":{"policy_id":null,"policy_revision":null,"review_id":null,
                "hold_generation":null,"deletion_generation":null},
            "state":{"outcome":outcome,"reasons":reasons},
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
    /// Only the original task can enter preparation. Observing a pending or expired
    /// source does not advance it, even when the worker owns a current lease.
    pub fn preparing_audit_event(
        &self,
        task: TaskId,
        at: DateTime<Utc>,
    ) -> Result<Option<HistoryArchiveRequestEvent>, StorageError> {
        if self.capture().task_id() != Some(task) {
            return Err(StorageError::conflict(
                "Archive preparation requires its original task",
            ));
        }
        let Some(until) = self.preparation_until() else {
            return Ok(None);
        };
        if at >= until {
            return Ok(None);
        }
        ArchiveRequestAudit::from(self.capture())
            .event(RequestTransition::Preparing {
                at,
                retrieved: matches!(self.state(), HistoryArchiveRetrievalState::Readable { .. }),
            })
            .map(Some)
    }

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

/// The original result deadline and attribution survive the task, source pin and physical cleanup.
/// A hold can preserve the bytes after the download window has elapsed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HistoryArchiveResultWindow {
    origin: ArchiveRequestAudit,
    ready_at: DateTime<Utc>,
    available_until: DateTime<Utc>,
}

impl HistoryArchiveResultWindow {
    pub fn from_stored(
        operation: TaskIdentity,
        principal: PrincipalIdentity,
        collection: ResourceIdentity,
        ready_at: DateTime<Utc>,
        available_until: DateTime<Utc>,
    ) -> Result<Self, StorageError> {
        if ready_at >= available_until {
            return Err(StorageError::unavailable(
                "Invalid archive result audit window",
            ));
        }
        Ok(Self {
            origin: ArchiveRequestAudit {
                operation: Uuid::from_bytes(*operation.as_bytes()),
                principal,
                collection,
            },
            ready_at,
            available_until,
        })
    }

    fn availability(&self) -> Value {
        json!({"ready_at":self.ready_at, "available_until":self.available_until})
    }

    /// Record a confirmed source integrity problem in the same transaction as
    /// the verified result that reports its restricted coverage.
    pub fn publication_events(
        &self,
        outcome: HistoryArchiveReadOutcome,
    ) -> Result<impl Iterator<Item = HistoryArchiveRequestEvent>, StorageError> {
        let integrity = outcome
            .integrity_reasons()
            .map(|reasons| {
                self.origin.event(RequestTransition::IntegrityFailure {
                    at: self.ready_at,
                    reasons,
                })
            })
            .transpose()?;
        Ok(integrity.into_iter().chain([self.ready_event()?]))
    }

    pub fn ready_event(&self) -> Result<HistoryArchiveRequestEvent, StorageError> {
        self.origin.event(RequestTransition::Ready(self))
    }

    pub fn expired_event(
        &self,
        observed_at: DateTime<Utc>,
    ) -> Result<HistoryArchiveRequestEvent, StorageError> {
        if observed_at < self.available_until {
            return Err(StorageError::conflict(
                "Archive result window is still open",
            ));
        }
        self.origin.event(RequestTransition::ResultExpired(self))
    }
}

impl HistoryArchiveReadyResult {
    pub fn audit_window(
        &self,
        capture: &HistoryArchiveCapture,
    ) -> Result<HistoryArchiveResultWindow, StorageError> {
        if capture.task_id() != Some(self.task_id())
            || capture.receipt_scope() != Some(self.scope())
        {
            return Err(StorageError::conflict(
                "Archive result belongs to a different request",
            ));
        }
        Ok(HistoryArchiveResultWindow {
            origin: ArchiveRequestAudit::from(capture),
            ready_at: self.ready_at(),
            available_until: self.expires_at(),
        })
    }

    /// The publication transaction records the actual ready time and its persisted output deadline.
    pub fn ready_audit_event(
        &self,
        capture: &HistoryArchiveCapture,
    ) -> Result<HistoryArchiveRequestEvent, StorageError> {
        self.audit_window(capture)?.ready_event()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[rstest::rstest]
    #[case::before(-1, false)]
    #[case::at(0, true)]
    #[case::after(60, true)]
    fn result_expiry_occurs_at_the_published_deadline(#[case] offset: i64, #[case] due: bool) {
        let deadline = Utc::now();
        let window = HistoryArchiveResultWindow::from_stored(
            TaskIdentity::generate(),
            PrincipalIdentity::generate(),
            ResourceIdentity::generate(),
            deadline - Duration::hours(48),
            deadline,
        )
        .unwrap();
        let fact = window.expired_event(deadline + Duration::seconds(offset));
        if due {
            let event = fact.unwrap().for_current_collection(None).unwrap();
            assert_eq!(event.occurred_at(), Some(deadline));
            assert_eq!(event.actor_kind(), ActorKind::System);
        } else {
            assert!(fact.is_err());
        }
    }

    #[test]
    fn an_earlier_execution_deadline_is_attributed_to_the_system() {
        let request = ArchiveRequestAudit {
            operation: Uuid::new_v4(),
            principal: PrincipalIdentity::generate(),
            collection: ResourceIdentity::generate(),
        };
        let fact = request
            .event(RequestTransition::Stopped {
                at: Utc::now(),
                actor: ActorKind::User,
                cancelled_by: Some(PrincipalIdentity::generate()),
                reason: TaskStopReason::DeadlineExceeded,
            })
            .unwrap()
            .for_current_collection(None)
            .unwrap();
        let lifecycle = &fact.metadata()["lifecycle"];
        assert_eq!(fact.actor_kind(), ActorKind::System);
        assert!(lifecycle["attribution"]["actor_principal_uuid"].is_null());
        assert_eq!(
            lifecycle["state"],
            json!({"outcome":"cancelled", "reasons":["deadline"]})
        );
    }
}
