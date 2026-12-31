//! System-only audit for the task that owns a scoped expiry pass.
//! Membership remains in the journal's separate collection-scoped events.
use super::*;
use crate::{StorageError, StorageTaskStatus};
use hubuum_events_core::{Action, ActorKind, AuditDocument, EntityType, NewEvent};
use hubuum_task_core::TaskStopReason;
use serde_json::json;

/// Commit this fact alongside the corresponding durable task transition.
/// Use the original task before redacting its payload during settlement.
#[derive(Clone, Copy, Debug)]
pub enum HistoryExpiryRunTransition {
    Requested,
    Started,
    Completed,
    Failed,
    Stopped {
        reason: TaskStopReason,
        actor: ActorKind,
    },
}

impl HistoryExpiryRunTransition {
    /// Warm transfers, migrations and legacy tasks without a scope binding do
    /// not establish a hot expiry run. Check before loading identity evidence.
    pub fn applies_to(task: &StorageTask) -> bool {
        task.kind() == StorageTaskKind::HistoryExpiry
            && matches!(
                task.metadata().map(|m| m.details()),
                Some(TaskMetadataDetails::HistoryExpiry {
                    admission_scope: Some(_),
                    ..
                })
            )
    }

    /// A replacement lease resumes the same run without another start.
    pub fn event(
        &self,
        task: &StorageTask,
        evidence: &StorageIdentityEvidence,
        at: DateTime<Utc>,
    ) -> Result<Option<NewEvent>, StorageError> {
        if !Self::applies_to(task) || (matches!(self, Self::Started) && task.attempt_count() > 1) {
            return Ok(None);
        }
        let checkpoint = HistoryExpiryTaskCheckpoint::from_task(task, evidence).map_err(|_| {
            StorageError::conflict("History expiry audit requires the original run binding")
        })?;
        if task
            .identity()
            .is_some_and(|id| id != checkpoint.task_identity())
        {
            return Err(StorageError::conflict(
                "History expiry audit differs from the task identity",
            ));
        }
        let payload = &checkpoint.0.payload;
        let operation = Uuid::from_bytes(*checkpoint.task_identity().as_bytes());
        let (initiator, policy_revision, mut trigger) = match payload.origin() {
            HistoryExpiryOrigin::Manual { principal } => (Some(*principal), None, "manual"),
            HistoryExpiryOrigin::Scheduled { initiator, policy } => (
                *initiator,
                policy.as_ref().map(HistoryPolicyReference::revision),
                "scheduled",
            ),
        };
        if payload.recovery.is_some() {
            trigger = "recovery";
        }
        let (name, action, summary, revision, actor, outcome) = match self {
            Self::Requested
                if task.status() == StorageTaskStatus::Queued && task.attempt_count() == 0 =>
            {
                (
                    "lifecycle.run.requested",
                    Action::Queued,
                    "History expiry run queued",
                    "1",
                    if matches!(payload.origin(), HistoryExpiryOrigin::Manual { .. })
                        && payload.recovery.is_none()
                    {
                        ActorKind::User
                    } else {
                        ActorKind::System
                    },
                    "committed",
                )
            }
            Self::Started
                if task.status() == StorageTaskStatus::Validating && task.attempt_count() == 1 =>
            {
                (
                    "lifecycle.run.started",
                    Action::Started,
                    "History expiry run claimed",
                    "2",
                    ActorKind::Worker,
                    "committed",
                )
            }
            Self::Completed if task.status().is_active() && checkpoint.finished() => (
                "lifecycle.run.completed",
                Action::Succeeded,
                "History expiry run completed",
                "3",
                ActorKind::Worker,
                "committed",
            ),
            Self::Failed if task.status().is_active() => (
                "lifecycle.run.failed",
                Action::Failed,
                "History expiry run failed",
                "3",
                ActorKind::Worker,
                "failed",
            ),
            Self::Stopped { reason, actor }
                if !task.status().is_terminal()
                    && task.control().stop_reason(at) == Some(*reason) =>
            {
                (
                    "lifecycle.run.cancelled",
                    Action::Cancelled,
                    "History expiry run stopped",
                    "3",
                    *actor,
                    "cancelled",
                )
            }
            _ => {
                return Err(StorageError::conflict(
                    "History expiry run transition differs from task state",
                ));
            }
        };
        let actor_principal = match self {
            Self::Requested if actor == ActorKind::User => initiator,
            Self::Stopped { .. } if actor == ActorKind::User => {
                evidence.principal_reference("/cancel_requested_by")
            }
            _ => None,
        };
        let reasons: &[&str] = match self {
            Self::Stopped {
                reason: TaskStopReason::Cancelled,
                ..
            } => &["cancel_requested"],
            Self::Stopped {
                reason: TaskStopReason::DeadlineExceeded,
                ..
            } => &["deadline"],
            _ => &[],
        };
        // Never advertise the provisional batch UUID generated for an empty
        // scan, or interpret partial progress as confirmed removal.
        let batch =
            (checkpoint.admitted() || checkpoint.removed_count() > 0).then(|| checkpoint.batch());
        let versions = matches!(self, Self::Completed).then(|| checkpoint.removed_count());
        let deletion = payload.application().revision();
        let document = AuditDocument::builder(summary).metadata(json!({"lifecycle":{
            "contract_version":1, "name":name, "projection":"audit",
            "operation_id":operation, "operation_revision":revision,
            "scope":{"kind":"system"},
            "attribution":{"actor_principal_uuid":actor_principal,
                "initiator_principal_uuid":initiator,"trigger":trigger},
            "authority":{"policy_id":null,"policy_revision":policy_revision,"review_id":null,
                "hold_generation":null,"deletion_generation":(deletion > 0).then(|| deletion.to_string())},
            "state":{"outcome":outcome,"reasons":reasons},
            "counts":{"versions":versions,"logical_bytes":null,"physical_bytes":null,"transferred_bytes":null},
            "run_id":checkpoint.original_run(),"batch_id":batch,"attempt_id":null,"caused_by_event_id":null,
            "observed_at":null,"availability":null,
            "copies":{"source_tier":null,"destination_tier":null,"destination_id":null,"artifact_id":null,
                "source_destination_id":null,"source_artifact_id":null},
            "evidence":{"membership":null,"verification_id":null,"receipt_id":null},"delivery":null
        }})).try_build().map_err(|error| StorageError::internal(error.to_string()))?;
        NewEvent::from_document(EntityType::Lifecycle, action, actor, document)
            .map(|event| Some(event.with_recorded_identity(event_identity(operation, name), at)))
            .map_err(|error| StorageError::internal(error.to_string()))
    }
}
