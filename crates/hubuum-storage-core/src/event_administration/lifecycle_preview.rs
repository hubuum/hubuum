//! Construct collection-scoped webhook views of committed lifecycle facts.
use super::{StorageEventNotificationInput, StorageEventSink, StorageEventSubscription};
use crate::{LifecycleAuditMembership, StorageError, history_lifecycle::event_identity};
use chrono::{DateTime, Utc};
use hubuum_domain::{ResourceIdentity, TaskIdentity};
use hubuum_events_core::{Action, ActorKind, EntityType, EventEnvelope};
use serde_json::{Value, json};
use uuid::Uuid;

const INTEGRITY_FAILED: &str = "lifecycle.archive.integrity_failed";

fn unavailable() -> StorageError {
    StorageError::invalid_input("Lifecycle notification preview unavailable")
}

// A verified result can report a single confirmed source failure. Keep
// diagnostic text and any future audit-only reasons out of templates.
fn integrity_reason(reasons: &Value) -> Result<&'static str, StorageError> {
    let Some([reason]) = reasons.as_array().map(Vec::as_slice) else {
        return Err(unavailable());
    };
    match reason.as_str() {
        Some("verification_failed") => Ok("verification_failed"),
        Some("evidence_unavailable") => Ok("evidence_unavailable"),
        _ => Err(unavailable()),
    }
}

impl StorageEventNotificationInput {
    /// Select the evidence to resolve under the current sink grant. An integrity
    /// finding belongs to the read request even though its name is in the archive
    /// family. The preview constructor still checks eligibility and identity.
    pub fn uses_archive_request_scope(audit: &EventEnvelope) -> bool {
        audit.entity_type() == EntityType::Lifecycle
            && audit.metadata()["lifecycle"]["name"]
                .as_str()
                .is_some_and(|name| {
                    name == INTEGRITY_FAILED || name.starts_with("lifecycle.data_request.")
                })
    }

    /// The adapter resolves the original protected membership against the
    /// subscription's current collection before constructing the preview.
    pub fn for_movement_preview(
        sink: StorageEventSink,
        subscription: StorageEventSubscription,
        audit: &EventEnvelope,
        membership: &LifecycleAuditMembership,
    ) -> Result<Self, StorageError> {
        let lifecycle = &audit.metadata()["lifecycle"];
        let name = match lifecycle["name"].as_str() {
            Some("lifecycle.archive.published") => "lifecycle.archive.published",
            Some("lifecycle.archive.source_retired") => "lifecycle.archive.source_retired",
            _ => return Err(unavailable()),
        };
        if audit.action() != Action::Updated
            || audit.actor_kind() != ActorKind::Worker
            || event_identity(membership.membership(), name).as_uuid() != audit.event_id()
            || lifecycle["operation_id"] != json!(membership.operation())
            || lifecycle["state"]["outcome"] != "committed"
            || lifecycle["state"]["reasons"]
                .as_array()
                .is_none_or(|reasons| !reasons.is_empty())
            || membership.targets().len() != 1
            || lifecycle["counts"]["versions"] != 1
        {
            return Err(unavailable());
        }
        let revision = lifecycle["operation_revision"]
            .as_str()
            .ok_or_else(unavailable)?;
        if revision.len() > 19
            || revision.starts_with('0')
            || revision.is_empty()
            || !revision.bytes().all(|byte| byte.is_ascii_digit())
        {
            return Err(unavailable());
        }
        let logical_bytes = lifecycle["counts"]["logical_bytes"]
            .as_u64()
            .filter(|bytes| *bytes <= 9_007_199_254_740_991)
            .ok_or_else(unavailable)?;
        Self::from_lifecycle_preview(
            sink,
            subscription,
            audit,
            membership.collection(),
            json!({
                "contract_version":1, "projection":"sink", "name":name,
                "operation_id":membership.operation(), "operation_revision":revision,
                "scope":{"kind":"collection","collection_uuid":membership.collection()},
                "state":{"outcome":"committed","reasons":[]},
                "counts":{"versions":1,"logical_bytes":logical_bytes,"physical_bytes":null,"transferred_bytes":null},
                "availability":null
            }),
        )
    }

    /// The adapter resolves the subscription's current collection UUID under the
    /// same grant check as the preview. A request belongs to exactly one collection.
    pub fn for_archive_request_preview(
        sink: StorageEventSink,
        subscription: StorageEventSubscription,
        audit: &EventEnvelope,
        current: ResourceIdentity,
    ) -> Result<Self, StorageError> {
        let lifecycle = &audit.metadata()["lifecycle"];
        let name = lifecycle["name"].as_str().ok_or_else(unavailable)?;
        let reasons = &lifecycle["state"]["reasons"];
        let (revision, outcome, reason) = match (name, audit.action(), audit.actor_kind()) {
            ("lifecycle.data_request.requested", Action::Queued, ActorKind::User) => {
                ("1", "committed", None)
            }
            (INTEGRITY_FAILED, Action::Failed, ActorKind::Worker) => {
                ("5", "failed", Some(integrity_reason(reasons)?))
            }
            ("lifecycle.data_request.ready", Action::Succeeded, ActorKind::Worker) => {
                ("6", "committed", None)
            }
            ("lifecycle.data_request.result_expired", Action::Updated, ActorKind::System) => {
                ("7", "committed", None)
            }
            ("lifecycle.data_request.failed", Action::Failed, ActorKind::Worker) => {
                ("6", "failed", None)
            }
            ("lifecycle.data_request.cancelled", Action::Cancelled, actor) => {
                let reason = match reasons.as_array().map(Vec::as_slice) {
                    Some([value]) if value == "deadline" && actor == ActorKind::System => {
                        "deadline"
                    }
                    Some([value]) if value == "cancel_requested" => "cancel_requested",
                    _ => return Err(unavailable()),
                };
                ("6", "cancelled", Some(reason))
            }
            _ => return Err(unavailable()),
        };
        let operation: TaskIdentity = lifecycle["operation_id"]
            .as_str()
            .ok_or_else(unavailable)?
            .parse()
            .map_err(|_| unavailable())?;
        let expected_reasons: Vec<_> = reason.into_iter().collect();
        if event_identity(Uuid::from_bytes(*operation.as_bytes()), name).as_uuid()
            != audit.event_id()
            || lifecycle["operation_revision"] != revision
            || lifecycle["state"]["outcome"] != outcome
            || reasons != &json!(expected_reasons)
        {
            return Err(unavailable());
        }
        let availability = if matches!(
            name,
            "lifecycle.data_request.ready" | "lifecycle.data_request.result_expired"
        ) {
            let window = &lifecycle["availability"];
            let instant = |key: &str| {
                window[key]
                    .as_str()
                    .and_then(|value| value.parse::<DateTime<Utc>>().ok())
                    .ok_or_else(unavailable)
            };
            let ready = instant("ready_at")?;
            let until = instant("available_until")?;
            if until <= ready {
                return Err(unavailable());
            }
            json!({"ready_at":ready,"available_until":until})
        } else {
            Value::Null
        };
        Self::from_lifecycle_preview(
            sink,
            subscription,
            audit,
            current,
            json!({
                "contract_version":1, "projection":"sink","name":name,
                "operation_id":operation,"operation_revision":revision,
                "scope":{"kind":"collection","collection_uuid":current},
                "state":{"outcome":outcome,"reasons":expected_reasons},
                "counts":{"versions":null,"logical_bytes":null,"physical_bytes":null,"transferred_bytes":null},
                "availability":availability
            }),
        )
    }

    fn from_lifecycle_preview(
        sink: StorageEventSink,
        subscription: StorageEventSubscription,
        audit: &EventEnvelope,
        current: ResourceIdentity,
        fields: Value,
    ) -> Result<Self, StorageError> {
        let collection = subscription
            .scope()
            .collection_id()
            .ok_or_else(unavailable)?;
        let lifecycle = &audit.metadata()["lifecycle"];
        if sink.id() != subscription.sink_id()
            || audit.entity_type() != EntityType::Lifecycle
            || audit.schema_version() != 1
            || audit.collection_id() != Some(collection)
            || lifecycle["contract_version"] != 1
            || lifecycle["projection"] != "audit"
            || lifecycle["scope"]["kind"] != "collection"
            || lifecycle["scope"]["collection_uuid"] != json!(current)
        {
            return Err(unavailable());
        }
        let event = EventEnvelope::builder()
            .id(audit.id())
            .event_id(audit.event_id())
            .occurred_at(audit.occurred_at())
            .entity_type(EntityType::Lifecycle)
            .action(audit.action())
            .actor_kind(audit.actor_kind())
            .collection_id(Some(collection))
            .summary("Lifecycle state changed".into())
            .metadata(json!({"lifecycle":fields}))
            .try_build()
            .map_err(|_| unavailable())?;
        Ok(Self {
            sink,
            subscription,
            event,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;

    #[rstest]
    #[case::missing(json!(null))]
    #[case::scalar(json!("verification_failed"))]
    #[case::empty(json!([]))]
    #[case::unconfirmed(json!(["provider_unavailable"]))]
    #[case::diagnostic(json!(["private provider diagnostic"]))]
    #[case::extra(json!(["verification_failed", "private provider diagnostic"]))]
    #[case::ambiguous(json!(["verification_failed", "evidence_unavailable"]))]
    fn refuses_unconfirmed_or_ambiguous_integrity_reasons(#[case] reasons: Value) {
        assert!(integrity_reason(&reasons).is_err());
    }
}
