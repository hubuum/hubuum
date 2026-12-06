//! Preview a committed warm movement using only fields approved for notification.
use super::{StorageEventNotificationInput, StorageEventSink, StorageEventSubscription};
use crate::{LifecycleAuditMembership, StorageError, history_lifecycle::event_identity};
use hubuum_events_core::{Action, ActorKind, EntityType, EventEnvelope};
use serde_json::{Value, json};

impl StorageEventNotificationInput {
    /// The adapter resolves the original protected membership against the
    /// subscription's current collection before constructing the preview.
    pub fn for_movement_preview(
        sink: StorageEventSink,
        subscription: StorageEventSubscription,
        audit: &EventEnvelope,
        membership: &LifecycleAuditMembership,
    ) -> Result<Self, StorageError> {
        let unavailable = || StorageError::invalid_input("Archive movement preview unavailable");
        let collection = subscription
            .scope()
            .collection_id()
            .ok_or_else(unavailable)?;
        let lifecycle = &audit.metadata()["lifecycle"];
        let name = match lifecycle["name"].as_str() {
            Some("lifecycle.archive.published") => "lifecycle.archive.published",
            Some("lifecycle.archive.source_retired") => "lifecycle.archive.source_retired",
            _ => return Err(unavailable()),
        };
        if sink.id() != subscription.sink_id()
            || audit.entity_type() != EntityType::Lifecycle
            || audit.schema_version() != 1
            || audit.action() != Action::Updated
            || audit.actor_kind() != ActorKind::Worker
            || audit.collection_id() != Some(collection)
            || event_identity(membership.membership(), name).as_uuid() != audit.event_id()
            || lifecycle["contract_version"] != 1
            || lifecycle["projection"] != "audit"
            || lifecycle["operation_id"] != json!(membership.operation())
            || lifecycle["scope"]["kind"] != "collection"
            || lifecycle["scope"]["collection_uuid"] != json!(membership.collection())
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
        let event = EventEnvelope::builder()
            .id(audit.id())
            .event_id(audit.event_id())
            .occurred_at(audit.occurred_at())
            .entity_type(EntityType::Lifecycle)
            .action(Action::Updated)
            .actor_kind(ActorKind::Worker)
            .collection_id(Some(collection))
            .summary("Lifecycle state changed".into())
            .metadata(json!({"lifecycle":{
                "contract_version":1, "projection":"sink", "name":name,
                "operation_id":membership.operation(), "operation_revision":revision,
                "scope":{"kind":"collection","collection_uuid":membership.collection()},
                "state":{"outcome":"committed","reasons":[]},
                "counts":{"versions":1,"logical_bytes":logical_bytes,"physical_bytes":Value::Null,"transferred_bytes":Value::Null},
                "availability":Value::Null
            }}))
            .try_build()
            .map_err(|_| unavailable())?;
        Ok(Self {
            sink,
            subscription,
            event,
        })
    }
}
