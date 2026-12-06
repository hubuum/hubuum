use super::*;
use crate::models::EventNotificationRequest;
use crate::services::event_administration::preview_event_notification;
use hubuum_events_core::{Action, EntityType, EventSubscriptionScope};
use hubuum_storage_core::{
    EventConfigurationStorage, EventDeliveryAdministrationStorage, EventSinkGrantAction,
    StorageEventNotificationSelection, StorageEventSinkCreate, StorageEventSinkDelete,
    StorageEventSinkGrantChange, StorageEventSubscriptionCreate, StorageEventSubscriptionDelete,
};

pub(super) async fn check(source: &ArchiveSource, run: TaskIdentity) {
    let storage = &source.storage;
    let collection = source.capture.hot().unwrap().collection().id();
    let scope = EventSubscriptionScope::Collection(collection);
    let sink = storage
        .create_event_sink(
            StorageEventSinkCreate::builder(
                prefix("movement_preview"),
                "webhook",
                EventContext::system(),
            )
            .configuration(
                json!({"url_secret_ref":"preview_only", "body_template":"{{ event | tojson }}"}),
            )
            .enabled(false)
            .try_build()
            .unwrap(),
        )
        .await
        .unwrap()
        .into_value();
    let grant = async |action| {
        storage
            .change_event_sink_grant(StorageEventSinkGrantChange::new(
                sink.id(),
                collection,
                action,
                EventContext::system(),
            ))
            .await
            .unwrap()
            .into_value()
    };
    grant(EventSinkGrantAction::Grant).await;
    let sub = storage
        .create_event_subscription(
            StorageEventSubscriptionCreate::builder(
                scope,
                sink.id(),
                prefix("movement_subscription"),
                EventContext::system(),
            )
            .entity_types(vec![EntityType::Task])
            .actions(vec![Action::Failed])
            .enabled(false)
            .try_build()
            .unwrap(),
        )
        .await
        .unwrap()
        .into_value();
    let filter = LifecycleAuditFilter::new(None, Some(Uuid::from_bytes(*run.as_bytes()))).unwrap();
    let (phases, _) = storage
        .list_audit_events(StorageAuditEventListQuery::new(
            vec![collection],
            false,
            StorageAuditEventFilters::new().lifecycle(filter),
            QueryOptions::empty(),
        ))
        .await
        .unwrap()
        .into_parts();
    let mut allowed = Vec::new();
    for row in &phases {
        let event = row.as_parts().0;
        let request = EventNotificationRequest {
            subscription_id: sub.id(),
            event_id: event.event_id(),
        };
        let preview = preview_event_notification(storage, sink.id(), &request).await;
        let authority = &event.metadata()["lifecycle"];
        if !matches!(
            authority["name"].as_str(),
            Some("lifecycle.archive.published" | "lifecycle.archive.source_retired")
        ) {
            assert!(preview.is_err(), "pre-publication audit is ineligible");
            continue;
        }
        let document = preview.unwrap().payload;
        allowed.push((authority["name"].as_str().unwrap(), request.clone()));
        assert_eq!(
            document["metadata"],
            json!({"lifecycle":{
                "contract_version":1,"name":authority["name"],"projection":"sink",
                "scope":authority["scope"],"operation_id":authority["operation_id"],
                "operation_revision":authority["operation_revision"],"state":authority["state"],
                "counts":authority["counts"],"availability":null
            }})
        );
        assert_eq!(document["event_id"], json!(event.event_id()));
        assert_eq!(document["summary"], "Lifecycle state changed");
        assert_eq!(
            document["provenance"],
            json!({"actor":{"kind":"worker","principal":null},"initiator":null,"task_id":null})
        );
        for field in [
            "entity_id",
            "entity_name",
            "actor_user_id",
            "request_id",
            "correlation_id",
            "before",
            "after",
        ] {
            assert_eq!(document.get(field), Some(&serde_json::Value::Null));
        }
        assert!(document.to_string().len() <= 8192);
        let selection =
            StorageEventNotificationSelection::new(sink.id(), sub.id(), event.event_id());
        assert!(
            storage
                .enqueue_event_notification_test(selection, EventContext::system())
                .await
                .is_err()
        );
    }
    allowed.sort_by_key(|(name, _)| *name);
    assert_eq!(
        allowed.iter().map(|(name, _)| *name).collect::<Vec<_>>(),
        [
            "lifecycle.archive.published",
            "lifecycle.archive.source_retired"
        ]
    );
    grant(EventSinkGrantAction::Revoke).await;
    assert!(
        preview_event_notification(storage, sink.id(), &allowed[0].1)
            .await
            .is_err()
    );
    storage
        .delete_event_subscription(StorageEventSubscriptionDelete::new(
            scope,
            sub.id(),
            EventContext::system(),
        ))
        .await
        .unwrap()
        .into_value();
    storage
        .delete_event_sink(StorageEventSinkDelete::new(
            sink.id(),
            EventContext::system(),
        ))
        .await
        .unwrap()
        .into_value();
}
