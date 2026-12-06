use super::*;
use hubuum_domain::{CollectionId, EventSinkId, EventSubscriptionId};
use hubuum_events_core::{Action, EntityType, EventSubscriptionScope};

pub(super) struct ArchivePreviewSink {
    pub(super) sink: EventSinkId,
    pub(super) subscription: EventSubscriptionId,
    collection: CollectionId,
}

async fn change_grant(
    storage: &StorageHandle,
    sink: EventSinkId,
    collection: CollectionId,
    action: EventSinkGrantAction,
) {
    storage
        .change_event_sink_grant(StorageEventSinkGrantChange::new(
            sink,
            collection,
            action,
            EventContext::system(),
        ))
        .await
        .unwrap()
        .into_value();
}

impl ArchivePreviewSink {
    pub(super) async fn new(storage: &StorageHandle, collection: CollectionId) -> Self {
        let scope = EventSubscriptionScope::Collection(collection);
        let sink = storage
            .create_event_sink(
                StorageEventSinkCreate::builder(
                    prefix("archive_preview"),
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
        change_grant(storage, sink.id(), collection, EventSinkGrantAction::Grant).await;
        let sub = storage
            .create_event_subscription(
                StorageEventSubscriptionCreate::builder(
                    scope,
                    sink.id(),
                    prefix("archive_subscription"),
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
        Self {
            sink: sink.id(),
            subscription: sub.id(),
            collection,
        }
    }
    pub(super) async fn revoke(&self, storage: &StorageHandle) {
        change_grant(
            storage,
            self.sink,
            self.collection,
            EventSinkGrantAction::Revoke,
        )
        .await;
    }
    pub(super) async fn cleanup(self, storage: &StorageHandle) {
        storage
            .delete_event_subscription(StorageEventSubscriptionDelete::new(
                EventSubscriptionScope::Collection(self.collection),
                self.subscription,
                EventContext::system(),
            ))
            .await
            .unwrap()
            .into_value();
        storage
            .delete_event_sink(StorageEventSinkDelete::new(
                self.sink,
                EventContext::system(),
            ))
            .await
            .unwrap()
            .into_value();
    }
}
