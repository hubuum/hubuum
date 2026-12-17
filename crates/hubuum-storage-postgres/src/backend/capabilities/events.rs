use super::super::*;
use hubuum_domain::ResourceIdentity;
use hubuum_events_core::EventSubscriptionScope;
use hubuum_storage_core::LifecycleAuditMembership;
use hubuum_storage_core::StorageEventDeliveryDisposition;
use hubuum_storage_core::StorageHistoryCollectionScope;
use hubuum_storage_core::{LifecycleDeliveryChange, LifecycleDeliverySlot};
use hubuum_storage_core::{StorageAuthorizedEventSink, StorageEventSinkGrantChange};
use hubuum_storage_core::{StorageEventNotificationInput, StorageEventNotificationSelection};

#[async_trait]
impl EventHealthStorage for PostgresStorage {
    async fn get_event_delivery_health(
        &self,
    ) -> Result<StorageEventDeliveryHealthSnapshot, StorageError> {
        crate::operations::event_observability::load_event_delivery_health(self.runtime())
            .await
            .map_err(StorageError::from)
    }
}

#[async_trait]
impl AuditEventStorage for PostgresStorage {
    async fn read_archive_movement_membership(
        &self,
        event: uuid::Uuid,
        scope: StorageHistoryCollectionScope,
    ) -> Result<Option<LifecycleAuditMembership>, StorageError> {
        crate::operations::event_audit::read_archive_movement_membership(
            self.runtime(),
            event,
            scope,
        )
        .await
        .map_err(StorageError::from)
    }

    async fn read_protected_erasure_membership(
        &self,
        event: uuid::Uuid,
    ) -> Result<Option<ProtectedErasureMembership>, StorageError> {
        crate::operations::event_audit::read_protected_erasure_membership(self.runtime(), event)
            .await
            .map_err(StorageError::from)
    }
    async fn list_audit_events(
        &self,
        query: StorageAuditEventListQuery,
    ) -> Result<StoragePage<StorageAuditEvent>, StorageError> {
        crate::operations::event_audit::list_audit_events(self.runtime(), query)
            .await
            .map_err(StorageError::from)
    }
}

#[async_trait]
impl EventConfigurationStorage for PostgresStorage {
    async fn resolve_event_sink_use(
        &self,
        collection_id: CollectionId,
        sink_id: EventSinkId,
    ) -> Result<StorageAuthorizedEventSink, StorageError> {
        let sink = self.get_event_sink(sink_id).await?;
        let granted = self
            .list_event_sink_collections(sink_id)
            .await?
            .contains(&collection_id);
        StorageAuthorizedEventSink::try_new(collection_id, sink, granted)
    }
    async fn list_event_sink_collections(
        &self,
        sink_id: EventSinkId,
    ) -> Result<Vec<CollectionId>, StorageError> {
        crate::operations::event_sink_access::list_event_sink_collections(self.runtime(), sink_id)
            .await
            .map_err(Into::into)
    }
    async fn change_event_sink_grant(
        &self,
        request: StorageEventSinkGrantChange,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        crate::operations::event_sink_access::change_event_sink_grant(self.runtime(), request)
            .await
            .map_err(Into::into)
    }

    async fn count_enabled_event_sinks(&self) -> Result<i64, StorageError> {
        crate::operations::event_subscription::count_enabled_event_sinks(self.runtime())
            .await
            .map_err(StorageError::from)
    }

    async fn list_event_sinks(
        &self,
        query: StorageEventSinkListQuery,
    ) -> Result<StoragePage<StorageEventSink>, StorageError> {
        crate::operations::event_subscription::list_event_sinks(self.runtime(), query)
            .await
            .map_err(StorageError::from)
    }

    async fn get_event_sink(&self, sink_id: EventSinkId) -> Result<StorageEventSink, StorageError> {
        crate::operations::event_subscription::get_event_sink(self.runtime(), sink_id.id())
            .await
            .map_err(StorageError::from)
    }

    async fn create_event_sink(
        &self,
        request: StorageEventSinkCreate,
    ) -> Result<StorageMutationOutcome<StorageEventSink>, StorageError> {
        crate::operations::event_subscription::create_event_sink(self.runtime(), request)
            .await
            .map_err(StorageError::from)
    }

    async fn update_event_sink(
        &self,
        request: StorageEventSinkUpdate,
    ) -> Result<StorageMutationOutcome<StorageEventSink>, StorageError> {
        crate::operations::event_subscription::update_event_sink(self.runtime(), request)
            .await
            .map_err(StorageError::from)
    }

    async fn delete_event_sink(
        &self,
        request: StorageEventSinkDelete,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        crate::operations::event_subscription::delete_event_sink(self.runtime(), request)
            .await
            .map_err(StorageError::from)
    }

    async fn list_event_subscriptions(
        &self,
        query: StorageEventSubscriptionListQuery,
    ) -> Result<StoragePage<StorageEventSubscription>, StorageError> {
        crate::operations::event_subscription::list_event_subscriptions(self.runtime(), query)
            .await
            .map_err(StorageError::from)
    }

    async fn get_event_subscription(
        &self,
        scope: EventSubscriptionScope,
        subscription_id: EventSubscriptionId,
    ) -> Result<StorageEventSubscription, StorageError> {
        crate::operations::event_subscription::get_event_subscription(
            self.runtime(),
            scope.collection_id().map(CollectionId::id),
            subscription_id.id(),
        )
        .await
        .map_err(StorageError::from)
    }

    async fn create_event_subscription(
        &self,
        request: StorageEventSubscriptionCreate,
    ) -> Result<StorageMutationOutcome<StorageEventSubscription>, StorageError> {
        crate::operations::event_subscription::create_event_subscription(self.runtime(), request)
            .await
            .map_err(StorageError::from)
    }

    async fn update_event_subscription(
        &self,
        request: StorageEventSubscriptionUpdate,
    ) -> Result<StorageMutationOutcome<StorageEventSubscription>, StorageError> {
        crate::operations::event_subscription::update_event_subscription(self.runtime(), request)
            .await
            .map_err(StorageError::from)
    }

    async fn delete_event_subscription(
        &self,
        request: StorageEventSubscriptionDelete,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        crate::operations::event_subscription::delete_event_subscription(self.runtime(), request)
            .await
            .map_err(StorageError::from)
    }
}

#[async_trait]
impl EventDeliveryAdministrationStorage for PostgresStorage {
    async fn load_event_notification(
        &self,
        selection: StorageEventNotificationSelection,
    ) -> Result<StorageEventNotificationInput, StorageError> {
        crate::operations::event_subscription::load_event_notification(self.runtime(), selection)
            .await
            .map_err(StorageError::from)
    }

    async fn enqueue_event_notification_test(
        &self,
        selection: StorageEventNotificationSelection,
        context: EventContext,
    ) -> Result<StorageMutationOutcome<StorageEventDelivery>, StorageError> {
        crate::operations::event_subscription::enqueue_event_notification_test(
            self.runtime(),
            selection,
            context,
        )
        .await
        .map_err(StorageError::from)
    }

    async fn list_event_deliveries(
        &self,
        query: StorageEventDeliveryListQuery,
    ) -> Result<StoragePage<StorageEventDelivery>, StorageError> {
        crate::operations::event_delivery::list_event_deliveries(self.runtime(), query)
            .await
            .map_err(StorageError::from)
    }

    async fn get_event_delivery(
        &self,
        delivery_id: EventDeliveryId,
    ) -> Result<StorageEventDelivery, StorageError> {
        crate::operations::event_delivery::get_event_delivery(self.runtime(), delivery_id.id())
            .await
            .map_err(StorageError::from)
    }

    async fn release_event_delivery_for_retry(
        &self,
        delivery_id: EventDeliveryId,
    ) -> Result<StorageEventDelivery, StorageError> {
        crate::operations::event_delivery::release_event_delivery_for_retry(
            self.runtime(),
            delivery_id.id(),
        )
        .await
        .map_err(StorageError::from)
    }

    async fn mark_event_delivery_dead(
        &self,
        delivery_id: EventDeliveryId,
    ) -> Result<StorageEventDelivery, StorageError> {
        crate::operations::event_delivery::mark_event_delivery_dead(
            self.runtime(),
            delivery_id.id(),
        )
        .await
        .map_err(StorageError::from)
    }
}

#[async_trait]
impl EventDeliveryWorkerStorage for PostgresStorage {
    async fn claim_event_delivery_batch(
        &self,
        settings: EventDeliverySettings,
    ) -> Result<StorageEventDeliveryBatch, StorageError> {
        crate::operations::event_delivery::claim_event_delivery_batch(self.runtime(), settings)
            .await
            .map_err(StorageError::from)
    }

    async fn begin_event_delivery(
        &self,
        claim: &StorageEventDeliveryClaim,
    ) -> Result<Option<StorageEventDeliveryLease>, StorageError> {
        crate::operations::event_delivery::begin_event_delivery(self.runtime(), claim)
            .await
            .map_err(StorageError::from)
    }

    async fn finish_event_delivery(
        &self,
        claim: &StorageEventDeliveryClaim,
        disposition: StorageEventDeliveryDisposition,
    ) -> Result<(), StorageError> {
        crate::operations::event_delivery::finish_event_delivery(self.runtime(), claim, disposition)
            .await
            .map_err(StorageError::from)
    }

    async fn mark_event_delivery_succeeded(
        &self,
        claim: &StorageEventDeliveryClaim,
    ) -> Result<(), StorageError> {
        crate::operations::event_delivery::mark_event_delivery_succeeded(self.runtime(), claim)
            .await
            .map_err(StorageError::from)
    }

    async fn mark_event_delivery_failed(
        &self,
        claim: &StorageEventDeliveryClaim,
        settings: EventDeliverySettings,
        error: &str,
    ) -> Result<(), StorageError> {
        crate::operations::event_delivery::mark_event_delivery_failed(
            self.runtime(),
            claim,
            settings,
            error,
        )
        .await
        .map_err(StorageError::from)
    }
}

#[async_trait]
impl EventFanoutStorage for PostgresStorage {
    async fn change_lifecycle_delivery(
        &self,
        subscription: ResourceIdentity,
        change: LifecycleDeliveryChange,
    ) -> Result<(), StorageError> {
        crate::operations::lifecycle_delivery::change(self.runtime(), subscription, change)
            .await
            .map_err(Into::into)
    }
    async fn lifecycle_delivery_slot(
        &self,
        subscription: ResourceIdentity,
    ) -> Result<Option<LifecycleDeliverySlot>, StorageError> {
        crate::operations::lifecycle_delivery::read(self.runtime(), subscription)
            .await
            .map_err(Into::into)
    }

    async fn process_event_fanout_batch(
        &self,
        settings: EventFanoutSettings,
    ) -> Result<StorageEventFanoutOutcome, StorageError> {
        crate::operations::event_fanout::process_event_fanout_batch(self.runtime(), settings)
            .await
            .map_err(StorageError::from)
    }
}

#[async_trait]
impl EventRetentionStorage for PostgresStorage {
    async fn claim_event_retention_batch(
        &self,
        settings: EventRetentionSettings,
    ) -> Result<Option<StorageEventRetentionBatch>, StorageError> {
        crate::operations::event_retention::claim_event_retention_batch(self.runtime(), settings)
            .await
            .map_err(StorageError::from)
    }

    async fn complete_event_retention_batch(
        &self,
        batch_id: StorageEventRetentionBatchId,
    ) -> Result<StorageEventRetentionSummary, StorageError> {
        crate::operations::event_retention::complete_event_retention_batch(self.runtime(), batch_id)
            .await
            .map_err(StorageError::from)
    }
}
