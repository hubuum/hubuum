use super::*;
use hubuum_domain::ResourceIdentity;
use hubuum_events_core::EventSubscriptionScope;
use hubuum_storage_core::StorageHistoryCollectionScope;
use hubuum_storage_core::{
    LifecycleAuditMembership, ProtectedErasureMembership, StorageEventDeliveryDisposition,
};
use hubuum_storage_core::{LifecycleDeliveryChange, LifecycleDeliverySlot};
use hubuum_storage_core::{StorageAuthorizedEventSink, StorageEventSinkGrantChange};
use hubuum_storage_core::{StorageEventNotificationInput, StorageEventNotificationSelection};

#[async_trait]
impl EventHealthStorage for StorageHandle {
    async fn get_event_delivery_health(
        &self,
    ) -> Result<StorageEventDeliveryHealthSnapshot, StorageError> {
        observed_backend!(self, EventHealth, get_event_delivery_health())
    }
}

#[async_trait]
impl AuditEventStorage for StorageHandle {
    async fn read_archive_movement_membership(
        &self,
        event: uuid::Uuid,
        scope: StorageHistoryCollectionScope,
    ) -> Result<Option<LifecycleAuditMembership>, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::AuditEvent,
            "read_archive_movement_membership",
            async {
                dispatch_backend!(self, |backend| backend
                    .read_archive_movement_membership(event, scope)
                    .await)
            },
        )
        .await
    }

    async fn read_protected_erasure_membership(
        &self,
        event: uuid::Uuid,
    ) -> Result<Option<ProtectedErasureMembership>, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::AuditEvent,
            "read_protected_erasure_membership",
            async {
                dispatch_backend!(self, |backend| backend
                    .read_protected_erasure_membership(event)
                    .await)
            },
        )
        .await
    }

    async fn list_audit_events(
        &self,
        query: StorageAuditEventListQuery,
    ) -> Result<StoragePage<StorageAuditEvent>, StorageError> {
        observed_backend!(self, AuditEvent, list_audit_events(query))
    }
}

#[async_trait]
impl EventConfigurationStorage for StorageHandle {
    async fn resolve_event_sink_use(
        &self,
        collection_id: CollectionId,
        sink_id: EventSinkId,
    ) -> Result<StorageAuthorizedEventSink, StorageError> {
        observed_backend!(
            self,
            EventConfiguration,
            resolve_event_sink_use(collection_id, sink_id)
        )
    }
    async fn list_event_sink_collections(
        &self,
        sink_id: EventSinkId,
    ) -> Result<Vec<CollectionId>, StorageError> {
        observed_backend!(
            self,
            EventConfiguration,
            list_event_sink_collections(sink_id)
        )
    }
    async fn change_event_sink_grant(
        &self,
        request: StorageEventSinkGrantChange,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        observed_backend!(self, EventConfiguration, change_event_sink_grant(request))
    }

    async fn count_enabled_event_sinks(&self) -> Result<i64, StorageError> {
        observed_backend!(self, EventConfiguration, count_enabled_event_sinks())
    }

    async fn list_event_sinks(
        &self,
        query: StorageEventSinkListQuery,
    ) -> Result<StoragePage<StorageEventSink>, StorageError> {
        observed_backend!(self, EventConfiguration, list_event_sinks(query))
    }

    async fn get_event_sink(&self, sink_id: EventSinkId) -> Result<StorageEventSink, StorageError> {
        observed_backend!(self, EventConfiguration, get_event_sink(sink_id))
    }

    async fn create_event_sink(
        &self,
        request: StorageEventSinkCreate,
    ) -> Result<StorageMutationOutcome<StorageEventSink>, StorageError> {
        observed_backend!(self, EventConfiguration, create_event_sink(request))
    }

    async fn update_event_sink(
        &self,
        request: StorageEventSinkUpdate,
    ) -> Result<StorageMutationOutcome<StorageEventSink>, StorageError> {
        observed_backend!(self, EventConfiguration, update_event_sink(request))
    }

    async fn delete_event_sink(
        &self,
        request: StorageEventSinkDelete,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        observed_backend!(self, EventConfiguration, delete_event_sink(request))
    }

    async fn list_event_subscriptions(
        &self,
        query: StorageEventSubscriptionListQuery,
    ) -> Result<StoragePage<StorageEventSubscription>, StorageError> {
        observed_backend!(self, EventConfiguration, list_event_subscriptions(query))
    }

    async fn get_event_subscription(
        &self,
        scope: EventSubscriptionScope,
        subscription_id: EventSubscriptionId,
    ) -> Result<StorageEventSubscription, StorageError> {
        observed_backend!(
            self,
            EventConfiguration,
            get_event_subscription(scope, subscription_id)
        )
    }

    async fn create_event_subscription(
        &self,
        request: StorageEventSubscriptionCreate,
    ) -> Result<StorageMutationOutcome<StorageEventSubscription>, StorageError> {
        observed_backend!(self, EventConfiguration, create_event_subscription(request))
    }

    async fn update_event_subscription(
        &self,
        request: StorageEventSubscriptionUpdate,
    ) -> Result<StorageMutationOutcome<StorageEventSubscription>, StorageError> {
        observed_backend!(self, EventConfiguration, update_event_subscription(request))
    }

    async fn delete_event_subscription(
        &self,
        request: StorageEventSubscriptionDelete,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        observed_backend!(self, EventConfiguration, delete_event_subscription(request))
    }
}

#[async_trait]
impl EventDeliveryAdministrationStorage for StorageHandle {
    async fn load_event_notification(
        &self,
        selection: StorageEventNotificationSelection,
    ) -> Result<StorageEventNotificationInput, StorageError> {
        observed_backend!(
            self,
            EventDeliveryAdministration,
            load_event_notification(selection)
        )
    }

    async fn enqueue_event_notification_test(
        &self,
        selection: StorageEventNotificationSelection,
        context: EventContext,
    ) -> Result<StorageMutationOutcome<StorageEventDelivery>, StorageError> {
        observed_backend!(
            self,
            EventDeliveryAdministration,
            enqueue_event_notification_test(selection, context)
        )
    }

    async fn list_event_deliveries(
        &self,
        query: StorageEventDeliveryListQuery,
    ) -> Result<StoragePage<StorageEventDelivery>, StorageError> {
        observed_backend!(
            self,
            EventDeliveryAdministration,
            list_event_deliveries(query)
        )
    }

    async fn get_event_delivery(
        &self,
        delivery_id: EventDeliveryId,
    ) -> Result<StorageEventDelivery, StorageError> {
        observed_backend!(
            self,
            EventDeliveryAdministration,
            get_event_delivery(delivery_id)
        )
    }

    async fn release_event_delivery_for_retry(
        &self,
        delivery_id: EventDeliveryId,
    ) -> Result<StorageEventDelivery, StorageError> {
        observed_backend!(
            self,
            EventDeliveryAdministration,
            release_event_delivery_for_retry(delivery_id)
        )
    }

    async fn mark_event_delivery_dead(
        &self,
        delivery_id: EventDeliveryId,
    ) -> Result<StorageEventDelivery, StorageError> {
        observed_backend!(
            self,
            EventDeliveryAdministration,
            mark_event_delivery_dead(delivery_id)
        )
    }
}

#[async_trait]
impl EventDeliveryWorkerStorage for StorageHandle {
    async fn claim_event_delivery_batch(
        &self,
        settings: EventDeliverySettings,
    ) -> Result<StorageEventDeliveryBatch, StorageError> {
        observed_backend!(
            self,
            EventDeliveryWorker,
            claim_event_delivery_batch(settings)
        )
    }

    async fn begin_event_delivery(
        &self,
        claim: &StorageEventDeliveryClaim,
    ) -> Result<Option<StorageEventDeliveryLease>, StorageError> {
        observed_backend!(self, EventDeliveryWorker, begin_event_delivery(claim))
    }

    async fn finish_event_delivery(
        &self,
        claim: &StorageEventDeliveryClaim,
        disposition: StorageEventDeliveryDisposition,
    ) -> Result<(), StorageError> {
        observed_backend!(
            self,
            EventDeliveryWorker,
            finish_event_delivery(claim, disposition)
        )
    }

    async fn mark_event_delivery_succeeded(
        &self,
        claim: &StorageEventDeliveryClaim,
    ) -> Result<(), StorageError> {
        observed_backend!(
            self,
            EventDeliveryWorker,
            mark_event_delivery_succeeded(claim)
        )
    }

    async fn mark_event_delivery_failed(
        &self,
        claim: &StorageEventDeliveryClaim,
        settings: EventDeliverySettings,
        error: &str,
    ) -> Result<(), StorageError> {
        observed_backend!(
            self,
            EventDeliveryWorker,
            mark_event_delivery_failed(claim, settings, error)
        )
    }
}

#[async_trait]
impl EventFanoutStorage for StorageHandle {
    async fn change_lifecycle_delivery(
        &self,
        subscription: ResourceIdentity,
        change: LifecycleDeliveryChange,
    ) -> Result<(), StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::EventFanout,
            "change_lifecycle_delivery",
            async {
                dispatch_backend!(self, |backend| {
                    backend
                        .change_lifecycle_delivery(subscription, change)
                        .await
                })
            },
        )
        .await
    }
    async fn lifecycle_delivery_slot(
        &self,
        subscription: ResourceIdentity,
    ) -> Result<Option<LifecycleDeliverySlot>, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::EventFanout,
            "lifecycle_delivery_slot",
            async {
                dispatch_backend!(self, |backend| {
                    backend.lifecycle_delivery_slot(subscription).await
                })
            },
        )
        .await
    }

    async fn process_event_fanout_batch(
        &self,
        settings: EventFanoutSettings,
    ) -> Result<StorageEventFanoutOutcome, StorageError> {
        observed_backend!(self, EventFanout, process_event_fanout_batch(settings))
    }
}

#[async_trait]
impl EventRetentionStorage for StorageHandle {
    async fn claim_event_retention_batch(
        &self,
        settings: EventRetentionSettings,
    ) -> Result<Option<StorageEventRetentionBatch>, StorageError> {
        observed_backend!(self, EventRetention, claim_event_retention_batch(settings))
    }

    async fn complete_event_retention_batch(
        &self,
        batch_id: StorageEventRetentionBatchId,
    ) -> Result<StorageEventRetentionSummary, StorageError> {
        observed_backend!(
            self,
            EventRetention,
            complete_event_retention_batch(batch_id)
        )
    }
}
