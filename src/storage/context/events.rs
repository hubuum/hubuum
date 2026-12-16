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
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::EventHealth,
            "get_event_delivery_health",
            async {
                dispatch_backend!(self, |backend| {
                    backend.get_event_delivery_health().await
                })
            },
        )
        .await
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
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::AuditEvent,
            "list_audit_events",
            async { dispatch_backend!(self, |backend| { backend.list_audit_events(query).await }) },
        )
        .await
    }
}

#[async_trait]
impl EventConfigurationStorage for StorageHandle {
    async fn resolve_event_sink_use(
        &self,
        collection_id: CollectionId,
        sink_id: EventSinkId,
    ) -> Result<StorageAuthorizedEventSink, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::EventConfiguration,
            "resolve_event_sink_use",
            async {
                dispatch_backend!(self, |backend| {
                    backend.resolve_event_sink_use(collection_id, sink_id).await
                })
            },
        )
        .await
    }
    async fn list_event_sink_collections(
        &self,
        sink_id: EventSinkId,
    ) -> Result<Vec<CollectionId>, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::EventConfiguration,
            "list_event_sink_collections",
            async {
                dispatch_backend!(self, |backend| {
                    backend.list_event_sink_collections(sink_id).await
                })
            },
        )
        .await
    }
    async fn change_event_sink_grant(
        &self,
        request: StorageEventSinkGrantChange,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::EventConfiguration,
            "change_event_sink_grant",
            async {
                dispatch_backend!(self, |backend| {
                    backend.change_event_sink_grant(request).await
                })
            },
        )
        .await
    }

    async fn count_enabled_event_sinks(&self) -> Result<i64, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::EventConfiguration,
            "count_enabled_event_sinks",
            async {
                dispatch_backend!(self, |backend| {
                    backend.count_enabled_event_sinks().await
                })
            },
        )
        .await
    }

    async fn list_event_sinks(
        &self,
        query: StorageEventSinkListQuery,
    ) -> Result<StoragePage<StorageEventSink>, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::EventConfiguration,
            "list_event_sinks",
            async { dispatch_backend!(self, |backend| { backend.list_event_sinks(query).await }) },
        )
        .await
    }

    async fn get_event_sink(&self, sink_id: EventSinkId) -> Result<StorageEventSink, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::EventConfiguration,
            "get_event_sink",
            async { dispatch_backend!(self, |backend| { backend.get_event_sink(sink_id).await }) },
        )
        .await
    }

    async fn create_event_sink(
        &self,
        request: StorageEventSinkCreate,
    ) -> Result<StorageMutationOutcome<StorageEventSink>, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::EventConfiguration,
            "create_event_sink",
            async {
                dispatch_backend!(self, |backend| { backend.create_event_sink(request).await })
            },
        )
        .await
    }

    async fn update_event_sink(
        &self,
        request: StorageEventSinkUpdate,
    ) -> Result<StorageMutationOutcome<StorageEventSink>, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::EventConfiguration,
            "update_event_sink",
            async {
                dispatch_backend!(self, |backend| { backend.update_event_sink(request).await })
            },
        )
        .await
    }

    async fn delete_event_sink(
        &self,
        request: StorageEventSinkDelete,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::EventConfiguration,
            "delete_event_sink",
            async {
                dispatch_backend!(self, |backend| { backend.delete_event_sink(request).await })
            },
        )
        .await
    }

    async fn list_event_subscriptions(
        &self,
        query: StorageEventSubscriptionListQuery,
    ) -> Result<StoragePage<StorageEventSubscription>, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::EventConfiguration,
            "list_event_subscriptions",
            async {
                dispatch_backend!(self, |backend| {
                    backend.list_event_subscriptions(query).await
                })
            },
        )
        .await
    }

    async fn get_event_subscription(
        &self,
        scope: EventSubscriptionScope,
        subscription_id: EventSubscriptionId,
    ) -> Result<StorageEventSubscription, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::EventConfiguration,
            "get_event_subscription",
            async {
                dispatch_backend!(self, |backend| {
                    backend.get_event_subscription(scope, subscription_id).await
                })
            },
        )
        .await
    }

    async fn create_event_subscription(
        &self,
        request: StorageEventSubscriptionCreate,
    ) -> Result<StorageMutationOutcome<StorageEventSubscription>, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::EventConfiguration,
            "create_event_subscription",
            async {
                dispatch_backend!(self, |backend| {
                    backend.create_event_subscription(request).await
                })
            },
        )
        .await
    }

    async fn update_event_subscription(
        &self,
        request: StorageEventSubscriptionUpdate,
    ) -> Result<StorageMutationOutcome<StorageEventSubscription>, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::EventConfiguration,
            "update_event_subscription",
            async {
                dispatch_backend!(self, |backend| {
                    backend.update_event_subscription(request).await
                })
            },
        )
        .await
    }

    async fn delete_event_subscription(
        &self,
        request: StorageEventSubscriptionDelete,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::EventConfiguration,
            "delete_event_subscription",
            async {
                dispatch_backend!(self, |backend| {
                    backend.delete_event_subscription(request).await
                })
            },
        )
        .await
    }
}

#[async_trait]
impl EventDeliveryAdministrationStorage for StorageHandle {
    async fn load_event_notification(
        &self,
        selection: StorageEventNotificationSelection,
    ) -> Result<StorageEventNotificationInput, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::EventDeliveryAdministration,
            "load_event_notification",
            async {
                dispatch_backend!(self, |backend| {
                    backend.load_event_notification(selection).await
                })
            },
        )
        .await
    }

    async fn enqueue_event_notification_test(
        &self,
        selection: StorageEventNotificationSelection,
        context: EventContext,
    ) -> Result<StorageMutationOutcome<StorageEventDelivery>, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::EventDeliveryAdministration,
            "enqueue_event_notification_test",
            async {
                dispatch_backend!(self, |backend| {
                    backend
                        .enqueue_event_notification_test(selection, context)
                        .await
                })
            },
        )
        .await
    }

    async fn list_event_deliveries(
        &self,
        query: StorageEventDeliveryListQuery,
    ) -> Result<StoragePage<StorageEventDelivery>, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::EventDeliveryAdministration,
            "list_event_deliveries",
            async {
                dispatch_backend!(self, |backend| {
                    backend.list_event_deliveries(query).await
                })
            },
        )
        .await
    }

    async fn get_event_delivery(
        &self,
        delivery_id: EventDeliveryId,
    ) -> Result<StorageEventDelivery, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::EventDeliveryAdministration,
            "get_event_delivery",
            async {
                dispatch_backend!(self, |backend| {
                    backend.get_event_delivery(delivery_id).await
                })
            },
        )
        .await
    }

    async fn release_event_delivery_for_retry(
        &self,
        delivery_id: EventDeliveryId,
    ) -> Result<StorageEventDelivery, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::EventDeliveryAdministration,
            "release_event_delivery_for_retry",
            async {
                dispatch_backend!(self, |backend| {
                    backend.release_event_delivery_for_retry(delivery_id).await
                })
            },
        )
        .await
    }

    async fn mark_event_delivery_dead(
        &self,
        delivery_id: EventDeliveryId,
    ) -> Result<StorageEventDelivery, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::EventDeliveryAdministration,
            "mark_event_delivery_dead",
            async {
                dispatch_backend!(self, |backend| {
                    backend.mark_event_delivery_dead(delivery_id).await
                })
            },
        )
        .await
    }
}

#[async_trait]
impl EventDeliveryWorkerStorage for StorageHandle {
    async fn claim_event_delivery_batch(
        &self,
        settings: EventDeliverySettings,
    ) -> Result<StorageEventDeliveryBatch, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::EventDeliveryWorker,
            "claim_event_delivery_batch",
            async {
                dispatch_backend!(self, |backend| {
                    backend.claim_event_delivery_batch(settings).await
                })
            },
        )
        .await
    }

    async fn begin_event_delivery(
        &self,
        claim: &StorageEventDeliveryClaim,
    ) -> Result<Option<StorageEventDeliveryLease>, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::EventDeliveryWorker,
            "begin_event_delivery",
            async {
                dispatch_backend!(self, |backend| {
                    backend.begin_event_delivery(claim).await
                })
            },
        )
        .await
    }

    async fn finish_event_delivery(
        &self,
        claim: &StorageEventDeliveryClaim,
        disposition: StorageEventDeliveryDisposition,
    ) -> Result<(), StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::EventDeliveryWorker,
            "finish_event_delivery",
            async {
                dispatch_backend!(self, |backend| {
                    backend.finish_event_delivery(claim, disposition).await
                })
            },
        )
        .await
    }

    async fn mark_event_delivery_succeeded(
        &self,
        claim: &StorageEventDeliveryClaim,
    ) -> Result<(), StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::EventDeliveryWorker,
            "mark_event_delivery_succeeded",
            async {
                dispatch_backend!(self, |backend| {
                    backend.mark_event_delivery_succeeded(claim).await
                })
            },
        )
        .await
    }

    async fn mark_event_delivery_failed(
        &self,
        claim: &StorageEventDeliveryClaim,
        settings: EventDeliverySettings,
        error: &str,
    ) -> Result<(), StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::EventDeliveryWorker,
            "mark_event_delivery_failed",
            async {
                dispatch_backend!(self, |backend| {
                    backend
                        .mark_event_delivery_failed(claim, settings, error)
                        .await
                })
            },
        )
        .await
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
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::EventFanout,
            "process_event_fanout_batch",
            async {
                dispatch_backend!(self, |backend| {
                    backend.process_event_fanout_batch(settings).await
                })
            },
        )
        .await
    }
}

#[async_trait]
impl EventRetentionStorage for StorageHandle {
    async fn claim_event_retention_batch(
        &self,
        settings: EventRetentionSettings,
    ) -> Result<Option<StorageEventRetentionBatch>, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::EventRetention,
            "claim_event_retention_batch",
            async {
                dispatch_backend!(self, |backend| {
                    backend.claim_event_retention_batch(settings).await
                })
            },
        )
        .await
    }

    async fn complete_event_retention_batch(
        &self,
        batch_id: StorageEventRetentionBatchId,
    ) -> Result<StorageEventRetentionSummary, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::EventRetention,
            "complete_event_retention_batch",
            async {
                dispatch_backend!(self, |backend| {
                    backend.complete_event_retention_batch(batch_id).await
                })
            },
        )
        .await
    }
}
