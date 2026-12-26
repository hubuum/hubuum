use super::*;

#[async_trait]
impl OperationalStateStorage for StorageHandle {
    async fn get_readiness_snapshot(&self) -> Result<StorageReadinessSnapshot, StorageError> {
        observed_backend!(self, OperationalState, get_readiness_snapshot())
    }

    async fn get_maintenance_state(&self) -> Result<MaintenanceState, StorageError> {
        observed_backend!(self, OperationalState, get_maintenance_state())
    }

    async fn get_task_queue_snapshot(
        &self,
    ) -> Result<StorageOperationalTaskQueueSnapshot, StorageError> {
        observed_backend!(self, OperationalState, get_task_queue_snapshot())
    }

    async fn load_export_template_health(
        &self,
    ) -> Result<Vec<StorageOperationalExportTemplateHealth>, StorageError> {
        observed_backend!(self, OperationalState, load_export_template_health())
    }

    async fn load_export_templates_for_audit(
        &self,
    ) -> Result<Vec<StorageOperationalExportTemplateAuditEntry>, StorageError> {
        observed_backend!(self, OperationalState, load_export_templates_for_audit())
    }
}

#[async_trait]
impl MetricsStorage for StorageHandle {
    async fn get_inventory_metrics_snapshot(
        &self,
    ) -> Result<StorageInventoryGaugeSnapshot, StorageError> {
        observed_backend!(self, Metrics, get_inventory_metrics_snapshot())
    }

    async fn get_task_metrics_snapshot(&self) -> Result<StorageTaskGaugeSnapshot, StorageError> {
        observed_backend!(self, Metrics, get_task_metrics_snapshot())
    }

    async fn get_event_metrics_snapshot(
        &self,
    ) -> Result<StorageEventMetricsSnapshot, StorageError> {
        observed_backend!(self, Metrics, get_event_metrics_snapshot())
    }
}

#[async_trait]
impl TokenRetentionStorage for StorageHandle {
    async fn purge_expired_tokens(
        &self,
        settings: TokenRetentionSettings,
    ) -> Result<usize, StorageError> {
        observed_backend!(self, TokenRetention, purge_expired_tokens(settings))
    }
}
