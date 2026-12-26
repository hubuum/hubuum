use super::*;
use hubuum_domain::SchemaReference;
use hubuum_storage_core::schema_evolution::*;

#[async_trait]
impl SchemaEvolutionStorage for StorageHandle {
    async fn get_schema_impact_boundary(
        &self,
        target: SchemaReference,
    ) -> Result<StorageSchemaImpactBoundary, StorageError> {
        observed_backend!(self, SchemaEvolution, get_schema_impact_boundary(target))
    }
    async fn schema_compliance_counts(&self) -> Result<StorageComplianceCounts, StorageError> {
        observed_backend!(self, SchemaEvolution, schema_compliance_counts())
    }

    async fn list_schema_revisions(
        &self,
        query: StorageSchemaPage,
    ) -> Result<Vec<StorageSchemaRevision>, StorageError> {
        observed_backend!(self, SchemaEvolution, list_schema_revisions(query))
    }
    async fn get_schema_state(
        &self,
        class_id: ClassId,
    ) -> Result<StorageClassSchemaState, StorageError> {
        observed_backend!(self, SchemaEvolution, get_schema_state(class_id))
    }
    async fn stage_schema_revision(
        &self,
        request: StorageSchemaStage,
    ) -> Result<StorageMutationOutcome<StorageSchemaRevision>, StorageError> {
        let policy = "stage";
        let observed = self.observe_storage_call(
            self.backend_name(),
            StorageCapability::SchemaEvolution,
            "stage_schema_revision",
            async {
                dispatch_backend!(self, |backend| {
                    backend.stage_schema_revision(request).await
                })
            },
        );
        let result = observed.await;
        crate::observability::metrics::schema_mutation(policy, &result);
        result
    }
    async fn abandon_schema_revision(
        &self,
        target: SchemaReference,
        authorized_collection: CollectionId,
        context: &EventContext,
    ) -> Result<StorageMutationOutcome<StorageSchemaRevision>, StorageError> {
        observed_backend!(
            self,
            SchemaEvolution,
            abandon_schema_revision(target, authorized_collection, context)
        )
    }
    async fn activate_schema_revision(
        &self,
        request: StorageSchemaActivation,
    ) -> Result<StorageMutationOutcome<StorageSchemaActivationResult>, StorageError> {
        let policy = match request.policy() {
            StorageSchemaActivationPolicy::RejectIncompatible => "reject_incompatible",
            StorageSchemaActivationPolicy::AllowPending => "allow_pending",
        };
        let observed = self.observe_storage_call(
            self.backend_name(),
            StorageCapability::SchemaEvolution,
            "activate_schema_revision",
            async {
                dispatch_backend!(self, |backend| {
                    backend.activate_schema_revision(request).await
                })
            },
        );
        let result = observed.await;
        crate::observability::metrics::schema_mutation(policy, &result);
        if let Ok(outcome) = &result
            && outcome.is_committed()
            && outcome.value().dependent_rebuild_task_id().is_some()
        {
            crate::observability::metrics::schema_dependency_rebuild();
        }
        result
    }
    async fn request_schema_work(
        &self,
        request: StorageSchemaWorkRequest,
    ) -> Result<StorageMutationOutcome<StorageSchemaWork>, StorageError> {
        observed_backend!(self, SchemaEvolution, request_schema_work(request))
    }
    async fn get_schema_work(&self, task_id: TaskId) -> Result<StorageSchemaWork, StorageError> {
        observed_backend!(self, SchemaEvolution, get_schema_work(task_id))
    }
    async fn get_schema_work_report(
        &self,
        task_id: TaskId,
        budget: StorageSchemaReportBudget,
    ) -> Result<StorageSchemaWorkReport, StorageError> {
        observed_backend!(
            self,
            SchemaEvolution,
            get_schema_work_report(task_id, budget)
        )
    }
    async fn save_schema_repair_report(
        &self,
        request: StorageSchemaRepairReportWrite,
    ) -> Result<(), StorageError> {
        observed_backend!(self, SchemaEvolution, save_schema_repair_report(request))
    }
    async fn get_schema_repair_report(
        &self,
        task_id: TaskId,
    ) -> Result<StorageSchemaRepairReport, StorageError> {
        observed_backend!(self, SchemaEvolution, get_schema_repair_report(task_id))
    }
    async fn process_schema_work(
        &self,
        lease: StorageTaskLease,
        limits: StorageSchemaBatchLimits,
    ) -> Result<StorageSchemaWork, StorageError> {
        observed_backend!(self, SchemaEvolution, process_schema_work(lease, limits))
    }
    async fn cancel_schema_work(
        &self,
        task_id: TaskId,
        authorized_collection: CollectionId,
        context: &EventContext,
    ) -> Result<StorageMutationOutcome<StorageSchemaWork>, StorageError> {
        observed_backend!(
            self,
            SchemaEvolution,
            cancel_schema_work(task_id, authorized_collection, context)
        )
    }
    async fn list_schema_compliance(
        &self,
        query: StorageSchemaPage,
        status: Option<StorageComplianceStatus>,
    ) -> Result<Vec<StorageObjectCompliance>, StorageError> {
        observed_backend!(self, SchemaEvolution, list_schema_compliance(query, status))
    }
}
