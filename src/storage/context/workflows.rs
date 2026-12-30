use super::*;
use hubuum_storage_core::{
    FencedImportPlan, FencedImportResults, StorageExportTemplateRun,
    StorageExportTemplateRunTarget, StorageRestoreArtifactJob, StorageRestoreReplayApply,
    StorageRestoreStageArtifact,
};

#[async_trait]
impl ExportTemplateStorage for StorageHandle {
    async fn get_export_template(
        &self,
        template_id: ExportTemplateId,
    ) -> Result<StorageExportTemplate, StorageError> {
        observed_backend!(self, ExportTemplate, get_export_template(template_id))
    }

    async fn get_export_template_run(
        &self,
        target: &StorageExportTemplateRunTarget,
    ) -> Result<StorageExportTemplateRun, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::ExportTemplate,
            "get_export_template_run",
            async {
                dispatch_backend!(self, |backend| {
                    backend.get_export_template_run(target).await
                })
            },
        )
        .await
    }

    async fn list_export_templates(
        &self,
        query: StorageExportTemplateListQuery,
    ) -> Result<StoragePage<StorageExportTemplate>, StorageError> {
        observed_backend!(self, ExportTemplate, list_export_templates(query))
    }

    async fn list_export_templates_in_collection(
        &self,
        collection_id: CollectionId,
        exclude_template_id: Option<ExportTemplateId>,
    ) -> Result<Vec<StorageExportTemplate>, StorageError> {
        observed_backend!(
            self,
            ExportTemplate,
            list_export_templates_in_collection(collection_id, exclude_template_id)
        )
    }

    async fn create_export_template(
        &self,
        request: StorageExportTemplateCreate,
    ) -> Result<StorageMutationOutcome<StorageExportTemplate>, StorageError> {
        observed_backend!(self, ExportTemplate, create_export_template(request))
    }

    async fn replace_export_template(
        &self,
        request: StorageExportTemplateReplace,
    ) -> Result<StorageMutationOutcome<StorageExportTemplate>, StorageError> {
        observed_backend!(self, ExportTemplate, replace_export_template(request))
    }

    async fn delete_export_template(
        &self,
        request: StorageExportTemplateDelete,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        observed_backend!(self, ExportTemplate, delete_export_template(request))
    }
}

#[async_trait]
impl RemoteTargetStorage for StorageHandle {
    async fn get_remote_target(
        &self,
        target_id: RemoteTargetId,
    ) -> Result<StorageRemoteTarget, StorageError> {
        observed_backend!(self, RemoteTarget, get_remote_target(target_id))
    }

    async fn list_remote_targets(
        &self,
        query: StorageRemoteTargetListQuery,
    ) -> Result<StoragePage<StorageRemoteTarget>, StorageError> {
        observed_backend!(self, RemoteTarget, list_remote_targets(query))
    }

    async fn create_remote_target(
        &self,
        request: StorageRemoteTargetCreate,
    ) -> Result<StorageMutationOutcome<StorageRemoteTarget>, StorageError> {
        observed_backend!(self, RemoteTarget, create_remote_target(request))
    }

    async fn update_remote_target(
        &self,
        request: StorageRemoteTargetUpdate,
    ) -> Result<StorageMutationOutcome<StorageRemoteTarget>, StorageError> {
        observed_backend!(self, RemoteTarget, update_remote_target(request))
    }

    async fn delete_remote_target(
        &self,
        request: StorageRemoteTargetDelete,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        observed_backend!(self, RemoteTarget, delete_remote_target(request))
    }

    async fn record_remote_target_invocation(
        &self,
        request: StorageRemoteTargetInvocation,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        observed_backend!(self, RemoteTarget, record_remote_target_invocation(request))
    }
}

#[async_trait]
impl ImportStorage for StorageHandle {
    async fn get_import_root_collection(&self) -> Result<StorageCollection, StorageError> {
        observed_backend!(self, Import, get_import_root_collection())
    }

    async fn get_import_collection_by_id(
        &self,
        collection_id: CollectionId,
    ) -> Result<Option<StorageCollection>, StorageError> {
        observed_backend!(self, Import, get_import_collection_by_id(collection_id))
    }

    async fn get_import_collection_by_key(
        &self,
        key: &StorageImportCollectionKey,
    ) -> Result<Option<StorageCollection>, StorageError> {
        observed_backend!(self, Import, get_import_collection_by_key(key))
    }

    async fn list_import_collections_by_name(
        &self,
        name: &str,
    ) -> Result<Vec<StorageCollection>, StorageError> {
        observed_backend!(self, Import, list_import_collections_by_name(name))
    }

    async fn get_import_collection_child_by_name(
        &self,
        parent_collection_id: CollectionId,
        name: &str,
    ) -> Result<Option<StorageCollection>, StorageError> {
        observed_backend!(
            self,
            Import,
            get_import_collection_child_by_name(parent_collection_id, name)
        )
    }

    async fn get_import_class_by_name(
        &self,
        collection_id: CollectionId,
        name: &str,
    ) -> Result<Option<StorageClass>, StorageError> {
        observed_backend!(self, Import, get_import_class_by_name(collection_id, name))
    }

    async fn list_import_classes_by_names(
        &self,
        collection_id: CollectionId,
        names: &[String],
    ) -> Result<Vec<StorageClass>, StorageError> {
        observed_backend!(
            self,
            Import,
            list_import_classes_by_names(collection_id, names)
        )
    }

    async fn get_import_object_by_name(
        &self,
        class_id: ClassId,
        name: &str,
    ) -> Result<Option<StorageObject>, StorageError> {
        observed_backend!(self, Import, get_import_object_by_name(class_id, name))
    }

    async fn list_import_objects_by_names(
        &self,
        class_id: ClassId,
        names: &[String],
    ) -> Result<Vec<StorageObject>, StorageError> {
        observed_backend!(self, Import, list_import_objects_by_names(class_id, names))
    }

    async fn has_import_class_relation(
        &self,
        left_class_id: ClassId,
        right_class_id: ClassId,
    ) -> Result<bool, StorageError> {
        observed_backend!(
            self,
            Import,
            has_import_class_relation(left_class_id, right_class_id)
        )
    }

    async fn has_import_object_relation(
        &self,
        left_object_id: ObjectId,
        right_object_id: ObjectId,
    ) -> Result<bool, StorageError> {
        observed_backend!(
            self,
            Import,
            has_import_object_relation(left_object_id, right_object_id)
        )
    }

    async fn has_import_group(
        &self,
        identity_scope: &str,
        group_name: &str,
    ) -> Result<bool, StorageError> {
        observed_backend!(self, Import, has_import_group(identity_scope, group_name))
    }

    async fn preflight_import(
        &self,
        plan: StorageImportPlan,
        mode: StorageImportMode,
    ) -> Result<StorageImportPreflight, StorageError> {
        observed_backend!(self, Import, preflight_import(plan, mode))
    }

    async fn apply_claimed_import_strict(
        &self,
        plan: FencedImportPlan,
    ) -> Result<(), StorageError> {
        observed_backend!(self, Import, apply_claimed_import_strict(plan))
    }
    async fn apply_claimed_import_best_effort(
        &self,
        plan: FencedImportPlan,
        mode: StorageImportMode,
    ) -> Result<StorageImportApply, StorageError> {
        observed_backend!(self, Import, apply_claimed_import_best_effort(plan, mode))
    }

    async fn apply_import_strict(&self, plan: StorageImportPlan) -> Result<(), StorageError> {
        observed_backend!(self, Import, apply_import_strict(plan))
    }

    async fn apply_import_best_effort(
        &self,
        plan: StorageImportPlan,
        mode: StorageImportMode,
    ) -> Result<StorageImportApply, StorageError> {
        observed_backend!(self, Import, apply_import_best_effort(plan, mode))
    }

    async fn record_import_results(
        &self,
        results: Vec<StorageImportResult>,
    ) -> Result<(), StorageError> {
        observed_backend!(self, Import, record_import_results(results))
    }

    async fn record_claimed_import_results(
        &self,
        results: FencedImportResults,
    ) -> Result<(), StorageError> {
        observed_backend!(self, Import, record_claimed_import_results(results))
    }
}

#[async_trait]
impl RestoreStorage for StorageHandle {
    async fn stage_restore_artifact(
        &self,
        request: StorageRestoreStageArtifact,
    ) -> Result<StorageRestoreStatus, StorageError> {
        observed_backend!(self, Restore, stage_restore_artifact(request))
    }

    async fn get_restore_artifact(
        &self,
        job_id: RestoreJobId,
    ) -> Result<StorageRestoreArtifactJob, StorageError> {
        observed_backend!(self, Restore, get_restore_artifact(job_id))
    }

    async fn get_restore_status(
        &self,
        job_id: RestoreJobId,
    ) -> Result<StorageRestoreStatus, StorageError> {
        observed_backend!(self, Restore, get_restore_status(job_id))
    }

    async fn expire_restore_stage(&self, job_id: RestoreJobId) -> Result<bool, StorageError> {
        observed_backend!(self, Restore, expire_restore_stage(job_id))
    }

    async fn start_restore_draining(
        &self,
        request: hubuum_storage_core::StorageRestoreConfirmation,
    ) -> Result<DateTime<Utc>, StorageError> {
        observed_backend!(self, Restore, start_restore_draining(request))
    }

    async fn apply_restore_replay(
        &self,
        request: StorageRestoreReplayApply,
    ) -> Result<StorageRestoreCompletion, StorageError> {
        observed_backend!(self, Restore, apply_restore_replay(request))
    }

    async fn fail_restore_and_resume(
        &self,
        request: StorageRestoreFailure,
    ) -> Result<(), StorageError> {
        observed_backend!(self, Restore, fail_restore_and_resume(request))
    }

    async fn get_restore_coordinator_snapshot(
        &self,
    ) -> Result<StorageRestoreCoordinatorSnapshot, StorageError> {
        observed_backend!(self, Restore, get_restore_coordinator_snapshot())
    }

    async fn resume_maintenance_without_restore(&self) -> Result<(), StorageError> {
        observed_backend!(self, Restore, resume_maintenance_without_restore())
    }

    async fn resume_terminal_restore(&self, job_id: RestoreJobId) -> Result<(), StorageError> {
        observed_backend!(self, Restore, resume_terminal_restore(job_id))
    }

    async fn tick_restore_coordinator(
        &self,
        instance_id: Uuid,
        local_work_is_idle: &(dyn Fn() -> bool + Send + Sync),
        expire_validated_jobs: bool,
    ) -> Result<StorageRestoreCoordinatorSnapshot, StorageError> {
        observed_backend!(
            self,
            Restore,
            tick_restore_coordinator(instance_id, local_work_is_idle, expire_validated_jobs)
        )
    }

    async fn get_restore_drain_state(
        &self,
        heartbeat_cutoff: DateTime<Utc>,
    ) -> Result<StorageRestoreDrainState, StorageError> {
        observed_backend!(self, Restore, get_restore_drain_state(heartbeat_cutoff))
    }

    async fn remove_restore_instance(&self, instance_id: Uuid) -> Result<(), StorageError> {
        observed_backend!(self, Restore, remove_restore_instance(instance_id))
    }
}
