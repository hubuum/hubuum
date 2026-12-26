use super::*;
use hubuum_storage_core::{
    StorageBackupReplay, StorageSchemaProfileArtifact, StorageTaskCancellationOutcome,
    StorageTaskCancellationRequest, StorageTaskExecutionAdmission, StorageTaskExecutionObservation,
    StorageTaskRemoteDispatch, StorageTaskReview,
};

#[async_trait]
impl TaskQueueStorage for StorageHandle {
    async fn create_task(
        &self,
        request: StorageTaskCreateRequest,
    ) -> Result<StorageTask, StorageError> {
        observed_backend!(self, TaskQueue, create_task(request))
    }

    async fn get_task_access(&self, task_id: TaskId) -> Result<StorageTaskAccess, StorageError> {
        observed_backend!(self, TaskQueue, get_task_access(task_id))
    }

    async fn task_review_cutoff(&self) -> Result<DateTime<Utc>, StorageError> {
        observed_backend!(self, TaskQueue, task_review_cutoff())
    }

    async fn acknowledge_tasks(&self, targets: Vec<StorageTaskReview>) -> Result<(), StorageError> {
        observed_backend!(self, TaskQueue, acknowledge_tasks(targets))
    }

    async fn list_tasks(
        &self,
        query: StorageTaskListQuery,
    ) -> Result<StoragePage<StorageTask>, StorageError> {
        observed_backend!(self, TaskQueue, list_tasks(query))
    }

    async fn list_task_events(
        &self,
        query: StorageTaskChildListQuery,
    ) -> Result<StoragePage<StorageTaskEvent>, StorageError> {
        observed_backend!(self, TaskQueue, list_task_events(query))
    }

    async fn list_import_task_results(
        &self,
        query: StorageTaskChildListQuery,
    ) -> Result<StoragePage<StorageImportTaskResult>, StorageError> {
        observed_backend!(self, TaskQueue, list_import_task_results(query))
    }

    async fn list_export_output_summaries(
        &self,
        task_ids: Vec<TaskId>,
    ) -> Result<Vec<StorageExportOutputSummary>, StorageError> {
        observed_backend!(self, TaskQueue, list_export_output_summaries(task_ids))
    }

    async fn list_backup_output_summaries(
        &self,
        task_ids: Vec<TaskId>,
    ) -> Result<Vec<StorageBackupOutputSummary>, StorageError> {
        observed_backend!(self, TaskQueue, list_backup_output_summaries(task_ids))
    }

    async fn get_export_output_summary(
        &self,
        task_id: TaskId,
    ) -> Result<StorageTaskOutputLookup<StorageExportOutputSummary>, StorageError> {
        observed_backend!(self, TaskQueue, get_export_output_summary(task_id))
    }

    async fn get_backup_output_summary(
        &self,
        task_id: TaskId,
    ) -> Result<StorageTaskOutputLookup<StorageBackupOutputSummary>, StorageError> {
        observed_backend!(self, TaskQueue, get_backup_output_summary(task_id))
    }

    async fn get_export_output(
        &self,
        task_id: TaskId,
    ) -> Result<StorageTaskOutputLookup<StorageExportOutput>, StorageError> {
        observed_backend!(self, TaskQueue, get_export_output(task_id))
    }

    async fn get_backup_output(
        &self,
        task_id: TaskId,
    ) -> Result<StorageTaskOutputLookup<StorageBackupOutput>, StorageError> {
        observed_backend!(self, TaskQueue, get_backup_output(task_id))
    }
}

#[async_trait]
impl TaskExecutionStorage for StorageHandle {
    async fn get_schema_profile_output(
        &self,
        task_id: TaskId,
    ) -> Result<StorageTaskOutputLookup<StorageSchemaProfileArtifact>, StorageError> {
        observed_backend!(self, TaskExecution, get_schema_profile_output(task_id))
    }
    async fn purge_expired_schema_profile_outputs(&self) -> Result<usize, StorageError> {
        observed_backend!(self, TaskExecution, purge_expired_schema_profile_outputs())
    }

    async fn request_task_cancellation(
        &self,
        request: StorageTaskCancellationRequest,
    ) -> Result<StorageTaskCancellationOutcome, StorageError> {
        observed_backend!(self, TaskExecution, request_task_cancellation(request))
    }

    async fn admit_task_execution(
        &self,
        request: StorageTaskExecutionAdmission,
    ) -> Result<StorageTaskExecutionObservation, StorageError> {
        observed_backend!(self, TaskExecution, admit_task_execution(request))
    }

    async fn poll_task_execution(
        &self,
        lease: StorageTaskLease,
    ) -> Result<StorageTaskExecutionObservation, StorageError> {
        observed_backend!(self, TaskExecution, poll_task_execution(lease))
    }

    async fn acknowledge_task_stop(
        &self,
        lease: StorageTaskLease,
    ) -> Result<StorageTask, StorageError> {
        observed_backend!(self, TaskExecution, acknowledge_task_stop(lease))
    }

    async fn begin_remote_dispatch(
        &self,
        request: StorageTaskRemoteDispatch,
    ) -> Result<(), StorageError> {
        observed_backend!(self, TaskExecution, begin_remote_dispatch(request))
    }

    async fn claim_next_task(
        &self,
        lease_duration: StorageTaskLeaseDuration,
    ) -> Result<Option<StorageTaskClaim>, StorageError> {
        observed_backend!(self, TaskExecution, claim_next_task(lease_duration))
    }

    async fn renew_task_lease(
        &self,
        lease: StorageTaskLease,
        lease_duration: StorageTaskLeaseDuration,
    ) -> Result<bool, StorageError> {
        observed_backend!(self, TaskExecution, renew_task_lease(lease, lease_duration))
    }

    async fn recover_expired_task_leases(
        &self,
        batch_size: usize,
    ) -> Result<Vec<StorageTask>, StorageError> {
        observed_backend!(self, TaskExecution, recover_expired_task_leases(batch_size))
    }

    async fn append_task_event(&self, event: StorageTaskEventAppend) -> Result<(), StorageError> {
        observed_backend!(self, TaskExecution, append_task_event(event))
    }

    async fn update_task_state(
        &self,
        update: StorageTaskActiveUpdate,
    ) -> Result<StorageTask, StorageError> {
        observed_backend!(self, TaskExecution, update_task_state(update))
    }

    async fn complete_task(
        &self,
        completion: StorageTaskCompletion,
    ) -> Result<StorageTask, StorageError> {
        observed_backend!(self, TaskExecution, complete_task(completion))
    }

    async fn fail_task(&self, failure: StorageTaskFailure) -> Result<StorageTask, StorageError> {
        observed_backend!(self, TaskExecution, fail_task(failure))
    }

    async fn purge_expired_export_outputs(&self) -> Result<usize, StorageError> {
        observed_backend!(self, TaskExecution, purge_expired_export_outputs())
    }

    async fn purge_expired_backup_outputs(&self) -> Result<usize, StorageError> {
        observed_backend!(self, TaskExecution, purge_expired_backup_outputs())
    }
}

#[async_trait]
impl BackupSnapshotStorage for StorageHandle {
    async fn capture_backup_replay(
        &self,
        include_history: bool,
        budget: StorageBackupBudget,
    ) -> Result<StorageBackupReplay, StorageError> {
        debug!(
            backend = self.backend_name(),
            max_output_bytes = budget.max_bytes(),
            max_capture_rows = budget.max_rows(),
            include_history,
            "Capturing backup with configured resource limits"
        );
        observed_backend!(
            self,
            BackupSnapshot,
            capture_backup_replay(include_history, budget)
        )
    }
}
