use crate::StorageTaskClaimRequest;
pub use crate::api_request_admission::*;
pub use crate::backup_snapshot::*;
pub use crate::computed_fields::*;
pub use crate::export_query::*;
pub use crate::export_template_lifecycle::*;
pub use crate::import_workflow::*;
pub use crate::query_usage::*;
pub use crate::remote_target::*;
pub use crate::restore::*;
pub use crate::schema_evolution::*;
pub use crate::task_capacity::*;
pub use crate::task_control::*;
pub use crate::task_execution::*;
pub use crate::task_queue::*;
pub use crate::task_retention::*;
pub use crate::task_search::StorageTaskListQuery;
pub use crate::task_waiting::*;
pub use crate::{
    StorageAuthorizationPermission, StorageClass, StorageCollection, StorageObject, WorkflowStorage,
};
use crate::{StorageError, StorageMutationOutcome, StoragePage};
pub use crate::{StorageRestoreArtifactSummary, StorageRestoreArtifactSummaryParts};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use hubuum_domain::{ClassId, CollectionId, SchemaReference, TaskId};
use hubuum_events_core::EventContext;

#[async_trait]
pub trait TaskQueueStorage: Send + Sync {
    async fn lookup_task_submission(
        &self,
        lookup: crate::TaskSubmissionLookup,
    ) -> Result<crate::TaskSubmissionResolution, StorageError>;

    async fn create_task(
        &self,
        request: StorageTaskCreateRequest,
    ) -> Result<crate::StorageTaskSubmissionOutcome, StorageError>;

    async fn activate_task_submission(
        &self,
        request: crate::ProtectedTaskAdmission,
    ) -> Result<crate::TaskActivationOutcome, StorageError>;

    async fn get_task_access(&self, task_id: TaskId) -> Result<StorageTaskAccess, StorageError>;

    /// Read the exclusive review boundary from the task completion clock.
    async fn task_review_cutoff(&self) -> Result<DateTime<Utc>, StorageError>;

    /// Record the first shared acknowledgement for a batch of authorized results.
    /// A changed or missing target fails the entire batch with Conflict.
    async fn acknowledge_tasks(&self, targets: Vec<StorageTaskReview>) -> Result<(), StorageError>;

    async fn list_tasks(
        &self,
        query: StorageTaskListQuery,
    ) -> Result<StoragePage<StorageTask>, StorageError>;

    async fn list_task_events(
        &self,
        query: StorageTaskChildListQuery,
    ) -> Result<StoragePage<StorageTaskEvent>, StorageError>;

    async fn list_import_task_results(
        &self,
        query: StorageTaskChildListQuery,
    ) -> Result<StoragePage<StorageImportTaskResult>, StorageError>;

    async fn list_export_output_summaries(
        &self,
        task_ids: Vec<TaskId>,
    ) -> Result<Vec<StorageExportOutputSummary>, StorageError>;

    async fn list_backup_output_summaries(
        &self,
        task_ids: Vec<TaskId>,
    ) -> Result<Vec<StorageBackupOutputSummary>, StorageError>;

    async fn get_export_output_summary(
        &self,
        task_id: TaskId,
    ) -> Result<StorageTaskOutputLookup<StorageExportOutputSummary>, StorageError>;

    async fn get_backup_output_summary(
        &self,
        task_id: TaskId,
    ) -> Result<StorageTaskOutputLookup<StorageBackupOutputSummary>, StorageError>;

    async fn get_export_output(
        &self,
        target: StorageTaskReadTarget,
    ) -> Result<StorageTaskOutputLookup<StorageExportOutput>, StorageError>;

    async fn get_backup_output(
        &self,
        target: StorageTaskReadTarget,
    ) -> Result<StorageTaskOutputLookup<StorageBackupOutput>, StorageError>;
}

/// Mandatory worker state-machine behavior for every selectable backend.
#[async_trait]
pub trait TaskExecutionStorage: Send + Sync {
    /// Persist a bounded continuation under a live lease and release execution
    /// capacity while retaining the task's admission and original deadline.
    async fn wait_task(
        &self,
        request: StorageTaskWaitRequest,
    ) -> Result<StorageTaskWait, StorageError>;

    /// Queue the exact waiting continuation once. A normal scheduler claim is
    /// still required; a matching stop request or deadline settles it instead.
    async fn resume_task(
        &self,
        request: StorageTaskResumeRequest,
    ) -> Result<StorageTaskResumeOutcome, StorageError>;

    /// Persist an authorized request; queued and waiting cancellation is terminal
    /// in the same transaction, while active execution retains its fenced lease.
    async fn request_task_cancellation(
        &self,
        request: StorageTaskCancellationRequest,
    ) -> Result<StorageTaskCancellationOutcome, StorageError>;

    /// Pin the first execution deadline using the adapter's trusted clock.
    async fn admit_task_execution(
        &self,
        request: StorageTaskExecutionAdmission,
    ) -> Result<StorageTaskExecutionObservation, StorageError>;

    /// Observe durable intent outside the executor's snapshot/transaction.
    async fn poll_task_execution(
        &self,
        lease: StorageTaskLease,
    ) -> Result<StorageTaskExecutionObservation, StorageError>;

    /// Finalize a stopped executor under its live claim, reconciling durable
    /// effects, results, cleanup and cancellation provenance atomically.
    async fn acknowledge_task_stop(
        &self,
        lease: StorageTaskLease,
    ) -> Result<StorageTask, StorageError>;

    /// Fence and persist outbound intent before performing an external effect.
    async fn begin_remote_dispatch(
        &self,
        request: StorageTaskRemoteDispatch,
    ) -> Result<(), StorageError>;

    async fn claim_next_task(
        &self,
        request: StorageTaskClaimRequest,
    ) -> Result<Option<StorageTaskClaim>, StorageError>;

    async fn renew_task_lease(
        &self,
        lease: StorageTaskLease,
        lease_duration: StorageTaskLeaseDuration,
    ) -> Result<bool, StorageError>;

    async fn recover_expired_task_leases(
        &self,
        batch_size: usize,
    ) -> Result<Vec<StorageTask>, StorageError>;

    async fn append_task_event(&self, event: StorageTaskEventAppend) -> Result<(), StorageError>;

    async fn update_task_state(
        &self,
        update: StorageTaskActiveUpdate,
    ) -> Result<StorageTask, StorageError>;

    async fn complete_task(
        &self,
        completion: StorageTaskCompletion,
    ) -> Result<StorageTask, StorageError>;

    async fn fail_task(&self, failure: StorageTaskFailure) -> Result<StorageTask, StorageError>;

    async fn get_schema_profile_output(
        &self,
        task_id: TaskId,
    ) -> Result<StorageTaskOutputLookup<StorageSchemaProfileArtifact>, StorageError>;

    async fn purge_expired_schema_profile_outputs(&self) -> Result<usize, StorageError>;

    async fn purge_expired_export_outputs(&self) -> Result<usize, StorageError>;

    async fn purge_expired_backup_outputs(&self) -> Result<usize, StorageError>;
}

#[async_trait]
pub trait SchemaEvolutionStorage: Send + Sync {
    async fn get_schema_impact_boundary(
        &self,
        target: SchemaReference,
    ) -> Result<StorageSchemaImpactBoundary, StorageError>;
    async fn schema_compliance_counts(&self) -> Result<StorageComplianceCounts, StorageError>;
    async fn list_schema_revisions(
        &self,
        query: StorageSchemaPage,
    ) -> Result<Vec<StorageSchemaRevision>, StorageError>;
    async fn get_schema_state(
        &self,
        class_id: ClassId,
    ) -> Result<StorageClassSchemaState, StorageError>;
    async fn stage_schema_revision(
        &self,
        request: StorageSchemaStage,
    ) -> Result<StorageMutationOutcome<StorageSchemaRevision>, StorageError>;
    async fn abandon_schema_revision(
        &self,
        target: SchemaReference,
        authorized_collection: CollectionId,
        context: &EventContext,
    ) -> Result<StorageMutationOutcome<StorageSchemaRevision>, StorageError>;
    async fn activate_schema_revision(
        &self,
        request: StorageSchemaActivation,
    ) -> Result<StorageMutationOutcome<StorageSchemaActivationResult>, StorageError>;
    async fn request_schema_work(
        &self,
        request: StorageSchemaWorkRequest,
    ) -> Result<StorageMutationOutcome<StorageSchemaWork>, StorageError>;
    async fn get_schema_work(&self, task_id: TaskId) -> Result<StorageSchemaWork, StorageError>;
    /// Read one consistent checkpoint and its separately persisted findings.
    /// Charge the budget before retaining rows and abort with InputTooLarge on
    /// exhaustion. Use the shared report builder to preserve these semantics.
    async fn get_schema_work_report(
        &self,
        task_id: TaskId,
        budget: StorageSchemaReportBudget,
    ) -> Result<StorageSchemaWorkReport, StorageError>;
    /// Retain the latest complete rendering without changing the source analysis.
    async fn save_schema_repair_report(
        &self,
        request: StorageSchemaRepairReportWrite,
    ) -> Result<(), StorageError>;
    async fn get_schema_repair_report(
        &self,
        task_id: TaskId,
    ) -> Result<StorageSchemaRepairReport, StorageError>;
    async fn process_schema_work(
        &self,
        lease: StorageTaskLease,
        limits: StorageSchemaBatchLimits,
    ) -> Result<StorageSchemaWork, StorageError>;
    async fn cancel_schema_work(
        &self,
        task_id: TaskId,
        authorized_collection: CollectionId,
        context: &EventContext,
    ) -> Result<StorageMutationOutcome<StorageSchemaWork>, StorageError>;
    async fn list_schema_compliance(
        &self,
        query: StorageSchemaPage,
        status: Option<StorageComplianceStatus>,
    ) -> Result<Vec<StorageObjectCompliance>, StorageError>;
}
