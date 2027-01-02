use super::*;
use hubuum_domain::{PrincipalIdentity, ResourceIdentity, TaskIdentity};
use hubuum_storage_core::HistoryWarmMigrationPublication;
use hubuum_storage_core::artifacts::DestinationId;
use hubuum_storage_core::{
    ApplicationFence, HistoryArchiveCapture, HistoryArchiveCaptureRequest, HistoryArchiveCatalog,
    HistoryArchiveCatalogGeneration, HistoryArchiveCatalogHandoff, HistoryArchiveCleanupClaim,
    HistoryArchiveCleanupRequest, HistoryArchiveCleanupSettlement, HistoryArchiveCopyHistory,
    HistoryArchiveDescriptor, HistoryArchiveExecutionPermit, HistoryArchiveHandoffSettlement,
    HistoryArchiveHandoffStatus, HistoryArchiveLiveHandoff, HistoryArchivePublicationClaim,
    HistoryArchivePublicationRequest, HistoryArchiveRetrievalAdmission,
    HistoryArchiveRetrievalObservation, HistoryArchiveRetrievalPoll,
    HistoryArchiveRetrievalRequest, HistoryArchiveRewriteInventory, HistoryArchiveRewriteTargets,
    HistoryArchiveSettledPublication, HistoryArchiveStorage, HistoryArchiveVerifiedCheckpoint,
    StorageRecordIdentity,
};
use hubuum_storage_core::{
    HistoryArchiveCatalogWindow, HistoryArchiveCatalogWindowReview, HistoryWarmArchiveReadback,
};
use hubuum_storage_core::{HistoryArchiveDestinationReview, HistoryArchiveDispatchReceipt};
use hubuum_storage_core::{
    HistoryArchiveKeyResolution, HistoryArchiveReadyResult, HistoryArchiveSubmissionKey,
};
use hubuum_storage_core::{
    HistoryArchivePathCheck, HistoryArchiveTimelineCheck, HistoryArchiveTimelineSnapshot,
    HistoryArchiveTimelineStage,
};
use hubuum_storage_core::{
    HistoryArchiveRefusalCheck, HistoryArchiveTimelineAdmissions, HistoryArchiveTimelineBatch,
};
use hubuum_storage_core::{HistoryArchiveRetrievalAccess, HistoryArchiveRetrievalSnapshot};
use hubuum_storage_core::{HistoryExpiryTaskAdmission, HistoryWarmMigrationSubmission};
use hubuum_storage_core::{HistoryWarmMigrationAttempt, HistoryWarmMigrationAttemptRequest};
use uuid::Uuid;

#[async_trait]
impl HistoryArchiveStorage for StorageHandle {
    async fn handoff_history_warm_migration(
        &self,
        publication: &HistoryWarmMigrationPublication,
    ) -> Result<HistoryArchiveCatalogGeneration, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::History,
            "handoff_history_warm_migration",
            async {
                dispatch_backend!(self, |backend| backend
                    .handoff_history_warm_migration(publication)
                    .await)
            },
        )
        .await
    }

    async fn reserve_history_warm_migration_attempt(
        &self,
        request: HistoryWarmMigrationAttemptRequest,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryWarmMigrationAttempt, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::History,
            "reserve_history_warm_migration_attempt",
            async {
                dispatch_backend!(self, |backend| backend
                    .reserve_history_warm_migration_attempt(request, permit)
                    .await)
            },
        )
        .await
    }

    async fn submit_history_warm_migration_task(
        &self,
        request: HistoryWarmMigrationSubmission,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryExpiryTaskAdmission, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::History,
            "submit_history_warm_migration_task",
            async {
                dispatch_backend!(self, |backend| backend
                    .submit_history_warm_migration_task(request, permit)
                    .await)
            },
        )
        .await
    }

    async fn lookup_history_archive_submission(
        &self,
        key: &HistoryArchiveSubmissionKey,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchiveKeyResolution, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::History,
            "lookup_history_archive_submission",
            async {
                dispatch_backend!(self, |backend| backend
                    .lookup_history_archive_submission(key, permit)
                    .await)
            },
        )
        .await
    }

    async fn review_history_archive_task(
        &self,
        request: HistoryArchiveCaptureRequest,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<hubuum_storage_core::HistoryArchiveTaskReview, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::History,
            "review_history_archive_task",
            async {
                dispatch_backend!(self, |backend| backend
                    .review_history_archive_task(request, permit)
                    .await)
            },
        )
        .await
    }

    async fn review_warm_archive_retirement(
        &self,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<Option<HistoryArchiveSettledPublication>, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::History,
            "review_warm_archive_retirement",
            async {
                dispatch_backend!(self, |backend| backend
                    .review_warm_archive_retirement(permit)
                    .await)
            },
        )
        .await
    }

    async fn retire_warm_archive_source(
        &self,
        readback: &HistoryWarmArchiveReadback,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<(), StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::History,
            "retire_warm_archive_source",
            async {
                dispatch_backend!(self, |backend| backend
                    .retire_warm_archive_source(readback, permit)
                    .await)
            },
        )
        .await
    }

    async fn admit_history_archive_task(
        &self,
        admission: hubuum_storage_core::HistoryArchiveTaskAdmission,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<hubuum_storage_core::HistoryArchiveTaskOutcome, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::History,
            "admit_history_archive_task",
            async {
                dispatch_backend!(self, |backend| backend
                    .admit_history_archive_task(admission, permit)
                    .await)
            },
        )
        .await
    }
    async fn review_history_archive_destination(
        &self,
        destination: DestinationId,
        fence: ApplicationFence,
    ) -> Result<HistoryArchiveDestinationReview, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::History,
            "review_history_archive_destination",
            async {
                dispatch_backend!(self, |backend| backend
                    .review_history_archive_destination(destination, fence)
                    .await)
            },
        )
        .await
    }

    async fn review_history_archive_catalog_window(
        &self,
        window: HistoryArchiveCatalogWindow,
        fence: ApplicationFence,
    ) -> Result<HistoryArchiveCatalogWindowReview, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::History,
            "review_history_archive_catalog_window",
            async {
                dispatch_backend!(self, |backend| backend
                    .review_history_archive_catalog_window(window, fence)
                    .await)
            },
        )
        .await
    }

    async fn history_archive_rewrite_inventory(
        &self,
        targets: &HistoryArchiveRewriteTargets,
        fence: ApplicationFence,
    ) -> Result<HistoryArchiveRewriteInventory, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::History,
            "history_archive_rewrite_inventory",
            async {
                dispatch_backend!(self, |backend| backend
                    .history_archive_rewrite_inventory(targets, fence)
                    .await)
            },
        )
        .await
    }

    async fn history_archive_task_result(
        &self,
        task: TaskIdentity,
        principal: PrincipalIdentity,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<Option<HistoryArchiveReadyResult>, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::History,
            "history_archive_task_result",
            async {
                dispatch_backend!(self, |backend| backend
                    .history_archive_task_result(task, principal, permit)
                    .await)
            },
        )
        .await
    }

    async fn resume_history_archive_retrieval(
        &self,
        id: Uuid,
        principal: PrincipalIdentity,
        access: HistoryArchiveRetrievalAccess,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<Option<HistoryArchiveRetrievalSnapshot>, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::History,
            "resume_history_archive_retrieval",
            async {
                dispatch_backend!(self, |backend| backend
                    .resume_history_archive_retrieval(id, principal, access, permit)
                    .await)
            },
        )
        .await
    }

    async fn claim_history_archive_retrieval_poll(
        &self,
        destination: DestinationId,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<Option<HistoryArchiveRetrievalPoll>, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::History,
            "claim_history_archive_retrieval_poll",
            async {
                dispatch_backend!(self, |backend| backend
                    .claim_history_archive_retrieval_poll(destination, permit)
                    .await)
            },
        )
        .await
    }

    async fn confirm_history_archive_dispatch(
        &self,
        receipt: &HistoryArchiveDispatchReceipt,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<(), StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::History,
            "confirm_history_archive_dispatch",
            async {
                dispatch_backend!(self, |backend| backend
                    .confirm_history_archive_dispatch(receipt, permit)
                    .await)
            },
        )
        .await
    }

    async fn record_history_archive_retrieval_observation(
        &self,
        poll: &HistoryArchiveRetrievalPoll,
        observation: HistoryArchiveRetrievalObservation,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<(), StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::History,
            "record_history_archive_retrieval_observation",
            async {
                dispatch_backend!(self, |backend| backend
                    .record_history_archive_retrieval_observation(poll, observation, permit)
                    .await)
            },
        )
        .await
    }

    async fn withdraw_history_archive_retrieval(
        &self,
        capture: Uuid,
        principal: PrincipalIdentity,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<(), StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::History,
            "withdraw_history_archive_retrieval",
            async {
                dispatch_backend!(self, |backend| backend
                    .withdraw_history_archive_retrieval(capture, principal, permit)
                    .await)
            },
        )
        .await
    }

    async fn reserve_history_archive_retrieval(
        &self,
        request: &HistoryArchiveRetrievalRequest,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchiveRetrievalAdmission, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::History,
            "reserve_history_archive_retrieval",
            async {
                dispatch_backend!(self, |backend| backend
                    .reserve_history_archive_retrieval(request, permit)
                    .await)
            },
        )
        .await
    }

    async fn history_archive_copy_history(
        &self,
        target: StorageRecordIdentity,
        fence: ApplicationFence,
    ) -> Result<HistoryArchiveCopyHistory, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::History,
            "history_archive_copy_history",
            async {
                dispatch_backend!(self, |backend| backend
                    .history_archive_copy_history(target, fence)
                    .await)
            },
        )
        .await
    }

    async fn complete_history_archive_handoff(
        &self,
        completion: &HistoryArchiveLiveHandoff,
    ) -> Result<(), StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::History,
            "complete_history_archive_handoff",
            async {
                dispatch_backend!(self, |backend| backend
                    .complete_history_archive_handoff(completion)
                    .await)
            },
        )
        .await
    }

    async fn load_history_archive_handoff(
        &self,
        request: &HistoryArchiveCleanupRequest,
    ) -> Result<HistoryArchiveHandoffStatus, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::History,
            "load_history_archive_handoff",
            async {
                dispatch_backend!(self, |backend| backend
                    .load_history_archive_handoff(request)
                    .await)
            },
        )
        .await
    }
    async fn settle_history_archive_handoff(
        &self,
        settlement: HistoryArchiveHandoffSettlement,
    ) -> Result<(), StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::History,
            "settle_history_archive_handoff",
            async {
                dispatch_backend!(self, |backend| backend
                    .settle_history_archive_handoff(settlement)
                    .await)
            },
        )
        .await
    }
    async fn load_history_archive_cleanup(
        &self,
        request: &HistoryArchiveCleanupRequest,
    ) -> Result<HistoryArchiveCleanupClaim, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::History,
            "load_history_archive_cleanup",
            async {
                dispatch_backend!(self, |backend| backend
                    .load_history_archive_cleanup(request)
                    .await)
            },
        )
        .await
    }
    async fn settle_history_archive_cleanup(
        &self,
        settlement: HistoryArchiveCleanupSettlement,
    ) -> Result<(), StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::History,
            "settle_history_archive_cleanup",
            async {
                dispatch_backend!(self, |backend| backend
                    .settle_history_archive_cleanup(settlement)
                    .await)
            },
        )
        .await
    }
    async fn checkpoint_verified_history_archive(
        &self,
        checkpoint: HistoryArchiveVerifiedCheckpoint<'_>,
    ) -> Result<(), StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::History,
            "checkpoint_verified_history_archive",
            async {
                dispatch_backend!(self, |backend| backend
                    .checkpoint_verified_history_archive(checkpoint)
                    .await)
            },
        )
        .await
    }
    async fn handoff_history_archive(
        &self,
        handoff: HistoryArchiveCatalogHandoff<'_>,
    ) -> Result<HistoryArchiveCatalog, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::History,
            "handoff_history_archive",
            async {
                dispatch_backend!(self, |backend| backend
                    .handoff_history_archive(handoff)
                    .await)
            },
        )
        .await
    }
    async fn claim_history_archive_publication(
        &self,
        request: HistoryArchivePublicationRequest,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchivePublicationClaim, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::History,
            "claim_history_archive_publication",
            async {
                dispatch_backend!(self, |backend| backend
                    .claim_history_archive_publication(request, permit)
                    .await)
            },
        )
        .await
    }

    async fn history_archive_catalog(
        &self,
        resource: ResourceIdentity,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchiveCatalog, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::History,
            "history_archive_catalog",
            async {
                dispatch_backend!(self, |backend| backend
                    .history_archive_catalog(resource, permit)
                    .await)
            },
        )
        .await
    }
    async fn publish_history_archive(
        &self,
        expected: HistoryArchiveCatalogGeneration,
        descriptors: Vec<HistoryArchiveDescriptor>,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchiveCatalog, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::History,
            "publish_history_archive",
            async {
                dispatch_backend!(self, |backend| backend
                    .publish_history_archive(expected, descriptors, permit)
                    .await)
            },
        )
        .await
    }
    async fn capture_history_archive(
        &self,
        request: HistoryArchiveCaptureRequest,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchiveCapture, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::History,
            "capture_history_archive",
            async {
                dispatch_backend!(self, |backend| backend
                    .capture_history_archive(request, permit)
                    .await)
            },
        )
        .await
    }
    async fn capture_history_archive_timeline_batch(
        &self,
        batch: HistoryArchiveTimelineBatch<'_>,
    ) -> Result<HistoryArchiveTimelineAdmissions, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::History,
            "capture_history_archive_timeline_batch",
            async {
                dispatch_backend!(self, |backend| backend
                    .capture_history_archive_timeline_batch(batch)
                    .await)
            },
        )
        .await
    }
    async fn history_archive_capture(
        &self,
        id: Uuid,
        principal: PrincipalIdentity,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<Option<HistoryArchiveCapture>, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::History,
            "history_archive_capture",
            async {
                dispatch_backend!(self, |backend| backend
                    .history_archive_capture(id, principal, permit)
                    .await)
            },
        )
        .await
    }
    async fn validate_history_archive_path(
        &self,
        check: &HistoryArchivePathCheck,
    ) -> Result<(), StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::History,
            "validate_history_archive_path",
            async {
                dispatch_backend!(self, |backend| backend
                    .validate_history_archive_path(check)
                    .await)
            },
        )
        .await
    }
    async fn validate_history_archive_refusal(
        &self,
        check: &HistoryArchiveRefusalCheck<'_>,
    ) -> Result<(), StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::History,
            "validate_history_archive_refusal",
            async {
                dispatch_backend!(self, |backend| backend
                    .validate_history_archive_refusal(check)
                    .await)
            },
        )
        .await
    }
    async fn validate_history_archive_timeline(
        &self,
        check: &HistoryArchiveTimelineCheck<'_>,
    ) -> Result<(), StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::History,
            "validate_history_archive_timeline",
            async {
                dispatch_backend!(self, |backend| backend
                    .validate_history_archive_timeline(check)
                    .await)
            },
        )
        .await
    }
    async fn stage_history_archive_timeline(
        &self,
        stage: &HistoryArchiveTimelineStage<'_>,
    ) -> Result<(), StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::History,
            "stage_history_archive_timeline",
            async {
                dispatch_backend!(self, |backend| backend
                    .stage_history_archive_timeline(stage)
                    .await)
            },
        )
        .await
    }
    async fn load_history_archive_timeline(
        &self,
        id: Uuid,
        principal: PrincipalIdentity,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<Option<HistoryArchiveTimelineSnapshot>, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::History,
            "load_history_archive_timeline",
            async {
                dispatch_backend!(self, |backend| backend
                    .load_history_archive_timeline(id, principal, permit)
                    .await)
            },
        )
        .await
    }
    async fn reserve_history_archive_read(
        &self,
        id: Uuid,
        principal: PrincipalIdentity,
        bytes: u64,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchiveCapture, StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::History,
            "reserve_history_archive_read",
            async {
                dispatch_backend!(self, |backend| backend
                    .reserve_history_archive_read(id, principal, bytes, permit)
                    .await)
            },
        )
        .await
    }
}
