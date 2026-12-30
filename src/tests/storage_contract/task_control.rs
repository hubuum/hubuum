use super::*;
use crate::tests::asserts::expect_legacy_task;
use chrono::Utc;
use hubuum_storage_conformance::{verify_task_acknowledgement, verify_task_output_identity};
use hubuum_storage_core::{
    StorageTask, StorageTaskCancellationChange, StorageTaskCancellationRequest,
    StorageTaskExecutionAdmission, TaskAdmissionPolicy, TaskByteLimit, TaskCapacityLimit,
    TaskCapacityStorage, TaskOutputState, TaskScopeCapacity,
};
use hubuum_storage_core::{StorageTaskClaimRequest, TaskWorkerId, TaskWorkerKinds};
use hubuum_task_core::{TaskCancellationReason, TaskExecutionLimit, TaskStopReason};
use rstest::rstest;
use tokio::time::{sleep, timeout};

#[derive(Clone, Copy)]
enum CleanupCase {
    Original,
    WrongClaim,
    Callback,
}

#[rstest]
#[case::original(CleanupCase::Original)]
#[case::foreign_claim(CleanupCase::WrongClaim)]
#[case::nested_callback(CleanupCase::Callback)]
#[tokio::test]
async fn stopped_task_cleanup_uses_only_the_exact_original_binding(
    #[case] case: CleanupCase,
    #[values(TaskStopReason::Cancelled, TaskStopReason::DeadlineExceeded)] reason: TaskStopReason,
) {
    use hubuum_storage_core::artifacts::{
        ArtifactIdentity, ArtifactLimits, ArtifactReservation, Destination, DestinationId,
        TaskArtifactCleanup,
    };
    use hubuum_task_core::TaskExecutionContext;
    let _permit = postgres_permit().await;
    for environment in available_backend_environments() {
        let fixture = Fixture::new(environment, StorageTaskKind::Backup).await;
        let lease = fixture.claim().await;
        let store = fixture.backend.artifact_store();
        let destination =
            Destination::new(DestinationId::generate(), prefix("exact_cleanup")).unwrap();
        store.register_destination(&destination).await.unwrap();
        let identity = ArtifactIdentity::new(destination.id());
        let limits = ArtifactLimits::builder()
            .artifact_bytes(1024)
            .blocks(1)
            .build()
            .unwrap();
        store.stage(&identity, limits).await.unwrap();
        store
            .bind_task(
                &identity,
                &lease,
                ArtifactReservation::new(*uuid::Uuid::new_v4().as_bytes(), 0, 1024 * 1024).unwrap(),
                Utc::now() + chrono::Duration::hours(1),
            )
            .await
            .unwrap();
        let (execution, stop) = TaskExecutionContext::new(Duration::from_secs(60)).unwrap();
        stop.request_stop(reason);
        let scope = StorageExecutionScope::default().with_task_execution(Some(execution));
        assert!(
            fixture
                .backend
                .run_in_scope(scope.clone(), store.abort(&identity))
                .await
                .is_err()
        );
        let original = matches!(case, CleanupCase::Original);
        let cleanup_lease = match case {
            CleanupCase::WrongClaim => StorageTaskLease::new(
                lease.task_id(),
                StorageTaskClaimToken::new(uuid::Uuid::new_v4().to_string()),
            ),
            _ => lease,
        };
        let scope = if matches!(case, CleanupCase::Callback) {
            scope.with_storage_callback()
        } else {
            scope
        };
        let result = fixture
            .backend
            .run_in_scope(
                scope,
                store.abort_task(&TaskArtifactCleanup::new(identity.clone(), cleanup_lease)),
            )
            .await;
        // A rejected capability must leave the original attempt writable; a
        // confirmed abort must fence even an otherwise admitted late writer.
        let late = store.append(&identity, 0, b"late output").await;
        store.abort(&identity).await.unwrap();
        fixture.cleanup().await;
        assert_eq!(result.is_ok(), original);
        assert_eq!(late.is_err(), original);
    }
}

#[tokio::test]
async fn recovered_deletion_authority_prevents_memory_task_claims() {
    use hubuum_storage_core::{DeletionControlStorage, DeletionSubject};
    use uuid::Uuid;

    let fixture = Fixture::new(
        BackendTestEnvironment::Memory {
            storage: MemoryStorage::new(),
        },
        StorageTaskKind::Import,
    )
    .await;
    assert_eq!(fixture.task.status(), StorageTaskStatus::Queued);
    let before = fixture.backend.read_deletion_control().await.unwrap();
    let required = before
        .record_intent(
            Uuid::new_v4(),
            DeletionSubject::Version {
                identity: serde_json::from_value(serde_json::json!(Uuid::new_v4())).unwrap(),
            },
            vec![Uuid::new_v4()],
        )
        .unwrap();
    fixture
        .backend
        .commit_deletion_control(before.recover_from(required.next()).unwrap())
        .await
        .unwrap();
    assert!(
        fixture
            .backend
            .claim_next_task(StorageTaskClaimRequest::new(
                TaskWorkerId::generate(),
                StorageTaskLeaseDuration::from_milliseconds(60_000).unwrap(),
            ))
            .await
            .unwrap()
            .is_none()
    );
}

pub(super) struct Fixture {
    pub(super) environment: BackendTestEnvironment,
    pub(super) backend: StorageHandle,
    user: BackendUserFixture,
    pub(super) task: StorageTask,
}

#[rstest]
#[case::export(StorageTaskKind::Export)]
#[case::backup(StorageTaskKind::Backup)]
#[actix_web::test]
async fn output_availability_is_resolved_at_atomic_completion(#[case] kind: StorageTaskKind) {
    let _permit = postgres_permit().await;
    for environment in available_backend_environments() {
        let fixture = Fixture::new(environment, kind).await;
        let completed = fixture.complete_output().await;
        let ready_at = completed.finished_at().unwrap();
        let expires_at = match kind {
            StorageTaskKind::Export => match fixture
                .backend
                .get_export_output(fixture.task.id().into())
                .await
                .unwrap()
            {
                StorageTaskOutputLookup::Available(output) => output.output_expires_at(),
                _ => panic!("newly ready output unavailable"),
            },
            StorageTaskKind::Backup => match fixture
                .backend
                .get_backup_output(fixture.task.id().into())
                .await
                .unwrap()
            {
                StorageTaskOutputLookup::Available(output) => output.output_expires_at(),
                _ => panic!("newly ready backup unavailable"),
            },
            _ => unreachable!(),
        };
        assert_eq!(expires_at, ready_at + chrono::Duration::hours(48));
        fixture.cleanup().await;
    }
}

#[rstest]
#[case::export(StorageTaskKind::Export)]
#[case::backup(StorageTaskKind::Backup)]
#[actix_web::test]
async fn task_output_requires_the_selected_identity(#[case] kind: StorageTaskKind) {
    let _permit = postgres_permit().await;
    for environment in available_backend_environments() {
        let fixture = Fixture::new(environment, kind).await;
        let completed = fixture.complete_output().await;
        verify_task_output_identity(&fixture.backend, &completed)
            .await
            .unwrap();
        fixture.cleanup().await;
    }
}

#[actix_web::test]
async fn stale_identity_cannot_cancel_replacement() {
    use hubuum_domain::TaskIdentity;
    let _permit = postgres_permit().await;
    for environment in available_backend_environments() {
        let fixture = Fixture::new(environment, StorageTaskKind::Import).await;
        let stale = fixture
            .task
            .clone()
            .with_identity(Some(TaskIdentity::generate()));
        let request = StorageTaskCancellationRequest::new(&stale, EventContext::system());
        let result = fixture.backend.request_task_cancellation(request).await;
        assert_eq!(result.unwrap_err().kind(), StorageErrorKind::NotFound);
        let (after, _) = fixture
            .backend
            .get_task_access(fixture.task.id())
            .await
            .unwrap()
            .into_parts();
        assert_eq!(after, fixture.task);
        fixture.cleanup().await;
    }
}

#[rstest]
#[case::events(false)]
#[case::import_results(true)]
#[actix_web::test]
async fn task_children_require_the_selected_identity(
    #[case] results: bool,
    #[values(true, false)] include_total: bool,
) {
    use hubuum_domain::TaskIdentity;
    use hubuum_storage_core::StorageTaskReadTarget;
    let _permit = postgres_permit().await;
    for environment in available_backend_environments() {
        let fixture = Fixture::new(environment, StorageTaskKind::Import).await;
        let id = fixture.task.id();
        fixture
            .backend
            .record_import_results(vec![
                StorageImportResult::builder(id, "collection", "create", "succeeded").build(),
            ])
            .await
            .unwrap();
        let identity = fixture.task.identity().unwrap();
        for expected in [identity, TaskIdentity::generate()] {
            let query = StorageTaskChildListQuery::for_target(
                StorageTaskReadTarget::new(id, Some(expected)),
                QueryOptions::new(vec![], vec![], Some(10), None, include_total).unwrap(),
            );
            let page = if results {
                fixture
                    .backend
                    .list_import_task_results(query)
                    .await
                    .map(|p| p.into_parts().0.len())
            } else {
                fixture
                    .backend
                    .list_task_events(query)
                    .await
                    .map(|p| p.into_parts().0.len())
            };
            if identity == expected {
                assert!(page.unwrap() > 0);
            } else {
                assert_eq!(page.unwrap_err().kind(), StorageErrorKind::NotFound);
            }
        }
        fixture.cleanup().await;
    }
}

impl Fixture {
    async fn complete_output(&self) -> StorageTask {
        use hubuum_storage_core::{
            StorageBackupTaskArtifact, StorageExportTaskArtifact, StorageExportTaskArtifactContent,
            StorageOutputAvailability,
        };
        let lease = self.claim().await;
        // The prepared artifact carries a duration without consuming any of it
        // until the adapter publishes the result in its completion transaction.
        let availability = StorageOutputAvailability::after_ready_seconds(48 * 60 * 60).unwrap();
        let payload = match self.task.kind() {
            StorageTaskKind::Export => StorageTaskCompletionPayload::Export(
                StorageExportTaskArtifact::builder(
                    "application/json",
                    StorageExportTaskArtifactContent::Json(serde_json::json!({"ready":true})),
                    serde_json::json!({}),
                    serde_json::json!([]),
                    availability,
                )
                .try_build()
                .unwrap(),
            ),
            StorageTaskKind::Backup => StorageTaskCompletionPayload::Backup(
                StorageBackupTaskArtifact::try_new(b"{}".to_vec(), availability).unwrap(),
            ),
            _ => unreachable!(),
        };
        self.backend
            .complete_task(StorageTaskCompletion::new(
                StorageTaskTerminalUpdate::new(
                    lease,
                    StorageTaskTerminalStatus::Succeeded,
                    StorageTaskResultCounts::try_new(1, 1, 0).unwrap(),
                ),
                StorageTaskEventInput::new("succeeded", "Result ready"),
                payload,
            ))
            .await
            .unwrap()
    }

    pub(super) async fn new(environment: BackendTestEnvironment, kind: StorageTaskKind) -> Self {
        Self::with_total(environment, kind, 1).await
    }
    async fn with_total(
        environment: BackendTestEnvironment,
        kind: StorageTaskKind,
        total: i32,
    ) -> Self {
        Self::with_metadata(environment, kind, total, None).await
    }
    async fn with_metadata(
        environment: BackendTestEnvironment,
        kind: StorageTaskKind,
        total: i32,
        metadata: Option<hubuum_storage_core::StorageTaskMetadata>,
    ) -> Self {
        let backend = environment.storage();
        let user = create_backend_user(&backend, &prefix("task_control_user")).await;
        let task = backend
            .create_task(
                StorageTaskCreateRequest::builder(
                    kind,
                    user.principal_id,
                    serde_json::json!({"private": "redact me"}),
                    total,
                )
                .metadata(metadata)
                .try_build()
                .unwrap(),
            )
            .await
            .map(expect_legacy_task)
            .unwrap();
        Self {
            environment,
            backend,
            user,
            task,
        }
    }
    pub(super) fn request(&self) -> StorageTaskCancellationRequest {
        StorageTaskCancellationRequest::new(&self.task, EventContext::system()).reason(Some(
            TaskCancellationReason::new("withdraw this task").unwrap(),
        ))
    }
    pub(super) async fn claim(&self) -> StorageTaskLease {
        self.claim_with_duration(60_000).await
    }
    async fn claim_with_duration(&self, millis: i64) -> StorageTaskLease {
        let duration = StorageTaskLeaseDuration::from_milliseconds(millis).unwrap();
        let claim = match &self.environment {
            BackendTestEnvironment::Postgres { pool } => {
                hubuum_storage_postgres::test_support::claim_task_by_id_with_lease(
                    pool,
                    self.task.id(),
                    duration,
                )
                .await
                .unwrap()
            }
            BackendTestEnvironment::Memory { .. } => self
                .backend
                .claim_next_task(
                    StorageTaskClaimRequest::new(TaskWorkerId::generate(), duration)
                        .with_kinds(TaskWorkerKinds::new(&[self.task.kind()]).unwrap()),
                )
                .await
                .unwrap()
                .unwrap(),
        };
        assert_eq!(claim.task().id(), self.task.id());
        claim.lease().clone()
    }
    async fn events(&self) -> Vec<String> {
        self.backend
            .list_task_events(StorageTaskChildListQuery::new(
                self.task.id(),
                QueryOptions::new(Vec::new(), Vec::new(), Some(100), None, true).unwrap(),
            ))
            .await
            .unwrap()
            .into_parts()
            .0
            .into_iter()
            .map(|event| event.event_type().to_owned())
            .collect()
    }
    pub(super) async fn cleanup(self) {
        if let BackendTestEnvironment::Postgres { pool } = self.environment {
            hubuum_storage_postgres::test_support::delete_task(&pool, self.task.id())
                .await
                .unwrap();
        }
        delete_backend_user(&self.backend, self.user).await;
    }
}

#[actix_web::test]
async fn postgres_review_excludes_a_failure_still_being_finalized() {
    let _permit = postgres_permit().await;
    let fixture = Fixture::new(
        BackendTestEnvironment::Postgres {
            pool: pool().get_ref().clone(),
        },
        StorageTaskKind::Export,
    )
    .await;
    let lease = fixture.claim().await;
    let gate = PostgresFaultController::pausing(PostgresFaultPoint::TaskFinalizeAfterEvent);
    let writer = gate.run(fixture.backend.fail_task(StorageTaskFailure::new(
        lease,
        "export failure",
        StorageTaskEventInput::new("failed", "export failure"),
    )));
    let reviewer = async {
        gate.wait_until_reached().await;
        let cutoff = fixture.backend.task_review_cutoff().await.unwrap();
        gate.resume();
        cutoff
    };
    let (failed, cutoff) = timeout(Duration::from_secs(10), async {
        tokio::join!(writer, reviewer)
    })
    .await
    .unwrap();
    assert!(failed.unwrap().finished_at().unwrap() >= cutoff);
    fixture.cleanup().await;
}

#[actix_web::test]
async fn shared_reviews_preserve_failed_results_and_filter_counts() {
    use hubuum_storage_core::StorageTaskSearch;

    let _permit = postgres_permit().await;
    for environment in available_backend_environments() {
        let fixture = Fixture::new(environment, StorageTaskKind::Export).await;
        assert!(fixture.task.review_target().is_none());
        let lease = fixture.claim().await;
        let before = fixture.backend.task_review_cutoff().await.unwrap();
        let failed = fixture
            .backend
            .fail_task(StorageTaskFailure::new(
                lease,
                "export failure",
                StorageTaskEventInput::new("failed", "export failure"),
            ))
            .await
            .unwrap();
        assert!(failed.finished_at().unwrap() >= before);
        let events = fixture.events().await;
        verify_task_acknowledgement(&fixture.backend, &failed)
            .await
            .unwrap();
        assert_eq!(fixture.events().await, events);
        let query = StorageTaskListQuery::new(
            Some(fixture.user.principal_id),
            None,
            Some(StorageTaskStatus::Failed),
            QueryOptions::new(vec![], vec![], Some(1), None, true).unwrap(),
        )
        .searching(StorageTaskSearch::default().with_acknowledged(Some(false)));
        let (rows, count) = fixture
            .backend
            .list_tasks(query)
            .await
            .unwrap()
            .into_parts();
        assert!(rows.is_empty());
        assert_eq!(count, Some(0));
        fixture.cleanup().await;
    }
}

#[rstest]
#[case::submitter(false)]
#[case::identity(true)]
#[actix_web::test]
async fn stale_target_prevents_review_of_the_entire_batch(#[case] changed_identity: bool) {
    use hubuum_domain::TaskIdentity;
    let _permit = postgres_permit().await;
    for environment in available_backend_environments() {
        let first = Fixture::new(environment.clone(), StorageTaskKind::Export).await;
        let second = Fixture::new(environment, StorageTaskKind::Export).await;
        let cancel = async |fixture: &Fixture| {
            fixture
                .backend
                .request_task_cancellation(fixture.request())
                .await
                .unwrap()
        };
        let valid = cancel(&first).await;
        let other = cancel(&second).await;
        let task = other.task();
        let stale = StorageTask::builder(
            task.id(),
            task.kind(),
            task.status(),
            task.created_at(),
            task.updated_at(),
        )
        .submitted_by(if changed_identity {
            task.submitted_by()
        } else {
            Some(first.user.principal_id)
        })
        .finished_at(task.finished_at())
        .try_build()
        .unwrap()
        .with_identity(if changed_identity {
            Some(TaskIdentity::generate())
        } else {
            task.identity()
        });
        let error = first
            .backend
            .acknowledge_tasks(vec![
                valid.task().review_target().unwrap(),
                stale.review_target().unwrap(),
            ])
            .await
            .unwrap_err();
        assert_eq!(error.kind(), StorageErrorKind::Conflict);
        for fixture in [first, second] {
            let (stored, _) = fixture
                .backend
                .get_task_access(fixture.task.id())
                .await
                .unwrap()
                .into_parts();
            assert!(stored.control().acknowledged_at().is_none());
            fixture.cleanup().await;
        }
    }
}

#[rstest]
#[case(StorageTaskKind::Import)]
#[case(StorageTaskKind::Export)]
#[case(StorageTaskKind::Backup)]
#[case(StorageTaskKind::Reindex)]
#[case(StorageTaskKind::RemoteCall)]
#[case(StorageTaskKind::SchemaValidation)]
#[case(StorageTaskKind::SchemaProfiling)]
#[actix_web::test]
async fn queued_stop_is_terminal_redacted_and_idempotent(#[case] kind: StorageTaskKind) {
    let _permit = postgres_permit().await;
    for environment in available_backend_environments() {
        let fixture = Fixture::new(environment, kind).await;
        let stopped = fixture
            .backend
            .request_task_cancellation(fixture.request())
            .await
            .unwrap();
        assert_eq!(
            stopped.change(),
            StorageTaskCancellationChange::CancelledQueued
        );
        assert_eq!(stopped.task().status(), StorageTaskStatus::Cancelled);
        assert!(stopped.task().request_payload().is_none());
        assert!(stopped.task().lease_expires_at().is_none());
        assert_eq!(
            stopped.task().control().terminal_reason(),
            Some(TaskStopReason::Cancelled)
        );
        let repeated = fixture
            .backend
            .request_task_cancellation(
                fixture
                    .request()
                    .expected_status(Some(StorageTaskStatus::Queued)),
            )
            .await
            .unwrap();
        assert_eq!(repeated.change(), StorageTaskCancellationChange::Unchanged);
        assert_eq!(
            fixture
                .events()
                .await
                .iter()
                .filter(|event| event.as_str() == "cancelled")
                .count(),
            1
        );
        fixture.cleanup().await;
    }
}

#[actix_web::test]
async fn active_stop_is_durable_and_retains_lease_until_acknowledgement() {
    let _permit = postgres_permit().await;
    for environment in available_backend_environments() {
        let fixture = Fixture::new(environment, StorageTaskKind::Import).await;
        let lease = fixture.claim().await;
        let requested = fixture
            .backend
            .request_task_cancellation(fixture.request())
            .await
            .unwrap();
        assert_eq!(requested.change(), StorageTaskCancellationChange::Requested);
        assert!(requested.task().status().is_active());
        // A separately composed handle represents a different replica.
        let replica = fixture.environment.storage();
        assert_eq!(
            replica
                .poll_task_execution(lease.clone())
                .await
                .unwrap()
                .stop_reason(),
            Some(TaskStopReason::Cancelled)
        );
        assert!(
            replica
                .renew_task_lease(
                    lease.clone(),
                    StorageTaskLeaseDuration::from_milliseconds(60_000).unwrap()
                )
                .await
                .unwrap()
        );
        let finished = replica.acknowledge_task_stop(lease.clone()).await.unwrap();
        assert_eq!(finished.status(), StorageTaskStatus::Cancelled);
        assert!(
            !replica
                .renew_task_lease(
                    lease,
                    StorageTaskLeaseDuration::from_milliseconds(60_000).unwrap()
                )
                .await
                .unwrap()
        );
        fixture.cleanup().await;
    }
}

#[actix_web::test]
async fn queued_only_withdrawal_rejects_a_claimed_task_without_requesting_stop() {
    let _permit = postgres_permit().await;
    for environment in available_backend_environments() {
        let fixture = Fixture::new(environment, StorageTaskKind::Import).await;
        let lease = fixture.claim().await;
        let error = fixture
            .backend
            .request_task_cancellation(
                fixture
                    .request()
                    .expected_status(Some(StorageTaskStatus::Queued)),
            )
            .await
            .unwrap_err();
        assert_eq!(error.kind(), StorageErrorKind::Conflict);
        assert!(
            fixture
                .backend
                .poll_task_execution(lease)
                .await
                .unwrap()
                .control()
                .cancellation()
                .is_none()
        );
        fixture.cleanup().await;
    }
}

#[actix_web::test]
async fn execution_deadline_is_pinned_independently_of_renewed_leases() {
    let _permit = postgres_permit().await;
    for environment in available_backend_environments() {
        let fixture = Fixture::new(environment, StorageTaskKind::Import).await;
        let lease = fixture.claim().await;
        let first = fixture
            .backend
            .admit_task_execution(StorageTaskExecutionAdmission::new(
                lease.clone(),
                TaskExecutionLimit::from_milliseconds(60_000).unwrap(),
            ))
            .await
            .unwrap();
        fixture
            .backend
            .renew_task_lease(
                lease.clone(),
                StorageTaskLeaseDuration::from_milliseconds(120_000).unwrap(),
            )
            .await
            .unwrap();
        let second = fixture
            .environment
            .storage()
            .admit_task_execution(StorageTaskExecutionAdmission::new(
                lease,
                TaskExecutionLimit::from_milliseconds(180_000).unwrap(),
            ))
            .await
            .unwrap();
        assert_eq!(first.control().deadline(), second.control().deadline());
        fixture.cleanup().await;
    }
}

#[actix_web::test]
async fn requested_cancellation_wins_later_success_finalization() {
    let _permit = postgres_permit().await;
    for environment in available_backend_environments() {
        let fixture = Fixture::new(environment, StorageTaskKind::Import).await;
        let lease = fixture.claim().await;
        fixture
            .backend
            .request_task_cancellation(fixture.request())
            .await
            .unwrap();
        let completed = fixture
            .backend
            .complete_task(StorageTaskCompletion::new(
                StorageTaskTerminalUpdate::new(
                    lease,
                    StorageTaskTerminalStatus::Succeeded,
                    StorageTaskResultCounts::try_new(1, 1, 0).unwrap(),
                ),
                StorageTaskEventInput::new("succeeded", "must not be recorded"),
                StorageTaskCompletionPayload::Import,
            ))
            .await
            .unwrap();
        assert_eq!(completed.status(), StorageTaskStatus::Cancelled);
        assert!(
            !fixture
                .events()
                .await
                .iter()
                .any(|event| event == "succeeded")
        );
        fixture.cleanup().await;
    }
}

#[actix_web::test]
async fn success_committed_before_cancel_remains_successful() {
    let _permit = postgres_permit().await;
    for environment in available_backend_environments() {
        let fixture = Fixture::new(environment, StorageTaskKind::Import).await;
        let lease = fixture.claim().await;
        fixture
            .backend
            .complete_task(StorageTaskCompletion::new(
                StorageTaskTerminalUpdate::new(
                    lease,
                    StorageTaskTerminalStatus::Succeeded,
                    StorageTaskResultCounts::try_new(1, 1, 0).unwrap(),
                ),
                StorageTaskEventInput::new("succeeded", "completed"),
                StorageTaskCompletionPayload::Import,
            ))
            .await
            .unwrap();
        let outcome = fixture
            .backend
            .request_task_cancellation(fixture.request())
            .await
            .unwrap();
        assert_eq!(outcome.task().status(), StorageTaskStatus::Succeeded);
        assert_eq!(outcome.change(), StorageTaskCancellationChange::Unchanged);
        assert!(
            !fixture
                .events()
                .await
                .iter()
                .any(|event| event == "cancelled")
        );
        fixture.cleanup().await;
    }
}

#[rstest]
#[case::cancel_requested(false)]
#[case::deadline_expired(true)]
#[actix_web::test]
async fn another_replica_recovers_a_stopped_worker_without_replaying(#[case] deadline: bool) {
    let _permit = postgres_permit().await;
    for environment in available_backend_environments() {
        let fixture = Fixture::new(environment, StorageTaskKind::Import).await;
        let lease = fixture.claim().await;
        let reason = if deadline {
            fixture
                .backend
                .admit_task_execution(StorageTaskExecutionAdmission::new(
                    lease.clone(),
                    TaskExecutionLimit::from_milliseconds(1).unwrap(),
                ))
                .await
                .unwrap();
            TaskStopReason::DeadlineExceeded
        } else {
            fixture
                .backend
                .request_task_cancellation(fixture.request())
                .await
                .unwrap();
            TaskStopReason::Cancelled
        };
        // The worker disappears after admission. A short final renewal lets
        // this test exercise the real expired-lease recovery path on both adapters.
        assert!(
            fixture
                .backend
                .renew_task_lease(
                    lease.clone(),
                    StorageTaskLeaseDuration::from_milliseconds(1).unwrap(),
                )
                .await
                .unwrap()
        );
        let replica = fixture.environment.storage();
        // Other parallel contracts also recover leases. PostgreSQL deliberately
        // skips their locked rows, so a single pass need not finish our task.
        let recovered = timeout(Duration::from_secs(5), async {
            loop {
                replica.recover_expired_task_leases(100).await.unwrap();
                let (task, _) = replica
                    .get_task_access(fixture.task.id())
                    .await
                    .unwrap()
                    .into_parts();
                if task.status().is_terminal() {
                    break task;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("an expired task must reach a terminal state despite concurrent recovery");
        assert_eq!(recovered.status(), StorageTaskStatus::Cancelled);
        assert_eq!(recovered.control().terminal_reason(), Some(reason));
        assert!(
            replica.acknowledge_task_stop(lease).await.is_err(),
            "the abandoned worker is fenced"
        );
        assert_eq!(
            fixture
                .events()
                .await
                .iter()
                .filter(|event| *event == "cancelled")
                .count(),
            1
        );
        fixture.cleanup().await;
    }
}

#[rstest]
#[case::export(StorageTaskKind::Export)]
#[case::backup(StorageTaskKind::Backup)]
#[actix_web::test]
async fn stop_before_artifact_commit_never_publishes_output(#[case] kind: StorageTaskKind) {
    let _permit = postgres_permit().await;
    for environment in available_backend_environments() {
        let fixture = Fixture::new(environment, kind).await;
        let lease = fixture.claim().await;
        fixture
            .backend
            .request_task_cancellation(fixture.request())
            .await
            .unwrap();
        let finished = fixture
            .backend
            .complete_task(StorageTaskCompletion::new(
                StorageTaskTerminalUpdate::new(
                    lease,
                    StorageTaskTerminalStatus::Succeeded,
                    StorageTaskResultCounts::try_new(1, 1, 0).unwrap(),
                ),
                StorageTaskEventInput::new("succeeded", "must not publish"),
                compatibility_completion_payload(kind),
            ))
            .await
            .unwrap();
        assert_eq!(finished.status(), StorageTaskStatus::Cancelled);
        let available = match kind {
            StorageTaskKind::Export => matches!(
                fixture
                    .backend
                    .get_export_output(fixture.task.id().into())
                    .await
                    .unwrap(),
                StorageTaskOutputLookup::Available(_)
            ),
            StorageTaskKind::Backup => matches!(
                fixture
                    .backend
                    .get_backup_output(fixture.task.id().into())
                    .await
                    .unwrap(),
                StorageTaskOutputLookup::Available(_)
            ),
            _ => unreachable!(),
        };
        assert!(!available);
        fixture.cleanup().await;
    }
}

#[actix_web::test]
async fn best_effort_stop_preserves_commits_and_reports_unattempted_count() {
    use hubuum_storage_core::{FencedImportItem, FencedImportPlan};
    let _permit = postgres_permit().await;
    for environment in available_backend_environments() {
        let fixture = Fixture::with_total(environment, StorageTaskKind::Import, 3).await;
        let lease = fixture.claim().await;
        let name = prefix("cancel_best_effort_collection");
        let operation = crate::services::import_boundary::import_operation_to_storage(
            ApplicationImportOperation::CreateCollection(ImportCollectionInput {
                ref_: None,
                name: name.clone(),
                description: "survives cancellation".into(),
                parent_collection_ref: None,
                parent_collection_key: None,
                condition: None,
                timestamps: None,
            }),
        )
        .unwrap();
        let plan = FencedImportPlan::try_new(
            lease.clone(),
            vec![FencedImportItem::new(
                0,
                Some(operation),
                StorageImportResult::builder(
                    fixture.task.id(),
                    "collection",
                    "create",
                    "succeeded",
                )
                .identifier(Some(name.clone()))
                .build(),
            )],
        )
        .unwrap();
        fixture
            .backend
            .apply_claimed_import_best_effort(
                plan,
                crate::services::import_boundary::import_mode_to_storage(ImportMode::default()),
            )
            .await
            .unwrap();
        fixture
            .backend
            .request_task_cancellation(fixture.request())
            .await
            .unwrap();
        let stopped = fixture.backend.acknowledge_task_stop(lease).await.unwrap();
        assert_eq!(stopped.status(), StorageTaskStatus::Cancelled);
        assert_eq!(
            (
                stopped.progress().processed(),
                stopped.progress().succeeded()
            ),
            (1, 1)
        );
        let (rows, _) = fixture
            .backend
            .list_import_task_results(StorageTaskChildListQuery::new(
                fixture.task.id(),
                QueryOptions::new(Vec::new(), Vec::new(), Some(10), None, true).unwrap(),
            ))
            .await
            .unwrap()
            .into_parts();
        let unattempted = rows
            .iter()
            .find(|row| row.outcome() == "unattempted")
            .unwrap();
        assert_eq!(unattempted.details().unwrap()["count"], 2);
        let root = fixture.backend.get_import_root_collection().await.unwrap();
        let collection = fixture
            .backend
            .get_import_collection_child_by_name(root.id(), &name)
            .await
            .unwrap()
            .expect("committed collection remains");
        fixture
            .backend
            .collection_store()
            .delete_collection(collection.id(), &EventContext::system())
            .await
            .unwrap()
            .into_value();
        fixture.cleanup().await;
    }
}

#[rstest]
#[case::before_dispatch(false)]
#[case::after_dispatch(true)]
#[actix_web::test]
async fn remote_stop_preserves_dispatch_knowledge_and_forbids_replay(#[case] dispatched: bool) {
    use hubuum_storage_core::{
        StorageRemoteCallArtifactTarget, StorageRemoteTargetHttpMethod,
        StorageRemoteTargetSubjectType, StorageTaskExecutionPhase, StorageTaskRemoteDispatch,
    };
    let _permit = postgres_permit().await;
    for environment in available_backend_environments() {
        let fixture = Fixture::new(environment, StorageTaskKind::RemoteCall).await;
        let lease = fixture.claim().await;
        let dispatch = || {
            StorageTaskRemoteDispatch::new(
                lease.clone(),
                StorageRemoteCallArtifactTarget::new(
                    None,
                    StorageRemoteTargetSubjectType::Object,
                    ResourceId::new(1).unwrap(),
                    Some(StorageRemoteTargetHttpMethod::Post),
                    "https://example.invalid/dispatch",
                ),
            )
        };
        if dispatched {
            fixture
                .backend
                .begin_remote_dispatch(dispatch())
                .await
                .unwrap();
        }
        fixture
            .backend
            .request_task_cancellation(fixture.request())
            .await
            .unwrap();
        assert!(
            fixture
                .backend
                .begin_remote_dispatch(dispatch())
                .await
                .is_err()
        );
        let stopped = fixture.backend.acknowledge_task_stop(lease).await.unwrap();
        assert_eq!(
            matches!(
                stopped.control().phase(),
                StorageTaskExecutionPhase::RemoteDispatched { .. }
            ),
            dispatched
        );
        assert_eq!(stopped.status(), StorageTaskStatus::Cancelled);
        fixture.cleanup().await;
    }
}

#[actix_web::test]
async fn deleting_cancellation_actor_preserves_the_stop_request() {
    let _permit = postgres_permit().await;
    for environment in available_backend_environments() {
        let fixture = Fixture::new(environment, StorageTaskKind::Import).await;
        let actor = create_backend_user(&fixture.backend, &prefix("deleted_cancel_actor")).await;
        let lease = fixture.claim().await;
        fixture
            .backend
            .request_task_cancellation(StorageTaskCancellationRequest::new(
                &fixture.task,
                EventContext::user(actor.principal_id, None, None),
            ))
            .await
            .unwrap();
        delete_backend_user(&fixture.backend, actor).await;
        let observation = fixture
            .backend
            .poll_task_execution(lease.clone())
            .await
            .unwrap();
        assert_eq!(observation.stop_reason(), Some(TaskStopReason::Cancelled));
        assert!(
            observation
                .control()
                .cancellation()
                .unwrap()
                .requested_by()
                .is_none()
        );
        let stopped = fixture.backend.acknowledge_task_stop(lease).await.unwrap();
        assert_eq!(stopped.status(), StorageTaskStatus::Cancelled);
        fixture.cleanup().await;
    }
}

#[rstest]
#[case::last_slot(99, StorageTaskStatus::Queued, true)]
#[case::full_queue(100, StorageTaskStatus::Queued, false)]
#[case::claimed_task(100, StorageTaskStatus::Validating, false)]
#[case::cancelled_task(100, StorageTaskStatus::Cancelled, true)]
#[actix_web::test]
async fn memory_rebuild_preserves_active_task_capacity(
    #[case] task_count: usize,
    #[case] first_task_status: StorageTaskStatus,
    #[case] accepted: bool,
) {
    let backend = StorageHandle::from_registered_backend(MemoryStorage::new());
    backend
        .initialize_task_policy(TaskAdmissionPolicy::default().with_internal(
            TaskScopeCapacity::new(
                TaskCapacityLimit::new(100).unwrap(),
                TaskCapacityLimit::new(64).unwrap(),
                TaskByteLimit::new(1024 * 1024 * 1024).unwrap(),
            ),
        ))
        .await
        .unwrap();
    let user = create_backend_user(&backend, &prefix("rebuild_capacity_owner")).await;
    let resources =
        create_backend_object_fixture(&backend, &prefix("rebuild_capacity"), Vec::new()).await;
    let request = || {
        StorageComputedFieldRebuildRequest::new(
            resources.class.id(),
            resources.collection.id(),
            Some(user.principal_id),
        )
    };
    let first_task_id = backend
        .request_computed_field_rebuild(request())
        .await
        .unwrap()
        .active_task_id()
        .unwrap();
    for _ in 1..task_count {
        backend
            .request_computed_field_rebuild(request())
            .await
            .unwrap();
    }
    match first_task_status {
        StorageTaskStatus::Validating => {
            let claim = backend
                .claim_next_task(StorageTaskClaimRequest::new(
                    TaskWorkerId::generate(),
                    StorageTaskLeaseDuration::from_milliseconds(60_000).unwrap(),
                ))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(claim.task().id(), first_task_id);
        }
        StorageTaskStatus::Cancelled => {
            let (task, _) = backend
                .get_task_access(first_task_id)
                .await
                .unwrap()
                .into_parts();
            backend
                .request_task_cancellation(StorageTaskCancellationRequest::new(
                    &task,
                    EventContext::system(),
                ))
                .await
                .unwrap();
        }
        StorageTaskStatus::Queued => {}
        _ => unreachable!(),
    }
    let previous = backend
        .get_computed_field_state(resources.class.id())
        .await
        .unwrap();
    let result = backend.request_computed_field_rebuild(request()).await;
    if accepted {
        assert!(result.is_ok());
    } else {
        assert_eq!(result.unwrap_err().kind(), StorageErrorKind::RateLimited);
        assert_eq!(
            backend
                .get_computed_field_state(resources.class.id())
                .await
                .unwrap(),
            previous,
        );
    }
    let (_, total) = backend
        .list_tasks(StorageTaskListQuery::new(
            Some(user.principal_id),
            None,
            None,
            QueryOptions::new(Vec::new(), Vec::new(), Some(1), None, true).unwrap(),
        ))
        .await
        .unwrap()
        .into_parts();
    assert_eq!(total, Some((task_count + usize::from(accepted)) as i64));
    delete_backend_object_fixture(&backend, resources).await;
    delete_backend_user(&backend, user).await;
}

#[actix_web::test]
async fn cancelled_reindex_stays_incomplete_and_a_later_rebuild_can_finish() {
    let _permit = postgres_permit().await;
    for environment in available_backend_environments() {
        let backend = environment.storage();
        let user = create_backend_user(&backend, &prefix("cancel_reindex_owner")).await;
        let resources = create_backend_object_fixture(
            &backend,
            &prefix("cancel_reindex"),
            vec![serde_json::json!({"value":"one"})],
        )
        .await;
        let definition = StorageComputedFieldDefinitionInput::new(
            Definition::new(
                FieldKey::new("cancel_value").unwrap(),
                "Cancellation value",
                "rebuild fixture",
                Operation::FirstNonNull {
                    paths: vec![JsonPointer::new("/value").unwrap()],
                },
                ResultType::String,
                true,
            )
            .unwrap(),
        );
        backend
            .create_shared_computed_field(StorageSharedComputedFieldCreate::new(
                resources.class.id(),
                resources.collection.id(),
                user.principal_id,
                definition,
                EventContext::system(),
            ))
            .await
            .unwrap()
            .into_value();
        let request = || {
            StorageComputedFieldRebuildRequest::new(
                resources.class.id(),
                resources.collection.id(),
                Some(user.principal_id),
            )
        };
        let state = backend
            .request_computed_field_rebuild(request())
            .await
            .unwrap();
        let task_id = state.active_task_id().unwrap();
        let (task, _) = backend.get_task_access(task_id).await.unwrap().into_parts();
        let fixture = Fixture {
            environment,
            backend: backend.clone(),
            user,
            task,
        };
        let lease = fixture.claim().await;
        backend
            .request_task_cancellation(fixture.request())
            .await
            .unwrap();
        backend.acknowledge_task_stop(lease).await.unwrap();
        let state = backend
            .get_computed_field_state(resources.class.id())
            .await
            .unwrap();
        assert_eq!(state.rebuild_status().as_str(), "failed");
        let next = backend
            .request_computed_field_rebuild(StorageComputedFieldRebuildRequest::new(
                resources.class.id(),
                resources.collection.id(),
                Some(fixture.user.principal_id),
            ))
            .await
            .unwrap()
            .active_task_id()
            .unwrap();
        assert_ne!(next, task_id);
        let duration = StorageTaskLeaseDuration::from_milliseconds(60_000).unwrap();
        let next_lease = match &fixture.environment {
            BackendTestEnvironment::Postgres { pool } => {
                hubuum_storage_postgres::test_support::claim_task_by_id_with_lease(
                    pool, next, duration,
                )
                .await
                .unwrap()
                .lease()
                .clone()
            }
            BackendTestEnvironment::Memory { .. } => backend
                .claim_next_task(StorageTaskClaimRequest::new(
                    TaskWorkerId::generate(),
                    duration,
                ))
                .await
                .unwrap()
                .unwrap()
                .lease()
                .clone(),
        };
        backend
            .execute_computed_field_rebuild(next_lease)
            .await
            .unwrap();
        assert_eq!(
            backend
                .get_computed_field_state(resources.class.id())
                .await
                .unwrap()
                .rebuild_status()
                .as_str(),
            "ready"
        );
        if let BackendTestEnvironment::Postgres { pool } = &fixture.environment {
            hubuum_storage_postgres::test_support::delete_task(pool, next)
                .await
                .unwrap();
        }
        delete_backend_object_fixture(&backend, resources).await;
        fixture.cleanup().await;
    }
}

#[rstest]
#[case(StorageTaskKind::Import)]
#[case(StorageTaskKind::Export)]
#[case(StorageTaskKind::Backup)]
#[case(StorageTaskKind::Reindex)]
#[case(StorageTaskKind::RemoteCall)]
#[case(StorageTaskKind::SchemaValidation)]
#[case(StorageTaskKind::SchemaProfiling)]
#[actix_web::test]
async fn task_search_filters_before_counting(#[case] kind: StorageTaskKind) {
    use hubuum_storage_core::{StorageTaskSearch, TaskTimeRange};
    let _permit = postgres_permit().await;
    for environment in available_backend_environments() {
        let fixture = Fixture::new(environment, kind).await;
        let query = |search| {
            StorageTaskListQuery::new(
                Some(fixture.user.principal_id),
                None,
                None,
                QueryOptions::new(Vec::new(), Vec::new(), Some(1), None, true).unwrap(),
            )
            .searching(search)
        };
        let search = StorageTaskSearch::default()
            .lifecycle(
                Some(vec![kind]),
                Some(vec![StorageTaskStatus::Queued, StorageTaskStatus::Running]),
                Some(false),
            )
            .unwrap()
            .time_ranges(
                TaskTimeRange::try_new(Some(fixture.task.created_at()), None).unwrap(),
                TaskTimeRange::default(),
                TaskTimeRange::default(),
            );
        let (rows, count) = fixture
            .backend
            .list_tasks(query(search))
            .await
            .unwrap()
            .into_parts();
        assert_eq!(
            (rows.iter().map(StorageTask::id).collect::<Vec<_>>(), count),
            (vec![fixture.task.id()], Some(1))
        );
        fixture.cleanup().await;
    }
}

#[rstest]
#[case::created_upper_bound("created")]
#[case::created_fractional_lower_bound("created_fractional")]
#[case::null_start("started")]
#[case::null_finish("finished")]
#[case::cancellation("cancel")]
#[case::terminal("terminal")]
#[case::trace("trace")]
#[case::terminal_reason("reason")]
#[actix_web::test]
async fn task_search_excludes_nonmatching_rows_and_counts(#[case] filter: &str) {
    use hubuum_storage_core::{StorageTaskSearch, TaskTimeRange};
    let _permit = postgres_permit().await;
    for environment in available_backend_environments() {
        let fixture = Fixture::new(environment, StorageTaskKind::Export).await;
        let bound = || TaskTimeRange::try_new(None, Some(fixture.task.created_at())).unwrap();
        let search = match filter {
            "created_fractional" => StorageTaskSearch::default().time_ranges(
                TaskTimeRange::try_new(
                    Some(fixture.task.created_at() + chrono::Duration::nanoseconds(1)),
                    None,
                )
                .unwrap(),
                TaskTimeRange::default(),
                TaskTimeRange::default(),
            ),
            "created" => StorageTaskSearch::default().time_ranges(
                bound(),
                TaskTimeRange::default(),
                TaskTimeRange::default(),
            ),
            "started" => StorageTaskSearch::default().time_ranges(
                TaskTimeRange::default(),
                bound(),
                TaskTimeRange::default(),
            ),
            "finished" => StorageTaskSearch::default().time_ranges(
                TaskTimeRange::default(),
                TaskTimeRange::default(),
                bound(),
            ),
            "cancel" => StorageTaskSearch::default().operations(Some(true), None),
            "terminal" => StorageTaskSearch::default()
                .lifecycle(None, None, Some(true))
                .unwrap(),
            "trace" => StorageTaskSearch::default()
                .with_trace_id(Some("abcdef1234567890abcdef1234567890".into()))
                .unwrap(),
            "reason" => {
                StorageTaskSearch::default().operations(None, Some(TaskStopReason::Cancelled))
            }
            _ => unreachable!(),
        };
        let (rows, count) = fixture
            .backend
            .list_tasks(
                StorageTaskListQuery::new(
                    Some(fixture.user.principal_id),
                    None,
                    None,
                    QueryOptions::new(Vec::new(), Vec::new(), Some(1), None, true).unwrap(),
                )
                .searching(search),
            )
            .await
            .unwrap()
            .into_parts();
        assert_eq!((rows.len(), count), (0, Some(0)));
        fixture.cleanup().await;
    }
}

#[rstest]
#[case(StorageTaskKind::Import, serde_json::json!({"kind":"import","dry_run":false,"atomicity":"best_effort","collision_policy":"overwrite","permission_policy":"continue"}), "import")]
#[case(StorageTaskKind::Export, serde_json::json!({"kind":"export","scope_kind":"objects_in_class","target":{"type":"class","class_id":42},"template_id":7,"warning_count":0,"truncated":false,"output":{"state":"not_produced"}}), "export")]
#[case(StorageTaskKind::Backup, serde_json::json!({"kind":"backup","include_history":false,"output":{"state":"not_produced"}}), "backup")]
#[case(StorageTaskKind::Reindex, serde_json::json!({"kind":"reindex","class_id":42,"computation_revision":3}), "reindex")]
#[case(StorageTaskKind::SchemaValidation, serde_json::json!({"kind":"schema_validation","class_id":42,"schema_revision":3,"work_kind":"impact"}), "schema")]
#[case(StorageTaskKind::RemoteCall, serde_json::json!({"kind":"remote_call","remote_target_id":7,"target":{"type":"object","class_id":42,"object_id":8}}), "remote_object")]
#[case(StorageTaskKind::RemoteCall, serde_json::json!({"kind":"remote_call","target":{"type":"collection","collection_id":42}}), "collection")]
#[case(StorageTaskKind::RemoteCall, serde_json::json!({"kind":"remote_call","target":{"type":"class_relation","relation_id":42}}), "class_relation")]
#[case(StorageTaskKind::RemoteCall, serde_json::json!({"kind":"remote_call","target":{"type":"object_relation","relation_id":42}}), "object_relation")]
#[actix_web::test]
async fn discovery_survives_terminal_redaction_and_filters_before_counting(
    #[case] kind: StorageTaskKind,
    #[case] data: serde_json::Value,
    #[case] filter: &str,
) {
    use hubuum_domain::{ExportTemplateId, RemoteTargetId, SchemaRevision};
    use hubuum_storage_core::{
        StorageTaskMetadata, StorageTaskSearch, TaskDiscoveryPredicate as P, TaskDiscoverySearch,
    };
    use hubuum_storage_core::{
        TaskExportScopeKind, TaskImportAtomicity, TaskImportCollisionPolicy,
        TaskImportPermissionPolicy, TaskOutputState, TaskRemoteSideEffectState,
    };
    let _permit = postgres_permit().await;
    for environment in available_backend_environments() {
        let backend = environment.storage();
        let resources = create_backend_relation_fixture(&backend, &prefix("task_discovery")).await;
        let mut data = data.clone();
        if data.get("class_id").is_some() {
            data["class_id"] = serde_json::json!(resources.classes[0].id().id());
        }
        if let Some(target) = data.get_mut("target") {
            match target["type"].as_str().unwrap() {
                "class" => target["class_id"] = serde_json::json!(resources.classes[0].id().id()),
                "object" => {
                    target["class_id"] = serde_json::json!(resources.classes[0].id().id());
                    target["object_id"] = serde_json::json!(resources.objects[0].id().id());
                }
                "collection" => {
                    target["collection_id"] = serde_json::json!(resources.collection.id().id())
                }
                "class_relation" => {
                    target["relation_id"] = serde_json::json!(resources.class_relation_id.id())
                }
                "object_relation" => {
                    target["relation_id"] = serde_json::json!(resources.object_relation_id.id())
                }
                _ => unreachable!(),
            }
        }
        let metadata =
            StorageTaskMetadata::from_persisted(kind, serde_json::json!({"version":1,"data":data}))
                .unwrap();
        let fixture = Fixture::with_metadata(environment, kind, 1, Some(metadata.clone())).await;
        fixture
            .backend
            .request_task_cancellation(fixture.request())
            .await
            .unwrap();
        let class = P::Class(resources.classes[0].id());
        let predicates = match filter {
            "import" => vec![
                P::ImportDryRun(false),
                P::ImportAtomicity(TaskImportAtomicity::BestEffort),
                P::ImportCollisionPolicy(TaskImportCollisionPolicy::Overwrite),
                P::ImportPermissionPolicy(TaskImportPermissionPolicy::Continue),
                P::ImportHasFailedItems(false),
            ],
            "export" => vec![
                class,
                P::ExportScope(TaskExportScopeKind::ObjectsInClass),
                P::ExportTemplate(ExportTemplateId::new(7).unwrap()),
                P::ExportHasWarnings(false),
                P::ExportTruncated(false),
                P::OutputState(TaskOutputState::NotProduced),
            ],
            "backup" => vec![
                P::BackupIncludeHistory(false),
                P::OutputState(TaskOutputState::NotProduced),
            ],
            "reindex" => vec![class, P::ComputationRevision(3)],
            "schema" => vec![
                class,
                P::SchemaRevision(SchemaRevision::try_from(3).unwrap()),
            ],
            "remote_object" => vec![
                class,
                P::Object(resources.objects[0].id()),
                P::RemoteTarget(RemoteTargetId::new(7).unwrap()),
                P::RemoteSideEffect(TaskRemoteSideEffectState::NotSent),
            ],
            "collection" => vec![P::Collection(resources.collection.id())],
            "class_relation" => vec![P::ClassRelation(resources.class_relation_id)],
            "object_relation" => vec![P::ObjectRelation(resources.object_relation_id)],
            _ => unreachable!(),
        };
        let search = StorageTaskSearch::default()
            .discovering(TaskDiscoverySearch::try_new(predicates, chrono::Utc::now()).unwrap())
            .unwrap();
        let (rows, count) = fixture
            .backend
            .list_tasks(
                StorageTaskListQuery::new(
                    Some(fixture.user.principal_id),
                    None,
                    None,
                    QueryOptions::new(Vec::new(), Vec::new(), Some(1), None, true).unwrap(),
                )
                .searching(search),
            )
            .await
            .unwrap()
            .into_parts();
        assert_eq!(count, Some(1));
        assert_eq!(rows[0].id(), fixture.task.id());
        assert!(rows[0].request_payload().is_none());
        let mut expected = metadata;
        expected.record_terminal(0);
        assert_eq!(rows[0].metadata(), Some(&expected));
        fixture.cleanup().await;
        delete_backend_relation_fixture(&backend, resources).await;
    }
}

#[rstest]
#[case(
    StorageTaskKind::Import,
    hubuum_storage_core::TaskDiscoveryPredicate::ImportDryRun(false)
)]
#[case(
    StorageTaskKind::Export,
    hubuum_storage_core::TaskDiscoveryPredicate::ExportHasWarnings(false)
)]
#[case(
    StorageTaskKind::Export,
    hubuum_storage_core::TaskDiscoveryPredicate::ExportTruncated(false)
)]
#[case(
    StorageTaskKind::Backup,
    hubuum_storage_core::TaskDiscoveryPredicate::BackupIncludeHistory(false)
)]
#[actix_web::test]
async fn unknown_discovery_does_not_match_false(
    #[case] kind: StorageTaskKind,
    #[case] predicate: hubuum_storage_core::TaskDiscoveryPredicate,
) {
    use hubuum_storage_core::{StorageTaskSearch, TaskDiscoverySearch};
    let _permit = postgres_permit().await;
    for environment in available_backend_environments() {
        let fixture = Fixture::new(environment, kind).await;
        let search = StorageTaskSearch::default()
            .discovering(
                TaskDiscoverySearch::try_new(vec![predicate.clone()], chrono::Utc::now()).unwrap(),
            )
            .unwrap();
        let (rows, count) = fixture
            .backend
            .list_tasks(
                StorageTaskListQuery::new(
                    Some(fixture.user.principal_id),
                    None,
                    None,
                    QueryOptions::new(Vec::new(), Vec::new(), Some(1), None, true).unwrap(),
                )
                .searching(search),
            )
            .await
            .unwrap()
            .into_parts();
        assert!(rows.is_empty());
        assert_eq!(count, Some(0));
        fixture.cleanup().await;
    }
}

#[rstest]
#[case(StorageTaskKind::Export)]
#[case(StorageTaskKind::Backup)]
#[actix_web::test]
async fn produced_output_discovery_survives_artifact_purge(#[case] kind: StorageTaskKind) {
    use hubuum_storage_core::{
        StorageTaskSearch, TaskDiscoveryPredicate, TaskDiscoverySearch, TaskOutputState,
    };
    let _permit = postgres_permit().await;
    for environment in available_backend_environments() {
        let fixture = Fixture::new(environment, kind).await;
        let lease = fixture.claim().await;
        let expires = chrono::Utc::now() - chrono::Duration::hours(1);
        let payload = if kind == StorageTaskKind::Export {
            StorageTaskCompletionPayload::Export(
                StorageExportTaskArtifact::builder(
                    "application/json",
                    crate::storage::StorageExportTaskArtifactContent::Json(serde_json::json!({})),
                    serde_json::json!({}),
                    serde_json::json!([]),
                    expires,
                )
                .warning_state(2, true)
                .try_build()
                .unwrap(),
            )
        } else {
            StorageTaskCompletionPayload::Backup(
                StorageBackupTaskArtifact::try_new(b"{}".to_vec(), expires).unwrap(),
            )
        };
        fixture
            .backend
            .complete_task(StorageTaskCompletion::new(
                StorageTaskTerminalUpdate::new(
                    lease,
                    StorageTaskTerminalStatus::Succeeded,
                    StorageTaskResultCounts::try_new(1, 1, 0).unwrap(),
                ),
                StorageTaskEventInput::new("succeeded", "artifact produced"),
                payload,
            ))
            .await
            .unwrap();
        if kind == StorageTaskKind::Export {
            fixture
                .backend
                .purge_expired_export_outputs()
                .await
                .unwrap();
        } else {
            fixture
                .backend
                .purge_expired_backup_outputs()
                .await
                .unwrap();
        }
        let mut predicates = vec![TaskDiscoveryPredicate::OutputState(
            TaskOutputState::Expired,
        )];
        if kind == StorageTaskKind::Export {
            predicates.extend([
                TaskDiscoveryPredicate::ExportHasWarnings(true),
                TaskDiscoveryPredicate::ExportTruncated(true),
            ]);
        }
        let search = StorageTaskSearch::default()
            .discovering(TaskDiscoverySearch::try_new(predicates, chrono::Utc::now()).unwrap())
            .unwrap();
        let (rows, count) = fixture
            .backend
            .list_tasks(
                StorageTaskListQuery::new(
                    Some(fixture.user.principal_id),
                    None,
                    None,
                    QueryOptions::new(Vec::new(), Vec::new(), Some(1), None, true).unwrap(),
                )
                .searching(search),
            )
            .await
            .unwrap()
            .into_parts();
        assert_eq!(count, Some(1));
        assert_eq!(rows[0].id(), fixture.task.id());
        assert!(!rows[0].discovery_state().output_present());
        fixture.cleanup().await;
    }
}

#[rstest]
#[case::same_identity(true)]
#[case::different_identity(false)]
#[actix_web::test]
async fn task_identity_search_returns_only_its_retained_generation(#[case] same_identity: bool) {
    use hubuum_domain::TaskIdentity;
    use hubuum_storage_core::StorageTaskSearch;
    let _permit = postgres_permit().await;
    for environment in available_backend_environments() {
        let fixture = Fixture::new(environment, StorageTaskKind::Export).await;
        let identity = fixture.task.identity().expect("fresh task identity");
        let filter = if same_identity {
            identity
        } else {
            TaskIdentity::generate()
        };
        let query = StorageTaskListQuery::new(
            Some(fixture.user.principal_id),
            None,
            None,
            QueryOptions::new(vec![], vec![], Some(1), None, true).unwrap(),
        )
        .searching(StorageTaskSearch::default().with_identity(Some(filter)));
        let (rows, total) = fixture
            .backend
            .list_tasks(query)
            .await
            .unwrap()
            .into_parts();
        assert_eq!(total, Some(i64::from(same_identity)));
        assert_eq!(
            rows.iter()
                .map(|row| (row.id(), row.identity()))
                .collect::<Vec<_>>(),
            if same_identity {
                vec![(fixture.task.id(), Some(identity))]
            } else {
                vec![]
            }
        );
        fixture.cleanup().await;
    }
}

#[actix_web::test]
async fn postgres_task_discovery_projection_has_a_fixed_query_budget() {
    use hubuum_storage_core::{StorageTaskMetadata, TaskMetadataDetails};
    let _permit = postgres_permit().await;
    for environment in available_backend_environments() {
        let BackendTestEnvironment::Postgres { pool } = &environment else {
            continue;
        };
        let pool = pool.clone();
        let backend = environment.storage();
        let resources =
            create_backend_object_fixture(&backend, &prefix("task_projection"), vec![]).await;
        let metadata = StorageTaskMetadata::new(TaskMetadataDetails::SchemaValidation {
            class_id: Some(resources.class.id()),
            schema_revision: Some(hubuum_domain::SchemaRevision::try_from(1).unwrap()),
            work_kind: Some(hubuum_storage_core::StorageSchemaWorkKind::Impact),
        })
        .unwrap();
        let fixture = Fixture::with_metadata(
            environment,
            StorageTaskKind::SchemaValidation,
            0,
            Some(metadata.clone()),
        )
        .await;
        let mut extra = Vec::new();
        for _ in 0..9 {
            extra.push(
                fixture
                    .backend
                    .create_task(
                        StorageTaskCreateRequest::builder(
                            StorageTaskKind::SchemaValidation,
                            fixture.user.principal_id,
                            serde_json::json!({}),
                            0,
                        )
                        .metadata(Some(metadata.clone()))
                        .try_build()
                        .unwrap(),
                    )
                    .await
                    .map(expect_legacy_task)
                    .unwrap()
                    .id(),
            );
        }
        let (result, queries) = hubuum_storage_postgres::capture_queries(
            fixture.backend.list_tasks(StorageTaskListQuery::new(
                Some(fixture.user.principal_id),
                None,
                None,
                QueryOptions::new(Vec::new(), Vec::new(), Some(20), None, true).unwrap(),
            )),
        )
        .await;
        assert_eq!(result.unwrap().into_parts().0.len(), 10);
        assert_eq!(queries.domain_queries(), 3, "{:?}", queries.query_counts());
        assert_eq!(queries.queries_matching("schema_repair_reports"), 0);
        assert_eq!(queries.queries_matching("schema_impact_findings"), 0);
        hubuum_storage_postgres::test_support::delete_tasks(&pool, &extra)
            .await
            .unwrap();
        fixture.cleanup().await;
        delete_backend_object_fixture(&backend, resources).await;
    }
}

#[rstest]
#[case(StorageTaskKind::Export)]
#[case(StorageTaskKind::Backup)]
#[actix_web::test]
async fn restoring_unchanged_artifact_facts_preserves_task_timestamps(
    #[case] kind: StorageTaskKind,
) {
    use diesel::sql_types::{Integer, Jsonb};
    use diesel_async::RunQueryDsl;
    use hubuum_storage_postgres::with_connection;
    let _permit = postgres_permit().await;
    for environment in available_backend_environments() {
        let BackendTestEnvironment::Postgres { pool } = &environment else {
            continue;
        };
        let pool = pool.clone();
        let fixture = Fixture::new(environment, kind).await;
        let expires = chrono::DateTime::from_timestamp(1_800_000_000, 0).unwrap();
        let payload = if kind == StorageTaskKind::Export {
            StorageTaskCompletionPayload::Export(
                StorageExportTaskArtifact::builder(
                    "application/json",
                    crate::storage::StorageExportTaskArtifactContent::Json(serde_json::json!({})),
                    serde_json::json!({}),
                    serde_json::json!([]),
                    expires,
                )
                .try_build()
                .unwrap(),
            )
        } else {
            StorageTaskCompletionPayload::Backup(
                StorageBackupTaskArtifact::try_new(b"{}".to_vec(), expires).unwrap(),
            )
        };
        fixture
            .backend
            .complete_task(StorageTaskCompletion::new(
                StorageTaskTerminalUpdate::new(
                    fixture.claim().await,
                    StorageTaskTerminalStatus::Succeeded,
                    StorageTaskResultCounts::try_new(1, 1, 0).unwrap(),
                ),
                StorageTaskEventInput::new("succeeded", "artifact produced"),
                payload,
            ))
            .await
            .unwrap();
        let (task, _) = fixture
            .backend
            .get_task_access(fixture.task.id())
            .await
            .unwrap()
            .into_parts();
        // Backups canonicalize timestamps through the typed representation.
        // This intentionally removes redundant fractional zeros from JSON.
        let metadata = task.metadata().unwrap().to_value();
        let id = task.id().id();
        with_connection(&pool, async |connection| {
            diesel::sql_query("UPDATE tasks SET discovery_metadata = $1 WHERE id = $2")
                .bind::<Jsonb, _>(metadata)
                .bind::<Integer, _>(id)
                .execute(connection)
                .await
        })
        .await
        .unwrap();
        let (before, _) = fixture
            .backend
            .get_task_access(fixture.task.id())
            .await
            .unwrap()
            .into_parts();
        let sql = if kind == StorageTaskKind::Export {
            "UPDATE export_task_outputs SET task_id = task_id WHERE task_id = $1"
        } else {
            "UPDATE backup_task_outputs SET task_id = task_id WHERE task_id = $1"
        };
        with_connection(&pool, async |connection| {
            diesel::sql_query(sql)
                .bind::<Integer, _>(id)
                .execute(connection)
                .await
        })
        .await
        .unwrap();
        let (after, _) = fixture
            .backend
            .get_task_access(fixture.task.id())
            .await
            .unwrap()
            .into_parts();
        assert_eq!(before.updated_at(), after.updated_at());
        assert_eq!(before.metadata(), after.metadata());
        fixture.cleanup().await;
    }
}

#[rstest]
#[case::completed(false)]
#[case::cancelled(true)]
#[actix_web::test]
async fn profiling_output_is_published_only_with_successful_fenced_completion(
    #[case] cancel: bool,
) {
    let _permit = postgres_permit().await;
    for environment in available_backend_environments() {
        let fixture = Fixture::new(environment, StorageTaskKind::SchemaProfiling).await;
        let lease = fixture.claim().await;
        if cancel {
            fixture
                .backend
                .request_task_cancellation(fixture.request())
                .await
                .unwrap();
        }
        let artifact = hubuum_storage_core::StorageSchemaProfileArtifact::new(
            serde_json::json!({"report":{"sampled":true},"object_ids":[]}),
            chrono::Utc::now() + chrono::Duration::hours(1),
        )
        .unwrap();
        let completed = fixture
            .backend
            .complete_task(StorageTaskCompletion::new(
                StorageTaskTerminalUpdate::new(
                    lease,
                    StorageTaskTerminalStatus::Succeeded,
                    StorageTaskResultCounts::try_new(1, 1, 0).unwrap(),
                ),
                StorageTaskEventInput::new("succeeded", "report ready"),
                StorageTaskCompletionPayload::SchemaProfiling(artifact),
            ))
            .await
            .unwrap();
        let output = fixture
            .backend
            .get_schema_profile_output(fixture.task.id())
            .await
            .unwrap();
        if cancel {
            assert_eq!(completed.status(), StorageTaskStatus::Cancelled);
            assert!(matches!(output, StorageTaskOutputLookup::Missing));
        } else {
            assert_eq!(completed.status(), StorageTaskStatus::Succeeded);
            assert!(matches!(output, StorageTaskOutputLookup::Available(_)));
        }
        fixture.cleanup().await;
    }
}

#[actix_web::test]
async fn profiling_output_expires_and_retains_discovery_evidence_after_cleanup() {
    let _permit = postgres_permit().await;
    for environment in available_backend_environments() {
        let fixture = Fixture::new(environment, StorageTaskKind::SchemaProfiling).await;
        let lease = fixture.claim().await;
        let artifact = hubuum_storage_core::StorageSchemaProfileArtifact::new(
            serde_json::json!({"report":{}}),
            chrono::Utc::now() - chrono::Duration::hours(1),
        )
        .unwrap();
        fixture
            .backend
            .complete_task(StorageTaskCompletion::new(
                StorageTaskTerminalUpdate::new(
                    lease,
                    StorageTaskTerminalStatus::Succeeded,
                    StorageTaskResultCounts::try_new(1, 1, 0).unwrap(),
                ),
                StorageTaskEventInput::new("succeeded", "report ready"),
                StorageTaskCompletionPayload::SchemaProfiling(artifact),
            ))
            .await
            .unwrap();
        fixture
            .backend
            .purge_expired_schema_profile_outputs()
            .await
            .unwrap();
        assert!(matches!(
            fixture
                .backend
                .get_schema_profile_output(fixture.task.id())
                .await
                .unwrap(),
            StorageTaskOutputLookup::Missing
        ));
        let (task, _) = fixture
            .backend
            .get_task_access(fixture.task.id())
            .await
            .unwrap()
            .into_parts();
        assert!(matches!(
            task.metadata().unwrap().details().output(),
            Some(hubuum_storage_core::TaskOutputMetadata::Produced { .. })
        ));
        fixture.cleanup().await;
    }
}

#[rstest]
#[case::unknown(TaskOutputState::Unknown, false)]
#[case::not_produced(TaskOutputState::NotProduced, false)]
#[case::available(TaskOutputState::Available, false)]
#[case::expired(TaskOutputState::Expired, false)]
#[case::purged(TaskOutputState::Expired, true)]
#[actix_web::test]
async fn profiling_output_state_discovery_matches_retained_evidence(
    #[case] state: TaskOutputState,
    #[case] purge: bool,
    #[values(
        TaskOutputState::Unknown,
        TaskOutputState::NotProduced,
        TaskOutputState::Available,
        TaskOutputState::Expired
    )]
    filter: TaskOutputState,
) {
    use hubuum_storage_core::{
        StorageSchemaProfileArtifact, StorageTaskMetadata, StorageTaskSearch,
        TaskDiscoveryPredicate, TaskDiscoverySearch, TaskMetadataDetails, TaskOutputMetadata,
    };
    let _permit = postgres_permit().await;
    for environment in available_backend_environments() {
        let backend = environment.storage();
        let resources =
            create_backend_object_fixture(&backend, &prefix("profiling_discovery"), vec![]).await;
        let metadata = (state != TaskOutputState::Unknown).then(|| {
            StorageTaskMetadata::new(TaskMetadataDetails::SchemaProfiling {
                class_id: Some(resources.class.id()),
                output: TaskOutputMetadata::NotProduced,
            })
            .unwrap()
        });
        let fixture =
            Fixture::with_metadata(environment, StorageTaskKind::SchemaProfiling, 1, metadata)
                .await;
        let now = chrono::Utc::now();
        if matches!(state, TaskOutputState::Available | TaskOutputState::Expired) {
            let expires = if state == TaskOutputState::Available {
                now + chrono::Duration::hours(1)
            } else {
                now - chrono::Duration::hours(1)
            };
            fixture
                .backend
                .complete_task(StorageTaskCompletion::new(
                    StorageTaskTerminalUpdate::new(
                        fixture.claim().await,
                        StorageTaskTerminalStatus::Succeeded,
                        StorageTaskResultCounts::try_new(1, 1, 0).unwrap(),
                    ),
                    StorageTaskEventInput::new("succeeded", "report ready"),
                    StorageTaskCompletionPayload::SchemaProfiling(
                        StorageSchemaProfileArtifact::new(
                            serde_json::json!({"report":{}}),
                            expires,
                        )
                        .unwrap(),
                    ),
                ))
                .await
                .unwrap();
        }
        if purge {
            fixture
                .backend
                .purge_expired_schema_profile_outputs()
                .await
                .unwrap();
        }
        let search = StorageTaskSearch::default()
            .lifecycle(Some(vec![StorageTaskKind::SchemaProfiling]), None, None)
            .unwrap()
            .discovering(
                TaskDiscoverySearch::try_new(
                    vec![TaskDiscoveryPredicate::OutputState(filter)],
                    now,
                )
                .unwrap(),
            )
            .unwrap();
        let (rows, count) = fixture
            .backend
            .list_tasks(
                StorageTaskListQuery::new(
                    Some(fixture.user.principal_id),
                    None,
                    None,
                    QueryOptions::new(Vec::new(), Vec::new(), Some(1), None, true).unwrap(),
                )
                .searching(search),
            )
            .await
            .unwrap()
            .into_parts();
        let expected_ids = if state == filter {
            vec![fixture.task.id()]
        } else {
            vec![]
        };
        assert_eq!(count, Some(expected_ids.len() as i64));
        assert_eq!(
            rows.iter().map(StorageTask::id).collect::<Vec<_>>(),
            expected_ids
        );
        fixture.cleanup().await;
        delete_backend_object_fixture(&backend, resources).await;
    }
}
