use super::*;

#[actix_web::test]
async fn every_available_storage_backend_supplies_the_complete_task_queue() {
    let _permit = postgres_permit().await;
    let options = || {
        QueryOptions::new(Vec::new(), Vec::new(), Some(10), None, true)
            .expect("contract query must be valid")
    };

    for environment in available_backend_environments() {
        let backend = environment.storage();
        let user = create_backend_user(&backend, &prefix("task_queue_user")).await;
        let task = backend
            .create_task(
                StorageTaskCreateRequest::builder(
                    StorageTaskKind::Import,
                    user.principal_id,
                    serde_json::json!({"items": []}),
                    0,
                )
                .idempotency_key(Some(
                    IdempotencyKey::new(prefix("task_queue_key"))
                        .expect("compatibility idempotency key should be valid"),
                ))
                .request_hash(Some(prefix("task_queue_hash")))
                .scope_snapshot(StorageTaskScopeSnapshot::unscoped())
                .try_build()
                .expect("task queue request should be valid"),
            )
            .await
            .map(expect_legacy_task)
            .expect("certified backend should create a task");
        let task_id = task.id();
        assert_eq!(task.kind(), StorageTaskKind::Import);
        assert_eq!(task.status(), StorageTaskStatus::Queued);

        let access = backend
            .get_task_access(task_id)
            .await
            .expect("certified backend should return task access facts");
        assert_eq!(access.into_parts().0.id(), task_id);

        let (tasks, total) = backend
            .list_tasks(StorageTaskListQuery::new(
                Some(user.principal_id),
                Some(StorageTaskKind::Import),
                Some(StorageTaskStatus::Queued),
                options(),
            ))
            .await
            .expect("certified backend should list tasks")
            .into_parts();
        assert_eq!(total, Some(1));
        assert_eq!(tasks.len(), 1);

        let (events, event_total) = backend
            .list_task_events(StorageTaskChildListQuery::new(task_id, options()))
            .await
            .expect("certified backend should list task events")
            .into_parts();
        assert_eq!(event_total, Some(1));
        assert_eq!(events.len(), 1);

        let (results, result_total) = backend
            .list_import_task_results(StorageTaskChildListQuery::new(task_id, options()))
            .await
            .expect("certified backend should list import results")
            .into_parts();
        assert_eq!(result_total, Some(0));
        assert!(results.is_empty());

        backend
            .record_import_results(vec![
                StorageImportResult::builder(task_id, "compatibility", "verify", "succeeded")
                    .item_ref(Some("compatibility:item".to_string()))
                    .build(),
            ])
            .await
            .expect("certified backend should persist import results");
        let (results, result_total) = backend
            .list_import_task_results(StorageTaskChildListQuery::new(task_id, options()))
            .await
            .expect("certified backend should return persisted import results")
            .into_parts();
        assert_eq!(result_total, Some(1));
        assert_eq!(results.len(), 1);

        assert!(
            backend
                .list_export_output_summaries(vec![task_id])
                .await
                .expect("certified backend should list export output summaries")
                .is_empty()
        );
        assert!(
            backend
                .list_backup_output_summaries(vec![task_id])
                .await
                .expect("certified backend should list backup output summaries")
                .is_empty()
        );
        assert!(matches!(
            backend.get_export_output_summary(task_id).await,
            Ok(StorageTaskOutputLookup::Missing)
        ));
        assert!(matches!(
            backend.get_backup_output_summary(task_id).await,
            Ok(StorageTaskOutputLookup::Missing)
        ));
        assert!(matches!(
            backend.get_export_output(task_id.into()).await,
            Ok(StorageTaskOutputLookup::Missing)
        ));
        assert!(matches!(
            backend.get_backup_output(task_id.into()).await,
            Ok(StorageTaskOutputLookup::Missing)
        ));

        if let BackendTestEnvironment::Postgres { pool } = &environment {
            hubuum_storage_postgres::test_support::delete_task(pool, task_id)
                .await
                .expect("task queue compatibility fixture should be removed");
        }
        delete_backend_user(&backend, user).await;
    }
}

#[actix_web::test]
async fn every_available_storage_backend_supplies_enabled_task_state_machines() {
    let _permit = postgres_permit().await;

    for environment in available_backend_environments() {
        let backend = environment.storage();
        let user = create_backend_user(&backend, &prefix("task_execution_user")).await;
        let mut fixture_ids = Vec::new();
        let mut checked_kinds = HashSet::new();
        for task_kind in hubuum_storage_core::TaskWorkerKinds::STANDARD.iter() {
            let submission = backend
                .create_task(
                    StorageTaskCreateRequest::builder(
                        task_kind,
                        user.principal_id,
                        serde_json::json!({"compatibility": true}),
                        1,
                    )
                    .idempotency_key(Some(
                        IdempotencyKey::new(prefix(&format!(
                            "task_execution_{}",
                            task_kind.as_str()
                        )))
                        .expect("compatibility idempotency key should be valid"),
                    ))
                    .request_hash(Some(prefix(&format!(
                        "task_execution_hash_{}",
                        task_kind.as_str()
                    ))))
                    .scope_snapshot(StorageTaskScopeSnapshot::unscoped())
                    .try_build()
                    .expect("task execution request should be valid"),
                )
                .await;
            if task_kind == StorageTaskKind::ArchiveQuery {
                // The archive worker contract exercises reviewed submission through
                // verified publication. A generic task must never bypass that path.
                assert!(
                    matches!(submission, Err(error) if error.kind() == StorageErrorKind::InvalidInput)
                );
                assert!(checked_kinds.insert(task_kind));
                continue;
            }
            let task = expect_legacy_task(submission.expect("generic task should be admitted"));
            fixture_ids.push(task.id());
        }
        let lease_duration = StorageTaskLeaseDuration::from_milliseconds(60_000)
            .expect("compatibility lease duration should be valid");
        assert!(
            backend
                .recover_expired_task_leases(0)
                .await
                .expect("certified backend should recover expired claims")
                .is_empty()
        );

        let mut completed_ids = HashSet::new();
        let worker = TaskWorkerId::generate();
        for (completed_index, task_id) in fixture_ids.iter().copied().enumerate() {
            // Queue selection is covered by isolated scheduler contracts. This shared
            // database fixture verifies the state machine after an exact claim.
            let claimed = match &environment {
                BackendTestEnvironment::Postgres { pool } => {
                    hubuum_storage_postgres::test_support::claim_task_by_id_with_lease(
                        pool,
                        task_id,
                        lease_duration,
                    )
                    .await
                    .expect("the state-machine fixture should be claimable")
                }
                BackendTestEnvironment::Memory { .. } => backend
                    .claim_next_task(StorageTaskClaimRequest::new(worker, lease_duration))
                    .await
                    .expect("memory should claim the next fixture")
                    .expect("a state-machine fixture should be queued"),
            };
            assert!(fixture_ids.contains(&claimed.task().id()));
            assert!(completed_ids.insert(claimed.task().id()));
            assert!(checked_kinds.insert(claimed.task().kind()));
            if completed_index == 0 {
                assert!(
                    backend
                        .renew_task_lease(claimed.lease().clone(), lease_duration)
                        .await
                        .expect("certified backend should renew a live claim")
                );
                backend
                    .append_task_event(StorageTaskEventAppend::new(
                        claimed.lease().clone(),
                        StorageTaskEventInput::new("running", "Compatibility event"),
                    ))
                    .await
                    .expect("certified backend should append a claim-owned event");
            }
            backend
                .update_task_state(StorageTaskActiveUpdate::new(
                    claimed.lease().clone(),
                    StorageTaskActiveStatus::Running,
                    StorageTaskResultCounts::try_new(0, 0, 0)
                        .expect("non-negative task counts should be valid"),
                ))
                .await
                .expect("certified backend should update claimed task state");
            let payload = compatibility_completion_payload(claimed.task().kind());
            backend
                .complete_task(StorageTaskCompletion::new(
                    StorageTaskTerminalUpdate::new(
                        claimed.lease().clone(),
                        StorageTaskTerminalStatus::Succeeded,
                        StorageTaskResultCounts::try_new(1, 1, 0)
                            .expect("non-negative task counts should be valid"),
                    ),
                    StorageTaskEventInput::new("succeeded", "Compatibility completed"),
                    payload,
                ))
                .await
                .expect("certified backend should complete a claimed task");
            match claimed.task().kind() {
                StorageTaskKind::SchemaProfiling => assert!(matches!(
                    backend.get_schema_profile_output(claimed.task().id()).await,
                    Ok(StorageTaskOutputLookup::Available(_))
                )),
                StorageTaskKind::Export => assert!(matches!(
                    backend.get_export_output(claimed.task().id().into()).await,
                    Ok(StorageTaskOutputLookup::Available(_))
                )),
                StorageTaskKind::Backup => assert!(matches!(
                    backend.get_backup_output(claimed.task().id().into()).await,
                    Ok(StorageTaskOutputLookup::Available(_))
                )),
                StorageTaskKind::Import
                | StorageTaskKind::Reindex
                | StorageTaskKind::RemoteCall
                | StorageTaskKind::SchemaValidation
                | StorageTaskKind::ArchiveQuery
                | StorageTaskKind::HistoryExpiry => {}
            }
        }
        assert_eq!(
            checked_kinds.len(),
            hubuum_storage_core::TaskWorkerKinds::STANDARD
                .iter()
                .count()
        );

        let mismatched_kind_task = backend
            .create_task(
                StorageTaskCreateRequest::builder(
                    StorageTaskKind::Export,
                    user.principal_id,
                    serde_json::json!({"compatibility_kind_mismatch": true}),
                    1,
                )
                .idempotency_key(Some(
                    IdempotencyKey::new(prefix("task_execution_kind_mismatch"))
                        .expect("compatibility idempotency key should be valid"),
                ))
                .request_hash(Some(prefix("task_execution_kind_mismatch_hash")))
                .scope_snapshot(StorageTaskScopeSnapshot::unscoped())
                .try_build()
                .expect("task kind mismatch request should be valid"),
            )
            .await
            .map(expect_legacy_task)
            .expect("certified backend should create a kind mismatch fixture");
        fixture_ids.push(mismatched_kind_task.id());
        // This subcase verifies completion validation, not queue scheduling. Claim the
        // exact fixture so a concurrent task from another contract cannot be consumed.
        let mismatched_kind_claim = match &environment {
            BackendTestEnvironment::Postgres { pool } => {
                hubuum_storage_postgres::test_support::claim_task_by_id_with_lease(
                    pool,
                    mismatched_kind_task.id(),
                    lease_duration,
                )
                .await
                .expect("certified backend should claim the kind mismatch fixture")
            }
            BackendTestEnvironment::Memory { .. } => backend
                .claim_next_task(StorageTaskClaimRequest::new(
                    TaskWorkerId::generate(),
                    lease_duration,
                ))
                .await
                .expect("memory backend should claim the kind mismatch fixture")
                .expect("the kind mismatch fixture should be queued"),
        };
        let mismatched_kind_error = backend
            .complete_task(StorageTaskCompletion::new(
                StorageTaskTerminalUpdate::new(
                    mismatched_kind_claim.lease().clone(),
                    StorageTaskTerminalStatus::Succeeded,
                    StorageTaskResultCounts::try_new(1, 1, 0)
                        .expect("non-negative task counts should be valid"),
                ),
                StorageTaskEventInput::new("succeeded", "Mismatched kind must fail"),
                StorageTaskCompletionPayload::Import,
            ))
            .await
            .expect_err("a completion kind that differs from storage must be rejected");
        assert_eq!(mismatched_kind_error.kind(), StorageErrorKind::InvalidInput);
        backend
            .fail_task(StorageTaskFailure::new(
                mismatched_kind_claim.lease().clone(),
                "Compatibility cleanup",
                StorageTaskEventInput::new("failed", "Compatibility cleanup"),
            ))
            .await
            .expect("the rejected completion claim should remain valid");

        let mut failure_fixture_ids = Vec::new();
        // Archive tasks require an atomic source capture, exercised by history_archive::task.
        for task_kind in StorageTaskKind::ALL
            .into_iter()
            .filter(|kind| *kind != StorageTaskKind::ArchiveQuery)
        {
            let task = backend
                .create_task(
                    StorageTaskCreateRequest::builder(
                        task_kind,
                        user.principal_id,
                        serde_json::json!({"compatibility_failure": true}),
                        1,
                    )
                    .idempotency_key(Some(
                        IdempotencyKey::new(prefix(&format!(
                            "task_execution_failure_{}",
                            task_kind.as_str()
                        )))
                        .expect("compatibility idempotency key should be valid"),
                    ))
                    .request_hash(Some(prefix(&format!(
                        "task_execution_failure_hash_{}",
                        task_kind.as_str()
                    ))))
                    .scope_snapshot(StorageTaskScopeSnapshot::unscoped())
                    .try_build()
                    .expect("task execution failure request should be valid"),
                )
                .await
                .map(expect_legacy_task)
                .expect("certified backend should create a failure fixture");
            failure_fixture_ids.push(task.id());
            fixture_ids.push(task.id());
        }
        let failed = match &environment {
            BackendTestEnvironment::Postgres { pool } => {
                hubuum_storage_postgres::test_support::claim_task_by_id_with_lease(
                    pool,
                    failure_fixture_ids[0],
                    lease_duration,
                )
                .await
                .expect("the failure fixture should be claimable")
            }
            BackendTestEnvironment::Memory { .. } => backend
                .claim_next_task(StorageTaskClaimRequest::new(worker, lease_duration))
                .await
                .expect("memory should claim a failure fixture")
                .expect("a failure fixture should be queued"),
        };
        assert!(failure_fixture_ids.contains(&failed.task().id()));
        backend
            .fail_task(StorageTaskFailure::new(
                failed.lease().clone(),
                "Compatibility failure",
                StorageTaskEventInput::new("failed", "Compatibility failure"),
            ))
            .await
            .expect("certified backend should fail a claimed task");

        backend
            .purge_expired_export_outputs()
            .await
            .expect("certified backend should purge expired export outputs");
        backend
            .purge_expired_backup_outputs()
            .await
            .expect("certified backend should purge expired backup outputs");

        if let BackendTestEnvironment::Postgres { pool } = &environment {
            hubuum_storage_postgres::test_support::delete_tasks(pool, &fixture_ids)
                .await
                .expect("task execution compatibility fixtures should be removed");
        }
        delete_backend_user(&backend, user).await;
    }
}

#[actix_web::test]
async fn every_backend_refuses_expiry_task_recovery_without_original_online_admission() {
    use hubuum_storage_core::HistoryLifecycleStorage;
    let _permit = postgres_permit().await;
    for environment in available_backend_environments() {
        let backend = environment.storage();
        let before = backend.capture_history_lifecycle().await.unwrap();
        let result = backend
            .recover_history_expiry_task(uuid::Uuid::new_v4())
            .await;
        assert_eq!(
            result.unwrap_err().kind(),
            hubuum_storage_core::StorageErrorKind::Unavailable
        );
        assert_eq!(
            backend.capture_history_lifecycle().await.unwrap().control(),
            before.control()
        );
    }
}

#[actix_web::test]
async fn every_backend_refuses_expiry_task_execution_without_original_online_admission() {
    use hubuum_storage_core::HistoryLifecycleStorage;
    let _permit = postgres_permit().await;
    for environment in available_backend_environments() {
        let backend = environment.storage();
        let before = backend.capture_history_lifecycle().await.unwrap();
        let lease = hubuum_storage_core::StorageTaskLease::new(
            hubuum_domain::TaskId::new(1).unwrap(),
            hubuum_storage_core::StorageTaskClaimToken::new(uuid::Uuid::new_v4().to_string()),
        );
        let result = backend
            .process_history_expiry_task(hubuum_storage_core::HistoryExpiryTaskRequest::new(
                lease,
                Some(hubuum_storage_core::HistoryExpiryTaskAuthorization::scheduled()),
            ))
            .await;
        assert_eq!(
            result.unwrap_err().kind(),
            hubuum_storage_core::StorageErrorKind::Unavailable
        );
        assert_eq!(
            backend.capture_history_lifecycle().await.unwrap().control(),
            before.control()
        );
    }
}

#[actix_web::test]
async fn every_backend_refuses_expiry_task_submission_without_original_online_admission() {
    use hubuum_storage_core::{
        ApplicationFence, HistoryExpiryTaskSubmission, HistoryLifecycleScan,
        HistoryLifecycleStorage, HistoryPolicyKey, HistoryPolicyScope, StorageIdentityHistoryKind,
    };
    let _permit = postgres_permit().await;
    for environment in available_backend_environments() {
        let backend = environment.storage();
        let before = backend.capture_history_lifecycle().await.unwrap();
        let scan = HistoryLifecycleScan::new(
            HistoryPolicyKey::new(
                StorageIdentityHistoryKind::Object,
                HistoryPolicyScope::Deployment,
            )
            .unwrap(),
            1000,
        )
        .unwrap();
        let request = HistoryExpiryTaskSubmission::manual(
            scan,
            ApplicationFence::new(
                before.fence().incarnation(),
                before.fence().deletion_revision().value() as i64,
            )
            .unwrap(),
            hubuum_domain::PrincipalId::new(1).unwrap(),
            hubuum_domain::PrincipalIdentity::generate(),
        );
        assert_eq!(
            backend
                .submit_history_expiry_task(request)
                .await
                .unwrap_err()
                .kind(),
            hubuum_storage_core::StorageErrorKind::Unavailable
        );
        assert_eq!(
            backend.capture_history_lifecycle().await.unwrap().control(),
            before.control()
        );
    }
}
