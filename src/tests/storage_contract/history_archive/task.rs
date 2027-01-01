mod review;

use super::retrieval::{block, published, replacement_reader};
use super::*;
use crate::services::archive::HistoryArchiveResumption;
use hubuum_domain::TaskIdentity;

pub(super) async fn process_archive_request(
    storage: &StorageHandle,
    context: &AppContext,
    before: &StorageTask,
) -> StorageTask {
    let worker = TaskWorkerId::generate();
    for _ in 0..32 {
        assert!(
            crate::tasks::run_standard_iteration_for_test(context, worker)
                .await
                .unwrap(),
            "the queued archive task should be claimable"
        );
        let (stored, _) = storage
            .get_task_access(before.id())
            .await
            .unwrap()
            .into_parts();
        if stored.status() != StorageTaskStatus::Queued
            && (stored.status() != StorageTaskStatus::Waiting
                || stored.attempt_count() > before.attempt_count())
        {
            return stored;
        }
    }
    panic!("the standard scheduler did not reach the fixture's archive task");
}

fn submission(
    ctx: &TestContext,
    key: &str,
    point: &HistoryArchivePoint,
) -> StorageTaskCreateRequest {
    submission_builder(ctx, key, point).try_build().unwrap()
}

fn submission_builder(
    ctx: &TestContext,
    key: &str,
    point: &HistoryArchivePoint,
) -> StorageTaskCreateRequestBuilder {
    let query = HistoryArchiveTaskQuery::new(ctx.fixture.collection.id(), point.clone());
    let payload = serde_json::to_value(query).unwrap();
    StorageTaskCreateRequest::builder(
        StorageTaskKind::ArchiveQuery,
        ctx.user.principal_id,
        payload.clone(),
        1,
    )
    .metadata(Some(
        StorageTaskMetadata::new(TaskMetadataDetails::ArchiveQuery {
            target: Some(TaskExplicitTarget::Collection {
                collection_id: ctx.fixture.collection.id(),
            }),
            output: TaskOutputMetadata::NotProduced,
        })
        .unwrap(),
    ))
    .idempotency_key(Some(IdempotencyKey::new(key.to_owned()).unwrap()))
    .request_hash(Some(crate::tasks::request_hash(&payload).unwrap()))
}

fn admission(
    ctx: &TestContext,
    request: StorageTaskCreateRequest,
    point: HistoryArchivePoint,
    generation: HistoryArchiveCatalogGeneration,
    principal: PrincipalIdentity,
) -> HistoryArchiveTaskAdmission {
    HistoryArchiveTaskAdmission::new(
        request,
        HistoryArchiveCaptureRequest::new(
            principal,
            HistoryArchiveSelection::new(
                StorageBackupHistorySection::CollectionHistory,
                ctx.resource,
                point,
            ),
            generation,
            Utc::now() + TimeDelta::hours(1),
        ),
    )
    .unwrap()
}

async fn pin(ctx: &TestContext, identity: TaskIdentity) -> HistoryArchiveCapture {
    ctx.with_archive(ctx.storage.history_archive_capture(
        uuid::Uuid::from_bytes(*identity.as_bytes()),
        ctx.principal,
        &ctx.archive_permit,
    ))
    .await
    .unwrap()
    .unwrap()
}

#[actix_web::test]
async fn concurrent_archive_task_submissions_share_the_original_captured_version() {
    with_overflow_backend(async |ctx| {
        let row = ctx.closed().await;
        let point = HistoryArchivePoint::Exact {
            version: row.identity().version(),
        };
        let key = prefix("archive_task_key");
        let request = submission(ctx, &key, &point);
        let submit = || {
            ctx.with_archive(ctx.storage.admit_history_archive_task(
                admission(
                    ctx,
                    request.clone(),
                    point.clone(),
                    HistoryArchiveCatalogGeneration::default(),
                    ctx.principal,
                ),
                &ctx.archive_permit,
            ))
        };
        let (left, right) = tokio::join!(submit(), submit());
        let (created, duplicate) =
            match (left.unwrap().into_parts().0, right.unwrap().into_parts().0) {
                (
                    StorageTaskSubmissionOutcome::CreatedReady(created),
                    StorageTaskSubmissionOutcome::DuplicateAvailable(duplicate),
                )
                | (
                    StorageTaskSubmissionOutcome::DuplicateAvailable(duplicate),
                    StorageTaskSubmissionOutcome::CreatedReady(created),
                ) => (created, duplicate),
                pair => panic!("expected one fresh task and one duplicate: {pair:?}"),
            };
        assert_eq!(created.identity(), duplicate.identity());
        let identity = created.identity().unwrap();
        let original = pin(ctx, identity).await;
        assert_eq!(original.selection().point(), &point);
        // Publishing the selected version after admission changes the catalog.
        // Retrying the original key must not plan against the newer generation.
        ctx.publish(ctx.descriptor(&row, false, vec![]).await).await;
        let StorageTaskSubmissionOutcome::DuplicateAvailable(replayed) =
            submit().await.unwrap().into_parts().0
        else {
            panic!("expected replay")
        };
        assert_eq!(replayed.identity(), Some(identity));
        assert_eq!(pin(ctx, identity).await, original);
    })
    .await;
}

#[cfg(unix)]
#[rstest]
#[case::matching_query(false)]
#[case::changed_version(true)]
#[actix_web::test]
async fn enabling_receipts_preserves_the_legacy_archive_key_and_pin(#[case] changed: bool) {
    use crate::errors::ApiError;
    use crate::services::deletion_recovery::{
        TaskReceiptService, TaskRetentionAdminAction, administer_task_retention,
        tests::{Fixture, after_repository_release},
    };

    TestContext::run(StorageHandle::memory(), async |ctx| {
        let (point, key, identity) = legacy_archive_task(ctx).await;
        let original = pin(ctx, identity).await;

        let fixture = Fixture::with_storage(ctx.storage.clone()).await;
        let options = fixture.options();
        let preview = after_repository_release(|| {
            administer_task_retention(&ctx.context, &options, TaskRetentionAdminAction::Preview)
        })
        .await
        .unwrap();
        let preview = serde_json::to_value(preview).unwrap();
        let confirmation = preview["preview"]["confirmation"].as_str().unwrap();
        let report = after_repository_release(|| {
            ctx.with_archive(administer_task_retention(
                &ctx.context,
                &options,
                TaskRetentionAdminAction::Enable {
                    confirmation: confirmation.into(),
                },
            ))
        })
        .await
        .unwrap();
        assert_eq!(serde_json::to_value(report).unwrap()["backfilled"], 1);
        let service = TaskReceiptService::configured(&options).await.unwrap();
        let requested = if changed {
            HistoryArchivePoint::Exact {
                version: VersionIdentity::generate(),
            }
        } else {
            point
        };
        let binding = service
            .prepare_submission(
                ctx.principal,
                &IdempotencyKey::new(key).unwrap(),
                StorageTaskKind::ArchiveQuery,
                "archive_queries.create",
                &HistoryArchiveTaskQuery::new(ctx.fixture.collection.id(), requested),
                None,
            )
            .unwrap()
            .unwrap();
        let result = service
            .resolve_submission(&ctx.context, binding.lookup().clone())
            .await;
        if changed {
            assert!(
                matches!(result, Err(ApiError::IdempotencyConflict)),
                "{result:?}"
            );
        } else {
            let TaskSubmissionResolution::Available(replayed) = result.unwrap() else {
                panic!("expected the admitted task")
            };
            assert_eq!(replayed.identity(), Some(identity));
        }
        assert_eq!(pin(ctx, identity).await, original);
    })
    .await;
}

#[cfg(unix)]
async fn legacy_archive_task(ctx: &TestContext) -> (HistoryArchivePoint, String, TaskIdentity) {
    let point = HistoryArchivePoint::Exact {
        version: ctx.closed().await.identity().version(),
    };
    let key = prefix("archive_legacy_key");
    let required = admission(
        ctx,
        submission(ctx, &key, &point),
        point.clone(),
        HistoryArchiveCatalogGeneration::default(),
        ctx.principal,
    );
    let StorageTaskSubmissionOutcome::CreatedReady(task) = ctx
        .with_archive(
            ctx.storage
                .admit_history_archive_task(required, &ctx.archive_permit),
        )
        .await
        .unwrap()
        .into_parts()
        .0
    else {
        panic!("expected a new legacy task")
    };
    let identity = task.identity().unwrap();
    (point, key, identity)
}

#[cfg(unix)]
#[actix_web::test]
async fn legacy_archive_candidate_retains_the_query_for_receipt_backfill() {
    use crate::services::deletion_recovery::{TaskReceiptService, tests::Fixture};
    with_overflow_backend(async |ctx| {
        let (point, key, identity) = legacy_archive_task(ctx).await;
        let candidates = ctx
            .storage
            .list_legacy_task_receipts(
                TaskPurgeBudget::new(64, TaskPurgeBudget::MAX_BYTES).unwrap(),
            )
            .await
            .unwrap();
        let candidate = candidates
            .iter()
            .find(|c| c.identity() == identity)
            .unwrap();
        // The control key belongs to this test. No receipt authority is installed
        // in the suite's shared archive database.
        let fixture = Fixture::with_storage(StorageHandle::memory()).await;
        let service = TaskReceiptService::configured(&fixture.options())
            .await
            .unwrap();
        let binding = service.protected_legacy_binding(candidate).unwrap();
        let lookup = service
            .prepare_submission(
                ctx.principal,
                &IdempotencyKey::new(key).unwrap(),
                StorageTaskKind::ArchiveQuery,
                "archive_queries.create",
                &HistoryArchiveTaskQuery::new(ctx.fixture.collection.id(), point),
                None,
            )
            .unwrap()
            .unwrap();
        assert_eq!(binding.submission(), lookup.lookup().identity());
        assert!(
            lookup
                .lookup()
                .matches(StorageTaskKind::ArchiveQuery, binding.fingerprint())
        );
    })
    .await;
}

#[rstest]
#[case::changed_principal(true)]
#[case::stale_generation(false)]
#[actix_web::test]
async fn failed_archive_task_capture_does_not_consume_the_key_or_admit_work(
    #[case] changed_principal: bool,
) {
    with_overflow_backend(async |ctx| {
        let row = ctx.closed().await;
        let point = HistoryArchivePoint::Exact {
            version: row.identity().version(),
        };
        let key = prefix("archive_task_atomic");
        let request = submission(ctx, &key, &point);
        let (generation, principal) = if changed_principal {
            (
                HistoryArchiveCatalogGeneration::default(),
                PrincipalIdentity::generate(),
            )
        } else {
            (
                HistoryArchiveCatalogGeneration::try_from(9).unwrap(),
                ctx.principal,
            )
        };
        let failed = ctx
            .with_archive(ctx.storage.admit_history_archive_task(
                admission(ctx, request.clone(), point.clone(), generation, principal),
                &ctx.archive_permit,
            ))
            .await
            .unwrap_err();
        assert_eq!(failed.kind(), StorageErrorKind::Conflict);
        let outcome = ctx
            .with_archive(ctx.storage.admit_history_archive_task(
                admission(
                    ctx,
                    request,
                    point,
                    HistoryArchiveCatalogGeneration::default(),
                    ctx.principal,
                ),
                &ctx.archive_permit,
            ))
            .await
            .unwrap();
        assert!(matches!(
            outcome.into_parts().0,
            StorageTaskSubmissionOutcome::CreatedReady(_)
        ));
    })
    .await;
}

#[rstest]
#[case::full_row(true)]
#[case::complete_empty(false)]
#[actix_web::test]
async fn postgres_archive_task_retry_reclaims_expired_staging_without_consuming_its_key(
    #[case] full_row: bool,
) {
    use hubuum_storage_postgres::test_support::{
        IsolatedRestoreTarget, fill_isolated_archive_staging,
    };
    let runtime = crate::test_support::archive_test_runtime_database_url();
    let migration = crate::test_support::archive_test_migration_database_url();
    let target = IsolatedRestoreTarget::new(
        &migration,
        &hubuum_storage_postgres::test_support::integration_test_database_url(),
    )
    .unwrap();
    let pool = crate::test_support::postgres_test_pool(&migration, 2);
    with_isolated_archive_backend(StorageBackendKind::Postgres, &runtime, async |ctx| {
        let point = if full_row {
            let collection = ctx.fixture.collection.id();
            ctx.storage
                .collection_store()
                .update_collection(
                    collection,
                    StorageCollectionUpdate::new(None, Some("x".repeat(24 * 1024))),
                    &EventContext::system(),
                )
                .await
                .unwrap()
                .into_value();
            // Use the database's exact updated version so the staged input is
            // always the 24-KiB row, even if the runner's wall clock is behind.
            let identity = ctx
                .storage
                .resolve_logical_identity(StorageIdentityTarget::Resource {
                    kind: StorageIdentityResourceKind::Collection,
                    id: collection.into(),
                })
                .await
                .unwrap()
                .subject()
                .and_then(StorageIdentitySubject::record_identity)
                .unwrap();
            HistoryArchivePoint::Exact {
                version: identity.version(),
            }
        } else {
            HistoryArchivePoint::AsOf {
                at: ctx.fixture.collection.created_at() - TimeDelta::seconds(1),
            }
        };
        let request = submission(ctx, &prefix("archive_retry_pressure"), &point);
        fill_isolated_archive_staging(
            &pool,
            &target,
            ctx.permit.owner().unwrap().id(),
            ctx.resource,
        )
        .await
        .unwrap();
        let submit = || {
            ctx.with_archive(ctx.storage.admit_history_archive_task(
                admission(
                    ctx,
                    request.clone(),
                    point.clone(),
                    HistoryArchiveCatalogGeneration::default(),
                    ctx.principal,
                ),
                &ctx.archive_permit,
            ))
        };
        let error = submit().await.unwrap_err();
        assert!(
            error.history_archive_budget_evidence().is_some(),
            "{error:?}"
        );
        let StorageTaskSubmissionOutcome::CreatedReady(task) =
            submit().await.unwrap().into_parts().0
        else {
            panic!("the rejected archive submission must leave its key available");
        };
        let captured = pin(ctx, task.identity().unwrap()).await;
        assert_eq!(captured.task_id(), Some(task.id()));
        assert_eq!(captured.selection().point(), &point);
        assert_eq!(
            captured.coverage(Utc::now()),
            HistoryArchiveCoverageState::Complete
        );
        assert_eq!(
            captured
                .hot()
                .map(|row| row.collection().description().len()),
            full_row.then_some(24 * 1024)
        );
    })
    .await;
}

#[actix_web::test]
async fn ordinary_task_creation_rejects_an_unbound_archive_request() {
    with_overflow_backend(async |ctx| {
        let request = submission(
            ctx,
            &prefix("archive_task_bypass"),
            &HistoryArchivePoint::AsOf { at: Utc::now() },
        );
        let error = ctx.storage.create_task(request).await.unwrap_err();
        assert_eq!(error.kind(), StorageErrorKind::InvalidInput);
    })
    .await;
}

#[actix_web::test]
async fn later_task_discovery_finds_the_admitted_query_without_its_id() {
    with_overflow_backend(async |ctx| {
        let point = HistoryArchivePoint::AsOf { at: Utc::now() };
        let request = submission(ctx, &prefix("archive_discovery"), &point);
        let accepted = ctx
            .with_archive(ctx.storage.admit_history_archive_task(
                admission(
                    ctx,
                    request,
                    point,
                    HistoryArchiveCatalogGeneration::default(),
                    ctx.principal,
                ),
                &ctx.archive_permit,
            ))
            .await
            .unwrap();
        let StorageTaskSubmissionOutcome::CreatedReady(task) = accepted.into_parts().0 else {
            panic!("expected a new archive query")
        };
        let options = QueryOptions::new(vec![], vec![], Some(10), None, true).unwrap();
        let query = StorageTaskListQuery::new(
            Some(ctx.user.principal_id),
            Some(StorageTaskKind::ArchiveQuery),
            Some(StorageTaskStatus::Queued),
            options,
        );
        let (rows, total) = ctx.storage.list_tasks(query).await.unwrap().into_parts();
        assert_eq!(total, Some(1));
        assert_eq!(rows[0].identity(), task.identity());
        assert_eq!(
            rows[0].metadata().unwrap().details().target(),
            Some(TaskExplicitTarget::Collection {
                collection_id: ctx.fixture.collection.id()
            })
        );
    })
    .await;
}

#[actix_web::test]
async fn archive_output_state_filters_apply_before_pagination() {
    use hubuum_storage_core::{
        StorageTaskSearch, TaskDiscoveryPredicate, TaskDiscoverySearch, TaskOutputState,
    };
    with_overflow_backend(async |ctx| {
        let task = queued(ctx, HistoryArchivePoint::AsOf { at: Utc::now() }).await;
        let search = StorageTaskSearch::default()
            .discovering(
                TaskDiscoverySearch::try_new(
                    vec![TaskDiscoveryPredicate::OutputState(
                        TaskOutputState::NotProduced,
                    )],
                    Utc::now(),
                )
                .unwrap(),
            )
            .unwrap();
        let query = StorageTaskListQuery::new(
            Some(ctx.user.principal_id),
            Some(StorageTaskKind::ArchiveQuery),
            None,
            QueryOptions::new(vec![], vec![], Some(1), None, true).unwrap(),
        )
        .searching(search);
        let (rows, total) = ctx.storage.list_tasks(query).await.unwrap().into_parts();
        assert_eq!(total, Some(1));
        assert_eq!(rows[0].identity(), task.identity());
    })
    .await;
}

async fn queued(ctx: &TestContext, point: HistoryArchivePoint) -> StorageTask {
    let catalog = ctx
        .with_archive(
            ctx.storage
                .history_archive_catalog(ctx.resource, &ctx.archive_permit),
        )
        .await
        .unwrap();
    let request = submission(ctx, &prefix("archive_resume"), &point);
    let accepted = ctx
        .with_archive(ctx.storage.admit_history_archive_task(
            admission(ctx, request, point, catalog.generation(), ctx.principal),
            &ctx.archive_permit,
        ))
        .await
        .unwrap();
    let StorageTaskSubmissionOutcome::CreatedReady(task) = accepted.into_parts().0 else {
        panic!("expected queued task");
    };
    task
}

#[rstest]
#[case::primary(false)]
#[case::published_segment(true)]
#[actix_web::test]
async fn replacement_reader_prepares_the_pinned_task_without_provider_enrollment(
    #[case] publish: bool,
) {
    with_overflow_backend(async |ctx| {
        let row = ctx.closed().await;
        if publish {
            ctx.publish(ctx.descriptor(&row, false, vec![]).await).await;
        }
        let task = queued(
            ctx,
            HistoryArchivePoint::Exact {
                version: row.identity().version(),
            },
        )
        .await;
        let id = uuid::Uuid::from_bytes(*task.identity().unwrap().as_bytes());
        let (context, runtime, owner) = replacement_reader(ctx).await;
        ctx.storage
            .unregister_runtime(ctx.registration.take().unwrap())
            .await
            .unwrap();
        let user = ctx
            .storage
            .get_authentication_identity(ctx.user.principal_id)
            .await
            .unwrap()
            .into_parts()
            .0;
        let status = HistoryArchiveQuery::retrieval_status(&context, &user, None, id, &owner)
            .await
            .unwrap();
        assert_eq!(status.state(), HistoryArchiveRetrievalState::Preparing);
        assert!(status.source_readable_until().is_none());
        let HistoryArchiveResumption::Read(result) =
            HistoryArchiveQuery::resume_retrieval(&context, &user, None, id, owner)
                .await
                .unwrap()
        else {
            panic!("direct source unexpectedly waited for a provider");
        };
        let view = result.access(&context, &user, None).await.unwrap();
        assert_eq!(view.row(), Some(&row));
        assert_eq!(view.charged_read_bytes() > 0, publish);
        ctx.storage.unregister_runtime(runtime).await.unwrap();
    })
    .await;
}

#[rstest]
#[case::before_creation(true, HistoryArchiveCoverageState::Complete)]
#[case::unknown_version(false, HistoryArchiveCoverageState::Unavailable)]
#[actix_web::test]
async fn resumed_no_row_task_preserves_the_original_coverage(
    #[case] before_creation: bool,
    #[case] expected: HistoryArchiveCoverageState,
) {
    with_overflow_backend(async |ctx| {
        let point = if before_creation {
            HistoryArchivePoint::AsOf {
                at: ctx.fixture.collection.created_at() - TimeDelta::seconds(1),
            }
        } else {
            HistoryArchivePoint::Exact {
                version: VersionIdentity::generate(),
            }
        };
        let task = queued(ctx, point).await;
        let (context, runtime, owner) = replacement_reader(ctx).await;
        let id = uuid::Uuid::from_bytes(*task.identity().unwrap().as_bytes());
        let HistoryArchiveResumption::Read(result) =
            HistoryArchiveQuery::resume_retrieval(&context, &ctx.subject, None, id, owner)
                .await
                .unwrap()
        else {
            panic!("expected the original coverage")
        };
        let view = result.access(&context, &ctx.subject, None).await.unwrap();
        assert_eq!(view.coverage(), expected);
        assert!(view.row().is_none());
        ctx.storage.unregister_runtime(runtime).await.unwrap();
    })
    .await;
}

#[rstest]
#[case::cancelled(true, true)]
#[case::collection_permission_revoked(false, true)]
#[case::task_permission_revoked(false, false)]
#[actix_web::test]
async fn a_prepared_task_row_requires_live_task_and_collection_access(
    #[case] cancel: bool,
    #[case] allow_task: bool,
) {
    with_overflow_backend(async |ctx| {
        let row = ctx.closed().await;
        let task = queued(
            ctx,
            HistoryArchivePoint::Exact {
                version: row.identity().version(),
            },
        )
        .await;
        let (context, runtime, owner) = replacement_reader(ctx).await;
        let id = uuid::Uuid::from_bytes(*task.identity().unwrap().as_bytes());
        let HistoryArchiveResumption::Read(result) =
            HistoryArchiveQuery::resume_retrieval(&context, &ctx.subject, None, id, owner)
                .await
                .unwrap()
        else {
            panic!("expected preparation")
        };
        if cancel {
            ctx.storage
                .request_task_cancellation(StorageTaskCancellationRequest::new(
                    &task,
                    EventContext::system(),
                ))
                .await
                .unwrap();
        } else {
            let policy = Arc::new(MockTreetopBackend::new());
            let group = ctx.fixture.owned_group.as_ref().unwrap().id().id();
            if allow_task {
                policy.add_task_read_rule(group, Some(task.id().id()));
            } else {
                policy.add_rule(MockAllowRule {
                    group_id: group,
                    action: crate::models::Permissions::ReadCollection,
                    resource_kind: ResourceKind::Collection,
                    resource_id: None,
                    attrs: ResourceFields::default(),
                });
            }
            context.replace_permission_backend(policy);
        }
        let access = result.access(&context, &ctx.subject, None).await;
        if cancel {
            assert!(matches!(access, Err(ApiError::NotFound(_))));
        } else {
            assert!(matches!(access, Err(ApiError::Forbidden(_))));
        }
        ctx.storage.unregister_runtime(runtime).await.unwrap();
    })
    .await;
}

#[actix_web::test]
async fn task_cancellation_detaches_its_subscription_and_preserves_a_shared_attempt() {
    with_overflow_backend(async |ctx| {
        let (source, point) = published(ctx).await;
        let task = queued(ctx, point.clone()).await;
        let pin = pin(ctx, task.identity().unwrap()).await;
        let block = block(&source, b"original task version");
        let request = HistoryArchiveRetrievalRequest::for_capture(&pin, block.clone()).unwrap();
        let submit = || {
            ctx.with_archive(
                ctx.storage
                    .reserve_history_archive_retrieval(&request, &ctx.archive_permit),
            )
        };
        let first = submit().await.unwrap();
        let survivor = ctx.query(point).await;
        assert_eq!(
            survivor
                .reserve_retrieval(&ctx.context, &ctx.subject, None, block.clone())
                .await
                .unwrap()
                .id(),
            first.id()
        );
        ctx.storage
            .request_task_cancellation(StorageTaskCancellationRequest::new(
                &task,
                EventContext::system(),
            ))
            .await
            .unwrap();
        assert_eq!(
            submit().await.unwrap_err().kind(),
            StorageErrorKind::Conflict
        );
        assert_eq!(
            survivor
                .reserve_retrieval(&ctx.context, &ctx.subject, None, block)
                .await
                .unwrap(),
            HistoryArchiveRetrievalAdmission::Joined(first.id())
        );
    })
    .await;
}

#[actix_web::test]
async fn an_ephemeral_warm_capture_cannot_be_reopened_by_its_uuid() {
    with_overflow_backend(async |ctx| {
        let original = ctx
            .capture(HistoryArchivePoint::AsOf { at: Utc::now() })
            .await;
        let (context, runtime, owner) = replacement_reader(ctx).await;
        let observed = HistoryArchiveQuery::retrieval_status(
            &context,
            &ctx.subject,
            None,
            original.id(),
            &owner,
        )
        .await;
        assert!(matches!(observed, Err(ApiError::NotFound(_))));
        ctx.storage.unregister_runtime(runtime).await.unwrap();
    })
    .await;
}

#[rstest]
#[case::original_permission(true, json!(["ReadObject"]))]
#[case::original_resource(true, json!({"permissions":["ReadCollection"],"resource_scopes":[]}))]
#[case::current_permission(false, json!(["ReadObject"]))]
#[actix_web::test]
async fn new_task_reader_requires_both_token_scopes(
    #[case] original: bool,
    #[case] denied: serde_json::Value,
) {
    with_overflow_backend(async |ctx| {
        let point = HistoryArchivePoint::AsOf { at: Utc::now() };
        let request = submission_builder(ctx, &prefix("task_scope"), &point);
        let request = if original {
            request.scope_snapshot(StorageTaskScopeSnapshot::new(None, true, denied.clone()))
        } else {
            request
        };
        let outcome = ctx
            .with_archive(ctx.storage.admit_history_archive_task(
                admission(
                    ctx,
                    request.try_build().unwrap(),
                    point,
                    HistoryArchiveCatalogGeneration::default(),
                    ctx.principal,
                ),
                &ctx.archive_permit,
            ))
            .await
            .unwrap();
        let StorageTaskSubmissionOutcome::CreatedReady(task) = outcome.into_parts().0 else {
            panic!("expected queued task")
        };
        let id = uuid::Uuid::from_bytes(*task.identity().unwrap().as_bytes());
        let (context, runtime, owner) = replacement_reader(ctx).await;
        let scope =
            (!original).then(|| crate::models::TokenScope::from_snapshot_json(&denied).unwrap());
        let observed = HistoryArchiveQuery::retrieval_status(
            &context,
            &ctx.subject,
            scope.as_ref(),
            id,
            &owner,
        )
        .await;
        assert!(matches!(observed, Err(ApiError::Forbidden(_))));
        ctx.storage.unregister_runtime(runtime).await.unwrap();
    })
    .await;
}

async fn claim_archive_task(
    ctx: &TestContext,
    task: &StorageTask,
) -> crate::services::tasks::ClaimedTask {
    claim_archive_task_as(ctx, task, TaskWorkerId::generate()).await
}

async fn claim_archive_task_as(
    ctx: &TestContext,
    task: &StorageTask,
    worker: TaskWorkerId,
) -> crate::services::tasks::ClaimedTask {
    use crate::services::tasks::claim_next_task;

    let claimed = claim_next_task(
        &ctx.storage,
        StorageTaskClaimRequest::new(
            worker,
            StorageTaskLeaseDuration::from_milliseconds(60000).unwrap(),
        )
        .with_kinds(TaskWorkerKinds::new(&[StorageTaskKind::ArchiveQuery]).unwrap()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(claimed.lease().task_id(), task.id());
    claimed
}

#[rstest]
#[case::pinned_version(true, HistoryArchiveCoverageState::Complete)]
#[case::complete_empty(false, HistoryArchiveCoverageState::Complete)]
#[case::unknown_version(false, HistoryArchiveCoverageState::Unavailable)]
#[actix_web::test]
async fn archive_task_stages_the_verified_public_collection_result(
    #[case] has_row: bool,
    #[case] coverage: HistoryArchiveCoverageState,
) {
    use sha2::{Digest, Sha256};

    with_overflow_backend(async |ctx| {
        let row = ctx.closed().await;
        let point = if coverage == HistoryArchiveCoverageState::Unavailable {
            HistoryArchivePoint::Exact {
                version: VersionIdentity::generate(),
            }
        } else if !has_row {
            HistoryArchivePoint::AsOf {
                at: ctx.fixture.collection.created_at() - TimeDelta::seconds(1),
            }
        } else {
            HistoryArchivePoint::Exact {
                version: row.identity().version(),
            }
        };
        let task = queued(ctx, point).await;
        let claimed = claim_archive_task(ctx, &task).await;
        let (context, runtime, owner) = replacement_reader(ctx).await;
        let id = uuid::Uuid::from_bytes(*task.identity().unwrap().as_bytes());
        let HistoryArchiveResumption::Read(result) =
            HistoryArchiveQuery::resume_retrieval(&context, &ctx.subject, None, id, owner)
                .await
                .unwrap()
        else {
            panic!("expected a source ready for preparation");
        };
        let staged = result
            .stage_task_result(&context, &ctx.subject, None, &claimed)
            .await
            .unwrap();
        let manifest = staged.sealed_result().manifest();
        let store = ctx.storage.artifact_store();
        let mut bytes = Vec::new();
        for ordinal in 0..manifest.block_count() {
            let block = store
                .block(manifest.identity(), ordinal)
                .await
                .unwrap()
                .expect("a verified block");
            bytes.extend_from_slice(&block);
        }
        assert_eq!(bytes.len() as u64, staged.byte_size());
        assert_eq!(<[u8; 32]>::from(Sha256::digest(&bytes)), staged.sha256());
        let document: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(document["coverage"], json!(coverage));
        assert_eq!(document["capture_id"], json!(id));
        let expected = if !has_row {
            serde_json::Value::Null
        } else {
            json!({
                "version": row.identity().version(),
                "valid_from": row.valid_from(),
                "valid_to": row.valid_to(),
                "collection": crate::models::Collection::from(row.collection().clone()),
            })
        };
        assert_eq!(document["row"], expected);
        staged.discard().await.unwrap();
        ctx.storage.unregister_runtime(runtime).await.unwrap();
    })
    .await;
}

#[rstest]
#[case::exact(false)]
#[case::as_of(true)]
#[actix_web::test]
async fn archive_result_copy_remains_in_erasure_inventory_until_physical_cleanup(
    #[case] as_of: bool,
) {
    use hubuum_storage_core::artifacts::{ArtifactCleanupBatch, ArtifactReservation};
    with_overflow_backend(async |ctx| {
        let row = ctx.closed().await;
        let target = row.identity();
        let point = if as_of {
            HistoryArchivePoint::AsOf {
                at: row.valid_from(),
            }
        } else {
            HistoryArchivePoint::Exact {
                version: target.version(),
            }
        };
        let task = queued(ctx, point).await;
        let claimed = claim_archive_task(ctx, &task).await;
        let operator = pin_operator(ctx);
        let fence = ctx.permit.fence();
        let observation = || operator.history_archive_copy_history(target, fence);
        let original = observation().await.unwrap();
        assert!(original.result_copies().is_empty());

        let store = ctx.storage.artifact_store();
        let dest = DestinationId::generate();
        store
            .register_destination(&Destination::new(dest, String::from(dest)).unwrap())
            .await
            .unwrap();
        let artifact = ArtifactIdentity::new(dest);
        // At least two physical cleanup batches, with no local spool.
        let limits = ArtifactLimits::builder()
            .block_bytes(1)
            .artifact_bytes(17)
            .blocks(17)
            .manifest_bytes(1024)
            .build()
            .unwrap();
        store.stage(&artifact, limits).await.unwrap();
        store
            .bind_task(
                &artifact,
                claimed.lease(),
                ArtifactReservation::new(*uuid::Uuid::new_v4().as_bytes(), 0, 4096).unwrap(),
                Utc::now() + TimeDelta::hours(1),
            )
            .await
            .unwrap();
        let observed = observation().await.unwrap();
        assert_eq!(observed.result_copies(), &[artifact.artifact()]);
        assert_ne!(
            original.inventory_fingerprint(),
            observed.inventory_fingerprint()
        );
        let other = StorageRecordIdentity::new(target.resource(), VersionIdentity::generate());
        assert!(
            operator
                .history_archive_copy_history(other, fence)
                .await
                .unwrap()
                .result_copies()
                .is_empty()
        );
        for ordinal in 0..17 {
            store.append(&artifact, ordinal, b"x").await.unwrap();
        }
        ctx.storage
            .request_task_cancellation(StorageTaskCancellationRequest::new(
                &task,
                EventContext::system(),
            ))
            .await
            .unwrap();
        store.abort(&artifact).await.unwrap();
        store.cleanup_batch().await.unwrap();
        let targets = HistoryArchiveRewriteTargets::try_new([target]).unwrap();
        let unsettled = operator
            .history_archive_rewrite_inventory(&targets, fence)
            .await
            .unwrap();
        assert_eq!(
            unsettled
                .into_settled_observations(&targets, fence)
                .unwrap_err()
                .kind(),
            StorageErrorKind::Conflict
        );
        for _ in 0..64 {
            if observation().await.unwrap().result_copies().is_empty() {
                break;
            }
            assert_ne!(
                store.cleanup_batch().await.unwrap(),
                ArtifactCleanupBatch::Idle
            );
        }
        assert_eq!(observation().await.unwrap(), original);
    })
    .await;
}
