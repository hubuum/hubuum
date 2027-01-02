use super::super::retrieval::task_reader_context;
use super::*;
use crate::services::archive::ArchiveTaskSubmission;
use hubuum_domain::TokenId;

mod notification_preview;
#[cfg(unix)]
mod receipt_erasure;
#[cfg(unix)]
mod reconnect;
mod resume;

fn review_request(ctx: &TestContext, point: &HistoryArchivePoint) -> HistoryArchiveCaptureRequest {
    HistoryArchiveCaptureRequest::new(
        ctx.principal,
        HistoryArchiveSelection::new(
            StorageBackupHistorySection::CollectionHistory,
            ctx.resource,
            point.clone(),
        ),
        HistoryArchiveCatalogGeneration::default(),
        Utc::now() + TimeDelta::hours(1),
    )
}

async fn review(ctx: &TestContext, point: &HistoryArchivePoint) -> HistoryArchiveTaskReview {
    ctx.with_archive(
        ctx.storage
            .review_history_archive_task(review_request(ctx, point), &ctx.archive_permit),
    )
    .await
    .unwrap()
}

async fn token(ctx: &TestContext) -> TokenId {
    let bearer = uuid::Uuid::new_v4().to_string();
    let digest = crate::models::Token::storage_hash_from_raw(&bearer);
    ctx.storage
        .create_token(StorageTokenCreate::new(
            ctx.user.principal_id,
            StorageTokenDigest::legacy_unidentified(&digest),
            StorageTokenIssuancePolicy::try_new(24, 24).unwrap(),
            EventContext::system(),
        ))
        .await
        .unwrap()
        .into_value()
        .id()
}

fn reader_for_name(ctx: &TestContext, context: &AppContext, name: String) -> AppContext {
    let group = ctx.fixture.owned_group.as_ref().unwrap().id().id();
    let policy = Arc::new(MockTreetopBackend::new());
    policy.add_task_read_rule(group, None);
    policy.add_rule(MockAllowRule {
        group_id: group,
        action: crate::models::Permissions::ReadCollection,
        resource_kind: ResourceKind::Collection,
        resource_id: None,
        attrs: ResourceFields {
            collection_id: Some(ctx.fixture.collection.id().id()),
            name: Some(name),
            ..Default::default()
        },
    });
    AppContext::new(storage_handle(context), policy)
}

async fn rename(ctx: &TestContext, name: &str) {
    ctx.storage
        .collection_store()
        .update_collection(
            ctx.fixture.collection.id(),
            StorageCollectionUpdate::new(Some(name.to_owned()), None),
            &EventContext::system(),
        )
        .await
        .unwrap()
        .into_value();
}

#[actix_web::test]
async fn changed_as_of_selection_rolls_back_the_key_before_admitting_a_task() {
    with_overflow_backend(async |ctx| {
        let point = HistoryArchivePoint::AsOf {
            at: Utc::now() + TimeDelta::seconds(30),
        };
        let initial = ctx
            .with_archive(
                ctx.storage
                    .review_history_archive_task(review_request(ctx, &point), &ctx.archive_permit),
            )
            .await
            .unwrap();
        let original = initial.authorization().unwrap().identity();
        ctx.close().await;
        let key = prefix("review_changed");
        let request = submission(ctx, &key, &point);
        let original_key = HistoryArchiveSubmissionKey::new(
            ctx.user.principal_id,
            IdempotencyKey::new(key).unwrap(),
            &HistoryArchiveTaskQuery::new(ctx.fixture.collection.id(), point.clone()),
            None,
        )
        .unwrap();
        let lookup = || {
            ctx.with_archive(
                ctx.storage
                    .lookup_history_archive_submission(&original_key, &ctx.archive_permit),
            )
        };
        let rejected = ctx
            .with_archive(ctx.storage.admit_history_archive_task(
                initial.into_admission(request.clone()).unwrap(),
                &ctx.archive_permit,
            ))
            .await
            .unwrap_err();
        assert_eq!(rejected.kind(), StorageErrorKind::Conflict);
        assert_eq!(lookup().await.unwrap(), HistoryArchiveKeyResolution::Fresh);
        let fresh = review(ctx, &point).await;
        assert_ne!(fresh.authorization().unwrap().identity(), original);
        let retried = ctx
            .with_archive(ctx.storage.admit_history_archive_task(
                fresh.into_admission(request).unwrap(),
                &ctx.archive_permit,
            ))
            .await
            .unwrap();
        let StorageTaskSubmissionOutcome::CreatedReady(task) = retried.into_parts().0 else {
            panic!("expected a fresh archive task after re-review");
        };
        assert_eq!(
            lookup().await.unwrap(),
            HistoryArchiveKeyResolution::MatchingLegacy(task.identity().unwrap())
        );
    })
    .await;
}

#[actix_web::test]
async fn archived_task_submission_returns_the_original_identity_to_a_new_session() {
    with_overflow_backend(async |ctx| {
        let context = task_reader_context(ctx, storage_handle(&ctx.context));
        let owner = ctx.archive_work.as_ref().unwrap();
        let first_token = token(ctx).await;
        let second_token = token(ctx).await;
        let point = HistoryArchivePoint::Exact {
            version: ctx.closed().await.identity().version(),
        };
        let query = HistoryArchiveTaskQuery::new(ctx.fixture.collection.id(), point);
        let key = IdempotencyKey::new(prefix("authorized_archive_query")).unwrap();
        let submit = || ArchiveTaskSubmission::new(query.clone(), key.clone());
        let original = submit()
            .submit(&context, &ctx.subject, first_token, None, owner)
            .await
            .unwrap();
        let (next, next_runtime, next_owner) = replacement_reader(ctx).await;
        ctx.storage
            .unregister_runtime(ctx.registration.take().unwrap())
            .await
            .unwrap();
        let duplicate = submit()
            .submit(&next, &ctx.subject, second_token, None, &next_owner)
            .await
            .unwrap();
        assert_eq!(
            (duplicate.id(), duplicate.identity()),
            (original.id(), original.identity())
        );
        ctx.storage.unregister_runtime(next_runtime).await.unwrap();
    })
    .await;
}

#[actix_web::test]
async fn historical_policy_denial_leaves_the_archive_submission_key_available() {
    with_overflow_backend(async |ctx| {
        let previous = ctx.closed().await;
        let name = prefix("current_archive_task_name");
        rename(ctx, &name).await;
        let context = reader_for_name(ctx, &ctx.context, name);
        let key = IdempotencyKey::new(prefix("archive_history_denied")).unwrap();
        let denied_query = HistoryArchiveTaskQuery::new(
            ctx.fixture.collection.id(),
            HistoryArchivePoint::Exact {
                version: previous.identity().version(),
            },
        );
        let current_token = token(ctx).await;
        let outcome = ArchiveTaskSubmission::new(denied_query, key.clone())
            .submit(
                &context,
                &ctx.subject,
                current_token,
                None,
                ctx.archive_work.as_ref().unwrap(),
            )
            .await;
        assert!(matches!(outcome, Err(ApiError::Forbidden(_))));
        // Changing the query also proves the denied submission did not consume the key.
        let allowed = HistoryArchiveTaskQuery::new(
            ctx.fixture.collection.id(),
            HistoryArchivePoint::AsOf { at: Utc::now() },
        );
        ArchiveTaskSubmission::new(allowed, key)
            .submit(
                &context,
                &ctx.subject,
                current_token,
                None,
                ctx.archive_work.as_ref().unwrap(),
            )
            .await
            .unwrap();
    })
    .await;
}

#[cfg(unix)]
async fn enable_receipts(ctx: &TestContext) -> crate::services::deletion_recovery::tests::Fixture {
    enable_receipts_with_operator(ctx, &ctx.storage).await
}

#[cfg(unix)]
async fn enable_receipts_with_operator(
    ctx: &TestContext,
    operator: &StorageHandle,
) -> crate::services::deletion_recovery::tests::Fixture {
    use crate::services::deletion_recovery::{
        TaskRetentionAdminAction, administer_task_retention,
        tests::{Fixture, after_repository_release},
    };
    let fixture = Fixture::with_storage(operator.clone()).await;
    let options = fixture.options();
    let preview = after_repository_release(|| {
        administer_task_retention(operator, &options, TaskRetentionAdminAction::Preview)
    })
    .await
    .unwrap();
    let preview = serde_json::to_value(preview).unwrap();
    let confirmation = preview["preview"]["confirmation"].as_str().unwrap();
    after_repository_release(|| {
        ctx.with_archive(administer_task_retention(
            operator,
            &options,
            TaskRetentionAdminAction::Enable {
                confirmation: confirmation.into(),
            },
        ))
    })
    .await
    .unwrap();
    fixture
}

#[cfg(unix)]
#[rstest]
#[case::legacy_original_visible(false, false)]
#[case::legacy_original_hidden(false, true)]
#[case::protected_original_visible(true, false)]
#[case::protected_original_hidden(true, true)]
#[actix_web::test]
async fn changed_key_response_requires_visibility_of_the_original_version(
    #[case] protected: bool,
    #[case] hide_original: bool,
) {
    use crate::services::deletion_recovery::TaskReceiptService;
    let check = async |ctx: &mut TestContext| {
        let fixture = if protected {
            Some(enable_receipts(ctx).await)
        } else {
            None
        };
        let original = ctx.closed().await;
        let collection = ctx.fixture.collection.id();
        let first = HistoryArchiveTaskQuery::new(
            collection,
            HistoryArchivePoint::Exact {
                version: original.identity().version(),
            },
        );
        let current_name = prefix("archive_key_current");
        rename(ctx, &current_name).await;
        let mut context = task_reader_context(ctx, storage_handle(&ctx.context));
        let mut retry = if hide_original {
            reader_for_name(ctx, &ctx.context, current_name)
        } else {
            context.clone()
        };
        if let Some(fixture) = &fixture {
            let service = TaskReceiptService::configured(&fixture.options())
                .await
                .unwrap();
            context = context.with_task_receipts(service.clone());
            retry = retry.with_task_receipts(service);
        }
        let token = token(ctx).await;
        let owner = ctx.archive_work.as_ref().unwrap();
        let key = IdempotencyKey::new(prefix("changed_archive_key")).unwrap();
        let accepted = ArchiveTaskSubmission::new(first.clone(), key.clone())
            .submit(&context, &ctx.subject, token, None, owner)
            .await
            .unwrap();
        let changed =
            HistoryArchiveTaskQuery::new(collection, HistoryArchivePoint::AsOf { at: Utc::now() });
        let response = ArchiveTaskSubmission::new(changed, key.clone())
            .submit(&retry, &ctx.subject, token, None, owner)
            .await;
        if hide_original {
            assert!(matches!(response, Err(ApiError::NotFound(_))));
        } else {
            assert!(matches!(response, Err(ApiError::IdempotencyConflict)));
        }
        let again = ArchiveTaskSubmission::new(first, key)
            .submit(&context, &ctx.subject, token, None, owner)
            .await
            .unwrap();
        assert_eq!(again.identity(), accepted.identity());
    };
    if protected {
        TestContext::run(StorageHandle::memory(), check).await;
    } else {
        with_overflow_backend(check).await;
    }
}

#[actix_web::test]
async fn reviewed_submission_cannot_change_its_archive_execution() {
    with_overflow_backend(async |ctx| {
        let point = HistoryArchivePoint::AsOf { at: Utc::now() };
        let key = prefix("review_runtime");
        let request = submission(ctx, &key, &point);
        let reviewed = review(ctx, &point)
            .await
            .into_admission(request.clone())
            .unwrap();
        let (_, runtime, next) = replacement_reader(ctx).await;
        let permit = next.permit();
        let scope = permit
            .reenter_scope(&ctx.storage.current_execution_scope())
            .unwrap();
        let error = ctx
            .storage
            .run_in_scope(
                scope,
                ctx.storage.admit_history_archive_task(reviewed, permit),
            )
            .await
            .unwrap_err();
        assert_eq!(error.kind(), StorageErrorKind::Unavailable);
        let fresh = review(ctx, &point).await.into_admission(request).unwrap();
        let admitted = ctx
            .with_archive(
                ctx.storage
                    .admit_history_archive_task(fresh, &ctx.archive_permit),
            )
            .await
            .unwrap();
        assert!(matches!(
            admitted.into_parts().0,
            StorageTaskSubmissionOutcome::CreatedReady(_)
        ));
        ctx.storage.unregister_runtime(runtime).await.unwrap();
    })
    .await;
}

#[cfg(unix)]
#[actix_web::test]
async fn fresh_archive_submission_activates_its_protected_receipt_before_replay() {
    use crate::services::deletion_recovery::{TaskReceiptService, tests::after_repository_release};
    TestContext::run(StorageHandle::memory(), async |ctx| {
        let fixture = enable_receipts(ctx).await;
        let options = fixture.options();
        let (context, runtime, owner) = replacement_reader(ctx).await;
        let context =
            context.with_task_receipts(TaskReceiptService::configured(&options).await.unwrap());
        let login = token(ctx).await;
        let row = ctx.closed().await;
        let query = HistoryArchiveTaskQuery::new(
            ctx.fixture.collection.id(),
            HistoryArchivePoint::Exact {
                version: row.identity().version(),
            },
        );
        let key = IdempotencyKey::new(prefix("protected_archive_query")).unwrap();
        let submit = || {
            ArchiveTaskSubmission::new(query.clone(), key.clone()).submit(
                &context,
                &ctx.subject,
                login,
                None,
                &owner,
            )
        };
        let original = after_repository_release(submit).await.unwrap();
        let authority = ctx.storage.read_task_control().await.unwrap();
        assert!(authority.receipt_for_task(original.identity()).is_some());
        ctx.publish(ctx.descriptor(&row, false, vec![]).await).await;
        let replay = after_repository_release(submit).await.unwrap();
        assert_eq!(replay.identity(), original.identity());
        assert_eq!(
            request_audit_facts(
                ctx,
                original.identity(),
                "lifecycle.data_request.requested",
                Some(ctx.fixture.collection.id())
            )
            .await
            .len(),
            1
        );
        ctx.storage.unregister_runtime(runtime).await.unwrap();
    })
    .await;
}

#[cfg(unix)]
#[actix_web::test]
async fn backfill_preserves_a_reviewed_legacy_archive_scope() {
    TestContext::run(StorageHandle::memory(), async |ctx| {
        let reader = task_reader_context(ctx, storage_handle(&ctx.context));
        let user_token = token(ctx).await;
        let query = HistoryArchiveTaskQuery::new(
            ctx.fixture.collection.id(),
            HistoryArchivePoint::Exact {
                version: ctx.closed().await.identity().version(),
            },
        );
        let key = IdempotencyKey::new(prefix("reviewed_legacy_key")).unwrap();
        let accepted = ArchiveTaskSubmission::new(query, key)
            .submit(
                &reader,
                &ctx.subject,
                user_token,
                None,
                ctx.archive_work.as_ref().unwrap(),
            )
            .await
            .unwrap();
        let original = pin(ctx, accepted.identity()).await.receipt_scope().unwrap();
        let _fixture = enable_receipts(ctx).await;
        let state = ctx.storage.read_task_control().await.unwrap();
        let receipt = state.receipt_for_task(accepted.identity()).unwrap();
        assert_eq!(receipt.archive_scope(), Some(original));
    })
    .await;
}

#[cfg(unix)]
#[rstest]
#[case::matching_visible(true, false)]
#[case::matching_hidden(false, false)]
#[case::changed_visible(true, true)]
#[case::changed_hidden(false, true)]
#[actix_web::test]
async fn recognized_archive_retry_after_detail_purge_checks_the_original_version(
    #[case] visible: bool,
    #[case] changed: bool,
) {
    use crate::services::deletion_recovery::{
        TaskReceiptService, TaskRetentionAdminAction, administer_task_retention,
        tests::after_repository_release,
    };
    use std::time::Duration;

    TestContext::run(StorageHandle::memory(), async |ctx| {
        let fixture = enable_receipts(ctx).await;
        let options = fixture.options();
        after_repository_release(|| {
            administer_task_retention(
                &ctx.context,
                &options,
                TaskRetentionAdminAction::SetPolicy {
                    deduplication: Duration::from_secs(3600),
                    details: Some(Duration::ZERO),
                },
            )
        })
        .await
        .unwrap();
        let service = TaskReceiptService::configured(&options).await.unwrap();
        let reader = task_reader_context(ctx, storage_handle(&ctx.context))
            .with_task_receipts(service.clone());
        let original_token = token(ctx).await;
        let owner = ctx.archive_work.as_ref().unwrap();
        let point = HistoryArchivePoint::AsOf {
            at: Utc::now() + TimeDelta::seconds(30),
        };
        let query = HistoryArchiveTaskQuery::new(ctx.fixture.collection.id(), point);
        let key = IdempotencyKey::new(prefix("purged_archive_retry")).unwrap();
        let submit = || ArchiveTaskSubmission::new(query.clone(), key.clone());
        let accepted = after_repository_release(|| {
            submit().submit(&reader, &ctx.subject, original_token, None, owner)
        })
        .await
        .unwrap();
        let current_name = prefix("after_detail_purge");
        rename(ctx, &current_name).await;
        let (task, _) = ctx
            .storage
            .get_task_access(accepted.id())
            .await
            .unwrap()
            .into_parts();
        ctx.storage
            .request_task_cancellation(StorageTaskCancellationRequest::new(
                &task,
                EventContext::system(),
            ))
            .await
            .unwrap();
        after_repository_release(|| service.sweep_task_retention(&reader))
            .await
            .unwrap();
        assert!(matches!(ctx.storage.get_task_access(accepted.id()).await,
            Err(error) if error.kind() == StorageErrorKind::NotFound));
        let (next, runtime, next_owner) = replacement_reader(ctx).await;
        let retry = if visible {
            next
        } else {
            reader_for_name(ctx, &next, current_name)
        }
        .with_task_receipts(service);
        let new_token = token(ctx).await;
        let retry_query = if changed {
            HistoryArchiveTaskQuery::new(
                query.collection(),
                HistoryArchivePoint::AsOf { at: Utc::now() },
            )
        } else {
            query.clone()
        };
        let response = after_repository_release(|| {
            ArchiveTaskSubmission::new(retry_query.clone(), key.clone()).submit(
                &retry,
                &ctx.subject,
                new_token,
                None,
                &next_owner,
            )
        })
        .await;
        match (visible, changed) {
            (false, _) => assert!(matches!(response, Err(ApiError::NotFound(_)))),
            (true, false) => assert!(matches!(response, Err(ApiError::TaskDetailsExpired(body))
                if body.task_identity() == accepted.identity())),
            (true, true) => assert!(matches!(response, Err(ApiError::IdempotencyConflict))),
        }
        assert_eq!(
            ctx.storage
                .read_task_control()
                .await
                .unwrap()
                .receipts()
                .len(),
            1
        );
        ctx.storage.unregister_runtime(runtime).await.unwrap();
    })
    .await;
}

async fn request_audit_facts(
    ctx: &TestContext,
    operation: TaskIdentity,
    name: &str,
    visible: Option<CollectionId>,
) -> Vec<serde_json::Value> {
    let filter = LifecycleAuditFilter::new(
        Some(name),
        Some(uuid::Uuid::from_bytes(*operation.as_bytes())),
    )
    .unwrap();
    ctx.storage
        .list_audit_events(StorageAuditEventListQuery::new(
            visible.into_iter().collect(),
            false,
            StorageAuditEventFilters::new().lifecycle(filter),
            QueryOptions::empty(),
        ))
        .await
        .unwrap()
        .into_parts()
        .0
        .into_iter()
        .map(|row| row.as_parts().0.metadata()["lifecycle"].clone())
        .collect()
}

#[rstest]
#[case::requested(false, true)]
#[case::ready(true, true)]
#[case::requested_outside_collection(false, false)]
#[case::ready_outside_collection(true, false)]
#[actix_web::test]
async fn archive_audit_follows_one_request_across_replay_and_worker_publication(
    #[case] publish: bool,
    #[case] visible: bool,
) {
    with_overflow_backend(async |ctx| {
        let reader = task_reader_context(ctx, storage_handle(&ctx.context));
        let version = ctx.closed().await.identity().version();
        let key = IdempotencyKey::new(prefix("archive_request_audit")).unwrap();
        let task = submit_result_task(ctx, &reader, version, key.clone()).await;
        let stable = task.identity().unwrap();
        let again = submit_result_task(ctx, &reader, version, key).await;
        assert_eq!(again.identity(), Some(stable));
        let (phase, expected_window) = if publish {
            let runtime = ctx.storage.register_runtime().await.unwrap();
            let worker =
                task_reader_context(ctx, ctx.storage.clone().with_runtime_owner(runtime.owner()));
            let stored = process_archive_request(&ctx.storage, &worker, &task).await;
            assert_eq!(
                stored.status(),
                StorageTaskStatus::Succeeded,
                "{:?}",
                stored.summary()
            );
            let result = ctx
                .with_archive(ctx.storage.history_archive_task_result(
                    stable,
                    ctx.principal,
                    &ctx.archive_permit,
                ))
                .await
                .unwrap()
                .unwrap();
            ctx.storage.unregister_runtime(runtime).await.unwrap();
            (
                "lifecycle.data_request.ready",
                json!({"ready_at":result.ready_at(),"available_until":result.expires_at()}),
            )
        } else {
            ("lifecycle.data_request.requested", serde_json::Value::Null)
        };
        let facts = request_audit_facts(
            ctx,
            stable,
            phase,
            visible.then_some(ctx.fixture.collection.id()),
        )
        .await;
        if !visible {
            assert!(facts.is_empty());
            return;
        }
        let [fact] = facts.as_slice() else {
            panic!(
                "Expected one committed {phase} event, found {}",
                facts.len()
            )
        };
        assert_eq!(fact["scope"]["collection_uuid"], json!(ctx.resource));
        assert_eq!(
            fact["attribution"]["initiator_principal_uuid"],
            json!(ctx.principal)
        );
        assert_eq!(fact["availability"], expected_window);
    })
    .await;
}

#[derive(Clone, Copy)]
enum ArchiveIntegrityInput {
    MissingArtifact,
    UnregisteredDestination,
    ChangedFrame,
    MissingDependency,
    UnknownVersion,
}

async fn publish_integrity_case(ctx: &TestContext, input: ArchiveIntegrityInput) -> TaskIdentity {
    let row = ctx.closed().await;
    let mut version = row.identity().version();
    match input {
        ArchiveIntegrityInput::MissingArtifact => {
            let registered = ctx.descriptor(&row, false, vec![]).await;
            let missing = ArtifactReference::from_catalog(
                ArtifactIdentity::new(registered.location().identity().destination()),
                [1; 32],
            );
            ctx.publish(HistoryArchiveDescriptor::new(&row, vec![], 1, missing).unwrap())
                .await;
        }
        ArchiveIntegrityInput::UnregisteredDestination => {
            let location = ArtifactReference::from_catalog(
                ArtifactIdentity::new(DestinationId::generate()),
                [1; 32],
            );
            ctx.publish(HistoryArchiveDescriptor::new(&row, vec![], 1, location).unwrap())
                .await;
        }
        ArchiveIntegrityInput::ChangedFrame => {
            ctx.publish(ctx.descriptor(&row, true, vec![]).await).await;
        }
        ArchiveIntegrityInput::MissingDependency => {
            ctx.publish(
                ctx.descriptor(&row, false, vec![VersionIdentity::generate()])
                    .await,
            )
            .await;
        }
        ArchiveIntegrityInput::UnknownVersion => version = VersionIdentity::generate(),
    }
    let task = reviewed_result_task(ctx, version).await;
    let runtime = ctx.storage.register_runtime().await.unwrap();
    let worker = task_reader_context(ctx, ctx.storage.clone().with_runtime_owner(runtime.owner()));
    let finished = process_archive_request(&ctx.storage, &worker, &task).await;
    ctx.storage.unregister_runtime(runtime).await.unwrap();
    assert_eq!(
        finished.status(),
        StorageTaskStatus::Succeeded,
        "{:?}",
        finished.summary()
    );
    task.identity().unwrap()
}

#[rstest]
#[case::missing_artifact(ArchiveIntegrityInput::MissingArtifact, Some("evidence_unavailable"))]
#[case::unregistered_destination(ArchiveIntegrityInput::UnregisteredDestination, None)]
#[case::changed_frame(ArchiveIntegrityInput::ChangedFrame, Some("verification_failed"))]
#[case::missing_dependency(ArchiveIntegrityInput::MissingDependency, Some("evidence_unavailable"))]
#[case::unknown_version(ArchiveIntegrityInput::UnknownVersion, None)]
#[actix_web::test]
async fn published_archive_integrity_audit_requires_a_source_observation(
    #[case] input: ArchiveIntegrityInput,
    #[case] reason: Option<&'static str>,
) {
    with_overflow_backend(async |ctx| {
        let operation = Box::pin(publish_integrity_case(ctx, input)).await;
        let facts = request_audit_facts(
            ctx,
            operation,
            "lifecycle.archive.integrity_failed",
            Some(ctx.fixture.collection.id()),
        )
        .await;
        let states: Vec<_> = facts
            .into_iter()
            .map(|fact| fact["state"].clone())
            .collect();
        assert_eq!(
            states,
            reason
                .map(|value| json!({"outcome":"failed","reasons":[value]}))
                .into_iter()
                .collect::<Vec<_>>()
        );
    })
    .await;
}

#[rstest]
#[case::original_collection(true)]
#[case::outside_collection(false)]
#[actix_web::test]
async fn failed_archive_request_records_a_single_private_payload_free_fact(#[case] visible: bool) {
    with_overflow_backend(async |ctx| {
        let version = ctx.closed().await.identity().version();
        let task = reviewed_result_task(ctx, version).await;
        let stable = task.identity().unwrap();
        let claim = claim_archive_task(ctx, &task).await;
        let failure = || {
            StorageTaskFailure::new(
                claim.lease().clone(),
                "private-provider-diagnostic",
                StorageTaskEventInput::new("failed", "private-provider-diagnostic"),
            )
        };
        assert_eq!(
            ctx.storage.fail_task(failure()).await.unwrap().status(),
            StorageTaskStatus::Failed
        );
        assert!(ctx.storage.fail_task(failure()).await.is_err());
        let facts = request_audit_facts(
            ctx,
            stable,
            "lifecycle.data_request.failed",
            visible.then_some(ctx.fixture.collection.id()),
        )
        .await;
        if visible {
            let [fact] = facts.as_slice() else {
                panic!("expected a single failure fact")
            };
            assert_eq!(fact["state"]["outcome"], "failed");
            assert_eq!(
                fact["attribution"]["initiator_principal_uuid"],
                json!(ctx.principal)
            );
            assert!(!fact.to_string().contains("private-provider-diagnostic"));
        } else {
            assert!(facts.is_empty());
        }
    })
    .await;
}

#[rstest]
#[case::queued(StorageTaskStatus::Queued)]
#[case::claimed(StorageTaskStatus::Running)]
#[case::provider_wait(StorageTaskStatus::Waiting)]
#[actix_web::test]
async fn archive_cancellation_audit_commits_once_when_the_task_stops(
    #[case] status: StorageTaskStatus,
) {
    with_overflow_backend(async |ctx| {
        let claimed = status == StorageTaskStatus::Running;
        let task = if status == StorageTaskStatus::Waiting {
            park_delayed_archive(ctx, ProviderReply::At(Utc::now()))
                .await
                .0
        } else {
            let version = ctx.closed().await.identity().version();
            reviewed_result_task(ctx, version).await
        };
        let stable = task.identity().unwrap();
        let claim = if claimed {
            Some(claim_archive_task(ctx, &task).await)
        } else {
            None
        };
        let actor = create_backend_user(&ctx.storage, &prefix("archive_cancel_admin")).await;
        let evidence = ctx
            .storage
            .resolve_logical_identity(StorageIdentityTarget::Principal(actor.principal_id))
            .await
            .unwrap();
        let Some(StorageIdentitySubject::Principal { identity }) = evidence.subject() else {
            panic!("cancellation actor must have a principal identity")
        };
        let actor_identity = identity.known_identity().unwrap();
        let cancel = || {
            ctx.storage
                .request_task_cancellation(StorageTaskCancellationRequest::new(
                    &task,
                    EventContext::user(actor.principal_id, None, None),
                ))
        };
        let facts = || {
            request_audit_facts(
                ctx,
                stable,
                "lifecycle.data_request.cancelled",
                Some(ctx.fixture.collection.id()),
            )
        };
        cancel().await.unwrap();
        if let Some(claim) = claim {
            assert!(facts().await.is_empty());
            ctx.storage
                .acknowledge_task_stop(claim.lease().clone())
                .await
                .unwrap();
        }
        assert_eq!(
            cancel().await.unwrap().task().status(),
            StorageTaskStatus::Cancelled
        );
        if status == StorageTaskStatus::Waiting {
            let runtime = ctx.storage.register_runtime().await.unwrap();
            let worker =
                task_reader_context(ctx, ctx.storage.clone().with_runtime_owner(runtime.owner()));
            crate::tasks::run_standard_iteration_for_test(&worker, TaskWorkerId::generate())
                .await
                .unwrap();
            ctx.storage.unregister_runtime(runtime).await.unwrap();
            let (stopped, _) = ctx
                .storage
                .get_task_access(task.id())
                .await
                .unwrap()
                .into_parts();
            assert_eq!(stopped.status(), StorageTaskStatus::Cancelled);
            assert_eq!(stopped.attempt_count(), task.attempt_count());
            assert!(!stopped.has_lease());
        }
        let facts = facts().await;
        let [fact] = facts.as_slice() else {
            panic!("expected one settled cancellation")
        };
        assert_eq!(
            fact["state"],
            json!({"outcome":"cancelled", "reasons":["cancel_requested"]})
        );
        assert_eq!(
            fact["attribution"]["initiator_principal_uuid"],
            json!(ctx.principal)
        );
        assert_eq!(
            fact["attribution"]["actor_principal_uuid"],
            json!((!claimed).then_some(actor_identity))
        );
    })
    .await;
}

async fn reviewed_result_task(ctx: &TestContext, version: VersionIdentity) -> StorageTask {
    let context = task_reader_context(ctx, storage_handle(&ctx.context));
    submit_result_task(
        ctx,
        &context,
        version,
        IdempotencyKey::new(prefix("publish_archive_result")).unwrap(),
    )
    .await
}

async fn submit_result_task(
    ctx: &TestContext,
    context: &AppContext,
    version: VersionIdentity,
    key: IdempotencyKey,
) -> StorageTask {
    let query = HistoryArchiveTaskQuery::new(
        ctx.fixture.collection.id(),
        HistoryArchivePoint::Exact { version },
    );
    let accepted = ArchiveTaskSubmission::new(query, key)
        .submit(
            context,
            &ctx.subject,
            token(ctx).await,
            None,
            ctx.archive_work.as_ref().unwrap(),
        )
        .await
        .unwrap();
    ctx.storage
        .get_task_access(accepted.id())
        .await
        .unwrap()
        .into_parts()
        .0
}

#[rstest]
#[case::inspect_only(HistoryArchiveRetrievalAccess::Inspect, false)]
#[case::prepare_twice(HistoryArchiveRetrievalAccess::PrepareTask, true)]
#[actix_web::test]
async fn archive_preparation_audits_only_the_workers_first_transition(
    #[case] access: HistoryArchiveRetrievalAccess,
    #[case] entered: bool,
) {
    use hubuum_task_core::{TaskExecutionContext, TaskExecutionLimit};
    use std::future::ready;
    use std::time::Duration;

    with_overflow_backend(async |ctx| {
        let version = ctx.closed().await.identity().version();
        let task = reviewed_result_task(ctx, version).await;
        let stable = task.identity().unwrap();
        let claimed = claim_archive_task(ctx, &task).await;
        let lease = claimed.lease();
        let limit = TaskExecutionLimit::from_milliseconds(60_000).unwrap();
        ctx.storage
            .admit_task_execution(StorageTaskExecutionAdmission::new(lease.clone(), limit))
            .await
            .unwrap();
        let (execution, _stop) = TaskExecutionContext::new(Duration::from_secs(60)).unwrap();
        let scope = StorageExecutionScope::default()
            .with_application_access(ctx.permit.clone())
            .with_task_execution(Some(execution))
            .with_task_lease(lease.clone());
        let owner = ctx
            .storage
            .run_in_scope(scope, ctx.storage.admit_history_archive_execution())
            .await
            .unwrap();
        let permit = owner.permit();
        let observe = || {
            ctx.storage.run_in_scope(
                permit.execution_scope().clone(),
                ctx.storage.resume_history_archive_retrieval(
                    uuid::Uuid::from_bytes(*stable.as_bytes()),
                    ctx.principal,
                    access,
                    permit,
                ),
            )
        };
        let (first, retry) = tokio::join!(observe(), observe());
        for result in [first, retry] {
            assert!(result.unwrap().unwrap().preparation_until().is_some());
        }
        let events = request_audit_facts(
            ctx,
            stable,
            "lifecycle.data_request.preparing",
            Some(ctx.fixture.collection.id()),
        )
        .await;
        if entered {
            let [event] = events.as_slice() else {
                panic!("expected a single preparation fact")
            };
            assert_eq!(event["operation_revision"], "2");
            assert_eq!(
                event["attribution"]["initiator_principal_uuid"],
                json!(ctx.principal)
            );
            assert_eq!(event["scope"]["collection_uuid"], json!(ctx.resource));
            assert!(event["availability"].is_null());
        } else {
            assert!(events.is_empty());
        }
        let drained = owner
            .after_drained(ready(Ok(())), ready(Ok(())))
            .await
            .unwrap();
        ctx.storage
            .settle_history_producer(drained.producer())
            .await
            .unwrap();
        ctx.storage
            .settle_history_publication(drained.into_publication())
            .await
            .unwrap();
    })
    .await;
}

#[actix_web::test]
async fn archive_capture_rechecks_the_original_worker_lease() {
    use hubuum_task_core::{TaskExecutionContext, TaskExecutionLimit};
    use std::future::ready;
    use std::time::Duration;

    with_overflow_backend(async |ctx| {
        let version = ctx.closed().await.identity().version();
        let task = reviewed_result_task(ctx, version).await;
        let claimed = claim_archive_task(ctx, &task).await;
        let lease = claimed.lease();
        let limit = TaskExecutionLimit::from_milliseconds(60_000).unwrap();
        ctx.storage
            .admit_task_execution(StorageTaskExecutionAdmission::new(lease.clone(), limit))
            .await
            .unwrap();
        let (execution, _stop) = TaskExecutionContext::new(Duration::from_secs(60)).unwrap();
        let scope = StorageExecutionScope::default()
            .with_application_access(ctx.permit.clone())
            .with_task_execution(Some(execution.clone()))
            .with_task_lease(lease.clone());
        let owner = ctx
            .storage
            .run_in_scope(scope.clone(), ctx.storage.admit_history_archive_execution())
            .await
            .unwrap();
        let permit = owner.permit();
        let capture = || {
            ctx.storage.run_in_scope(
                permit.execution_scope().clone(),
                ctx.storage.capture_history_archive(
                    review_request(ctx, &HistoryArchivePoint::Exact { version }),
                    permit,
                ),
            )
        };
        capture().await.unwrap();
        ctx.storage
            .renew_task_lease(
                lease.clone(),
                StorageTaskLeaseDuration::from_milliseconds(1).unwrap(),
            )
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        execution.check().unwrap();
        assert!(
            capture().await.is_err(),
            "expired worker issued another archive capture"
        );
        assert!(
            ctx.storage
                .run_in_scope(scope, ctx.storage.admit_history_archive_execution())
                .await
                .is_err(),
            "expired worker admitted a replacement producer"
        );
        let drained = owner
            .after_drained(ready(Ok(())), ready(Ok(())))
            .await
            .unwrap();
        ctx.storage
            .settle_history_producer(drained.producer())
            .await
            .unwrap();
        ctx.storage
            .settle_history_publication(drained.into_publication())
            .await
            .unwrap();
    })
    .await;
}

#[actix_web::test]
async fn cancelled_archive_worker_cannot_checkpoint_a_prepared_timeline() {
    use crate::services::archive::{HistoryArchiveTimeline, TimelinePredicate};
    use hubuum_task_core::{TaskExecutionContext, TaskExecutionLimit, TaskStopReason};
    use std::num::NonZeroUsize;

    with_overflow_backend(async |ctx| {
        let row = ctx.closed().await;
        let task = reviewed_result_task(ctx, row.identity().version()).await;
        let claimed = claim_archive_task(ctx, &task).await;
        let admitted = ctx
            .storage
            .admit_task_execution(StorageTaskExecutionAdmission::new(
                claimed.lease().clone(),
                TaskExecutionLimit::from_milliseconds(60_000).unwrap(),
            ))
            .await
            .unwrap();
        let (execution, _stop) = TaskExecutionContext::new(admitted.remaining().unwrap()).unwrap();
        let scope = StorageExecutionScope::default()
            .with_application_access(ctx.permit.clone())
            .with_task_execution(Some(execution.clone()))
            .with_task_lease(claimed.lease().clone());
        let window = HistoryArchiveCatalogWindow::new(
            ctx.resource,
            row.valid_from(),
            row.valid_to().unwrap(),
        )
        .unwrap();
        let query = ctx
            .storage
            .run_in_scope(
                scope,
                HistoryArchiveTimeline::capture(
                    &ctx.context,
                    &ctx.subject,
                    None,
                    ctx.fixture.collection.id(),
                    window,
                    TimelinePredicate::All,
                    Utc::now() + TimeDelta::hours(1),
                ),
            )
            .await
            .unwrap();
        let prepared = query
            .execute(&ctx.context, &ctx.subject, None)
            .await
            .unwrap();
        let page = prepared
            .page(&ctx.context, &ctx.subject, None, None, NonZeroUsize::MIN)
            .await
            .unwrap();
        assert_eq!(page.rows(), &[row]);
        let id = page.request_id();

        // The cancellation is committed before the worker's monitor signals it.
        let cancelled = ctx
            .storage
            .request_task_cancellation(StorageTaskCancellationRequest::new(
                &task,
                EventContext::system(),
            ))
            .await
            .unwrap();
        assert_eq!(cancelled.change(), StorageTaskCancellationChange::Requested);
        execution.check().unwrap();
        let result = prepared
            .checkpoint(&ctx.context, &ctx.subject, None)
            .await
            .map(|_| ());
        assert!(
            matches!(
                result,
                Err(ApiError::TaskStopped(TaskStopReason::Cancelled))
            ),
            "checkpoint after durable cancellation returned {result:?}"
        );
        let saved = ctx
            .with_archive(ctx.storage.load_history_archive_timeline(
                id,
                ctx.principal,
                &ctx.archive_permit,
            ))
            .await
            .unwrap();
        assert!(saved.is_none());
        ctx.storage
            .acknowledge_task_stop(claimed.lease().clone())
            .await
            .unwrap();
    })
    .await;
}

#[rstest]
#[case::retained(false)]
#[case::withdrawn(true)]
#[actix_web::test]
async fn archive_result_publication_requires_its_live_subscription(#[case] withdrawn: bool) {
    with_overflow_backend(async |ctx| {
        let source = ctx.closed().await.identity();
        let task = reviewed_result_task(ctx, source.version()).await;
        let id = uuid::Uuid::from_bytes(*task.identity().unwrap().as_bytes());
        let claimed = claim_archive_task(ctx, &task).await;
        let (context, runtime, owner) = replacement_reader(ctx).await;
        let reader = owner.permit().clone();
        let worker_storage = storage_handle(&context);
        let inspect = || {
            worker_storage.run_in_scope(
                reader.execution_scope().clone(),
                worker_storage.history_archive_catalog(ctx.resource, &reader),
            )
        };
        inspect().await.unwrap();
        let HistoryArchiveResumption::Read(read) =
            HistoryArchiveQuery::resume_retrieval(&context, &ctx.subject, None, id, owner)
                .await
                .unwrap()
        else {
            panic!("expected the reviewed collection version")
        };
        let staged = read
            .stage_task_result(&context, &ctx.subject, None, &claimed)
            .await
            .unwrap();
        let reference = staged.sealed_result().reference();
        let manifest = staged.sealed_result().manifest().encode();
        if withdrawn {
            ctx.with_archive(ctx.storage.withdraw_history_archive_retrieval(
                id,
                ctx.principal,
                &ctx.archive_permit,
            ))
            .await
            .unwrap();
        }
        let before = Utc::now();
        let published = staged
            .publish(&context, &ctx.subject, None, &claimed, 172_800)
            .await;
        let after = Utc::now();
        assert!(
            inspect().await.is_err(),
            "the completed reader still owns its publication"
        );
        let (stored, _) = ctx
            .storage
            .get_task_access(task.id())
            .await
            .unwrap()
            .into_parts();
        let store = ctx.storage.artifact_store();
        let output = stored.metadata().unwrap().details().output().unwrap();
        if withdrawn {
            assert!(published.is_err());
            assert_ne!(stored.status(), StorageTaskStatus::Succeeded);
            assert_eq!(output, &TaskOutputMetadata::NotProduced);
            assert!(!stored.discovery_state().output_present());
            assert!(store.published_manifest(&reference).await.is_err());
        } else {
            let status = published.unwrap();
            assert_eq!(status, crate::models::TaskStatus::Succeeded);
            assert_eq!(stored.status(), StorageTaskStatus::Succeeded);
            let TaskOutputMetadata::Produced { expires_at } = output else {
                panic!("expected ready result expiry")
            };
            let retention = TimeDelta::hours(48);
            assert!(
                (before + retention - TimeDelta::microseconds(1)..=after + retention)
                    .contains(expires_at)
            );
            assert!(stored.discovery_state().output_present());
            store.cleanup().await.unwrap();
            assert_eq!(
                store.published_manifest(&reference).await.unwrap(),
                manifest
            );
            let copies = pin_operator(ctx)
                .history_archive_copy_history(source, ctx.permit.fence())
                .await
                .unwrap();
            assert!(
                copies
                    .result_copies()
                    .contains(&reference.identity().artifact())
            );
        }
        ctx.storage.unregister_runtime(runtime).await.unwrap();
    })
    .await;
}

#[rstest]
#[case::primary(false)]
#[case::published_segment(true)]
#[actix_web::test]
async fn standard_worker_publishes_the_reviewed_archive_without_provider_wait(
    #[case] segment: bool,
) {
    with_overflow_backend(async |ctx| {
        let row = ctx.closed().await;
        if segment {
            ctx.publish(ctx.descriptor(&row, false, vec![]).await).await;
        }
        let task = reviewed_result_task(ctx, row.identity().version()).await;
        let runtime = ctx.storage.register_runtime().await.unwrap();
        let worker =
            task_reader_context(ctx, ctx.storage.clone().with_runtime_owner(runtime.owner()));
        let stored = process_archive_request(&ctx.storage, &worker, &task).await;
        assert_eq!(
            stored.status(),
            StorageTaskStatus::Succeeded,
            "summary: {:?}",
            stored.summary()
        );
        assert!(stored.discovery_state().output_present());
        let result = ctx
            .with_archive(ctx.storage.history_archive_task_result(
                task.identity().unwrap(),
                ctx.principal,
                &ctx.archive_permit,
            ))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            result.expires_at() - result.ready_at(),
            TimeDelta::hours(48)
        );
        ctx.storage.unregister_runtime(runtime).await.unwrap();
    })
    .await;
}

#[cfg(unix)]
async fn retention_handles(
    backend: StorageBackendKind,
    urls: fn() -> (String, String),
) -> (StorageHandle, StorageHandle) {
    use crate::test_support::postgres_test_pool;
    match backend {
        StorageBackendKind::Memory => {
            let storage = StorageHandle::memory();
            (storage.clone(), storage)
        }
        StorageBackendKind::Postgres => {
            let (runtime, operator) = urls();
            let storage = StorageHandle::postgres(postgres_test_pool(&runtime, 8));
            storage
                .bootstrap_default_admin(StorageDefaultAdminBootstrap::new(
                    "admin",
                    "test-only-hash",
                ))
                .await
                .unwrap();
            (
                storage,
                StorageHandle::postgres(postgres_test_pool(&operator, 4)),
            )
        }
    }
}

#[cfg(unix)]
#[rstest]
#[case::memory(StorageBackendKind::Memory)]
#[case::postgres(StorageBackendKind::Postgres)]
#[actix_web::test]
async fn detail_purge_preserves_the_available_archive_result(#[case] backend: StorageBackendKind) {
    use crate::services::archive::ArchiveTaskDownload;
    use crate::services::deletion_recovery::{
        TaskReceiptService, TaskRetentionAdminAction, administer_task_retention,
        tests::after_repository_release,
    };
    use crate::test_support::archive_retention_test_database_urls;
    use std::time::Duration;

    let (runtime, operator) =
        retention_handles(backend, archive_retention_test_database_urls).await;
    TestContext::run(runtime, async |ctx| {
        let fixture = enable_receipts_with_operator(ctx, &operator).await;
        let options = fixture.options();
        after_repository_release(|| {
            administer_task_retention(
                &operator,
                &options,
                TaskRetentionAdminAction::SetPolicy {
                    deduplication: Duration::from_secs(7 * 24 * 3600),
                    details: Some(Duration::ZERO),
                },
            )
        })
        .await
        .unwrap();
        let receipts = TaskReceiptService::configured(&options).await.unwrap();
        ctx.context = ctx.context.clone().with_task_receipts(receipts.clone());
        let version = ctx.closed().await.identity().version();
        let task = reviewed_result_task(ctx, version).await;
        let runtime = ctx.storage.register_runtime().await.unwrap();
        let worker =
            task_reader_context(ctx, ctx.storage.clone().with_runtime_owner(runtime.owner()));
        assert_eq!(
            process_archive_request(&ctx.storage, &worker, &task)
                .await
                .status(),
            StorageTaskStatus::Succeeded
        );
        ctx.storage.unregister_runtime(runtime).await.unwrap();

        // A second terminal request under exactly the same policy has no
        // output. Its removal proves the maintenance pass actually purged details.
        let cancelled = reviewed_result_task(ctx, version).await;
        ctx.storage
            .request_task_cancellation(StorageTaskCancellationRequest::new(
                &cancelled,
                EventContext::system(),
            ))
            .await
            .unwrap();
        after_repository_release(|| ctx.with_archive(receipts.sweep_task_retention(&ctx.context)))
            .await
            .unwrap();
        assert!(matches!(ctx.storage.get_task_access(cancelled.id()).await,
            Err(error) if error.kind() == StorageErrorKind::NotFound));
        let retained = ctx
            .storage
            .get_task_access(task.id())
            .await
            .unwrap()
            .into_parts()
            .0;
        assert_eq!(retained.identity(), task.identity());
        assert!(retained.discovery_state().output_present());

        let (session, runtime, owner) = replacement_reader(ctx).await;
        let download = ArchiveTaskDownload::read(
            &session,
            &ctx.subject,
            None,
            task.identity().unwrap(),
            owner,
        )
        .await
        .unwrap();
        let document: serde_json::Value = serde_json::from_slice(download.bytes()).unwrap();
        assert_eq!(document["row"]["version"], json!(version));
        ctx.storage.unregister_runtime(runtime).await.unwrap();
    })
    .await;
}

async fn publish_short_lived_result(
    ctx: &TestContext,
    task: &StorageTask,
) -> (ArtifactReference, chrono::DateTime<Utc>) {
    let stable = task.identity().unwrap();
    let claimed = claim_archive_task(ctx, task).await;
    let (worker, runtime, owner) = replacement_reader(ctx).await;
    let HistoryArchiveResumption::Read(read) = HistoryArchiveQuery::resume_retrieval(
        &worker,
        &ctx.subject,
        None,
        uuid::Uuid::from_bytes(*stable.as_bytes()),
        owner,
    )
    .await
    .unwrap() else {
        panic!("expected a readable source")
    };
    let staged = read
        .stage_task_result(&worker, &ctx.subject, None, &claimed)
        .await
        .unwrap();
    let result = staged.sealed_result().reference();
    staged
        .publish(&worker, &ctx.subject, None, &claimed, 1)
        .await
        .unwrap();
    ctx.storage.unregister_runtime(runtime).await.unwrap();
    let (finished, _) = ctx
        .storage
        .get_task_access(task.id())
        .await
        .unwrap()
        .into_parts();
    let Some(TaskOutputMetadata::Produced { expires_at }) = finished
        .metadata()
        .and_then(|metadata| metadata.details().output())
    else {
        panic!("expected the original result expiry")
    };
    (result, *expires_at)
}

async fn after_result_deadline(deadline: chrono::DateTime<Utc>) {
    if let Ok(remaining) = (deadline - Utc::now()).to_std() {
        tokio::time::sleep(remaining).await;
    }
}

#[rstest]
#[case::original_collection(true)]
#[case::outside_collection(false)]
#[actix_web::test]
async fn concurrent_expiry_sweeps_record_the_original_archive_window(#[case] visible: bool) {
    with_overflow_backend(async |ctx| {
        let version = ctx.closed().await.identity().version();
        let task = reviewed_result_task(ctx, version).await;
        let stable = task.identity().unwrap();
        let (_, deadline) = publish_short_lived_result(ctx, &task).await;
        let collection = ctx.fixture.collection.id();
        let ready = request_audit_facts(
            ctx,
            stable,
            "lifecycle.data_request.ready",
            Some(collection),
        )
        .await;
        let [ready] = ready.as_slice() else {
            panic!("expected the original publication");
        };

        after_result_deadline(deadline).await;
        let store = ctx.storage.artifact_store();
        let sweep = || ctx.with_archive(store.cleanup_batch());
        let (first, second) = tokio::join!(sweep(), sweep());
        first.unwrap();
        second.unwrap();
        let events = request_audit_facts(
            ctx,
            stable,
            "lifecycle.data_request.result_expired",
            visible.then_some(collection),
        )
        .await;
        if visible {
            let [event] = events.as_slice() else {
                panic!("expected one result expiration, got {events:?}");
            };
            assert_eq!(event["availability"], ready["availability"]);
            assert_eq!(event["scope"], ready["scope"]);
            assert_eq!(
                event["attribution"]["initiator_principal_uuid"],
                json!(ctx.principal)
            );
            assert_eq!(event["attribution"]["trigger"], "scheduled");
            assert_eq!(event["operation_revision"], "7");
        } else {
            assert!(events.is_empty());
        }
    })
    .await;
}

#[cfg(unix)]
#[rstest]
#[case::audit_while_held(true)]
#[case::audit_after_physical_purge(false)]
#[actix_web::test]
async fn releasing_a_hold_reclaims_only_the_expired_archive_result(#[case] audit_while_held: bool) {
    use crate::services::deletion_recovery::{
        TaskReceiptService, TaskRetentionAdminAction, administer_task_retention,
        tests::after_repository_release,
    };
    use hubuum_storage_core::{TaskHoldId, TaskHoldReason, TaskPurgeScope};

    TestContext::run(StorageHandle::memory(), async |ctx| {
        let fixture = enable_receipts(ctx).await;
        let options = fixture.options();
        let receipts = TaskReceiptService::configured(&options).await.unwrap();
        ctx.context = ctx.context.clone().with_task_receipts(receipts);
        let (source, HistoryArchivePoint::Exact { version }) = published(ctx).await else {
            panic!("expected an exact archived version");
        };
        let task = reviewed_result_task(ctx, version).await;
        let stable = task.identity().unwrap();
        let hold = TaskHoldId::generate();
        after_repository_release(|| {
            administer_task_retention(
                &ctx.context,
                &options,
                TaskRetentionAdminAction::Hold {
                    id: hold,
                    task: stable,
                    expires_at: None,
                    reason: TaskHoldReason::Operator,
                },
            )
        })
        .await
        .unwrap();

        let (result, expires_at) = publish_short_lived_result(ctx, &task).await;
        after_result_deadline(expires_at).await;
        let store = ctx.storage.artifact_store();
        let target = StorageRecordIdentity::new(ctx.resource, version);
        let inventory = || {
            ctx.storage
                .history_archive_copy_history(target, ctx.permit.fence())
        };
        let sweep = || {
            ctx.with_archive(
                ctx.context
                    .task_receipts()
                    .sweep_task_retention(&ctx.context),
            )
        };
        after_repository_release(sweep).await.unwrap();
        if audit_while_held {
            ctx.with_archive(store.cleanup_batch()).await.unwrap();
        }
        assert!(
            ctx.with_archive(ctx.storage.history_archive_task_result(
                stable,
                ctx.principal,
                &ctx.archive_permit,
            ))
            .await
            .unwrap()
            .is_none()
        );
        let held = inventory().await.unwrap();
        assert_eq!(held.result_copies(), &[result.identity().artifact()]);
        assert!(
            ctx.with_archive(store.block(result.identity(), 0))
                .await
                .unwrap()
                .is_some()
        );

        after_repository_release(|| {
            administer_task_retention(
                &ctx.context,
                &options,
                TaskRetentionAdminAction::ReleaseHold { id: hold },
            )
        })
        .await
        .unwrap();
        after_repository_release(sweep).await.unwrap();
        let cleared = inventory().await.unwrap();
        assert!(cleared.result_copies().is_empty());
        assert_eq!(cleared.current_location(), Some(source.reference()));
        // The protected purge runs independently of generic artifact cleanup.
        // Its release of the physical owner preserves any due audit obligation.
        ctx.with_archive(store.cleanup_batch()).await.unwrap();
        let facts = request_audit_facts(
            ctx,
            stable,
            "lifecycle.data_request.result_expired",
            Some(ctx.fixture.collection.id()),
        )
        .await;
        let [fact] = facts.as_slice() else {
            panic!("expected one expiry fact after hold release");
        };
        assert_eq!(fact["availability"]["available_until"], json!(expires_at));
        ctx.with_archive(hubuum_artifacts::verify(store.as_ref(), source.manifest()))
            .await
            .unwrap();
        let control = ctx.storage.read_task_control().await.unwrap();
        assert!(control.purge_batches().values().any(|decision| {
            let manifest = decision.ticket().manifest();
            manifest.scope() == TaskPurgeScope::ExpiredOutputs
                && manifest.tasks().contains(&stable)
                && decision.removed().is_some()
        }));
    })
    .await;
}

#[actix_web::test]
async fn downloaded_archive_result_reports_its_original_catalog_generation() {
    use crate::services::archive::ArchiveTaskDownload;

    with_overflow_backend(async |ctx| {
        let row = ctx.closed().await;
        let task = reviewed_result_task(ctx, row.identity().version()).await;
        let stable = task.identity().unwrap();
        let original = pin(ctx, stable).await.generation();
        ctx.publish(ctx.descriptor(&row, false, vec![]).await).await;
        let latest = ctx
            .with_archive(
                ctx.storage
                    .history_archive_catalog(ctx.resource, &ctx.archive_permit),
            )
            .await
            .unwrap();
        assert_ne!(latest.generation(), original);

        let runtime = ctx.storage.register_runtime().await.unwrap();
        let worker =
            task_reader_context(ctx, ctx.storage.clone().with_runtime_owner(runtime.owner()));
        let result = process_archive_request(&ctx.storage, &worker, &task).await;
        assert_eq!(
            result.status(),
            StorageTaskStatus::Succeeded,
            "summary: {:?}",
            result.summary()
        );
        ctx.storage.unregister_runtime(runtime).await.unwrap();
        let (session, runtime, owner) = replacement_reader(ctx).await;
        let download = ArchiveTaskDownload::read(&session, &ctx.subject, None, stable, owner)
            .await
            .unwrap();
        let document: serde_json::Value = serde_json::from_slice(download.bytes()).unwrap();
        assert_eq!(document["catalog_generation"], json!(original));
        ctx.storage.unregister_runtime(runtime).await.unwrap();
    })
    .await;
}

#[actix_web::test]
async fn replacement_worker_finishes_the_same_archive_after_lease_loss() {
    with_overflow_backend(async |ctx| {
        let source = ctx.closed().await.identity();
        let task = reviewed_result_task(ctx, source.version()).await;
        let lost = ctx
            .storage
            .claim_next_task(
                StorageTaskClaimRequest::new(
                    TaskWorkerId::generate(),
                    StorageTaskLeaseDuration::from_milliseconds(1000).unwrap(),
                )
                .with_kinds(TaskWorkerKinds::new(&[StorageTaskKind::ArchiveQuery]).unwrap()),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(lost.task().identity(), task.identity());
        let execution = ctx
            .storage
            .admit_task_execution(StorageTaskExecutionAdmission::new(
                lost.lease().clone(),
                hubuum_task_core::TaskExecutionLimit::from_milliseconds(60000).unwrap(),
            ))
            .await
            .unwrap();
        ctx.storage
            .renew_task_lease(
                lost.lease().clone(),
                StorageTaskLeaseDuration::from_milliseconds(1).unwrap(),
            )
            .await
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        let requeued = ctx
            .storage
            .recover_expired_task_leases(100)
            .await
            .unwrap()
            .into_iter()
            .find(|t| t.id() == task.id())
            .unwrap();
        assert_eq!(requeued.status(), StorageTaskStatus::Queued);
        let runtime = ctx.storage.register_runtime().await.unwrap();
        let worker =
            task_reader_context(ctx, ctx.storage.clone().with_runtime_owner(runtime.owner()));
        let result = process_archive_request(&ctx.storage, &worker, &requeued).await;
        assert_eq!(
            result.status(),
            StorageTaskStatus::Succeeded,
            "summary: {:?}",
            result.summary()
        );
        assert_eq!(result.identity(), task.identity());
        assert_eq!(result.control().deadline(), execution.control().deadline());
        assert_eq!(result.attempt_count(), 2);
        ctx.storage.unregister_runtime(runtime).await.unwrap();
    })
    .await;
}

async fn park_delayed_archive(
    ctx: &TestContext,
    reply: ProviderReply,
) -> (
    StorageTask,
    VersionIdentity,
    DestinationId,
    Arc<DelayedRetrievals>,
) {
    let (source, point) = published(ctx).await;
    let HistoryArchivePoint::Exact { version } = point else {
        unreachable!()
    };
    let destination = source.reference().identity().destination();
    let requests = Arc::new(DelayedRetrievals {
        ready_at: Utc::now() + TimeDelta::minutes(15),
        issued: Default::default(),
    });
    let provider = DelayedArchiveProvider {
        store: ctx.storage.artifact_store(),
        requests: requests.clone(),
        reply,
    };
    let context = task_reader_context(ctx, ctx.storage.clone())
        .with_archive_retrieval_provider(destination, Arc::new(provider));
    let key = IdempotencyKey::new(prefix("delayed_archive_query")).unwrap();
    let task = submit_result_task(ctx, &context, version, key.clone()).await;
    let replay = submit_result_task(ctx, &context, version, key).await;
    assert_eq!(task.identity(), replay.identity());
    assert_eq!(
        requests.issued.len(),
        source.manifest().block_count() as usize
    );
    let runtime = ctx.storage.register_runtime().await.unwrap();
    let worker = task_reader_context(ctx, ctx.storage.clone().with_runtime_owner(runtime.owner()));
    let waiting = process_archive_request(&ctx.storage, &worker, &task).await;
    assert_eq!(
        waiting.status(),
        StorageTaskStatus::Waiting,
        "summary: {:?}",
        waiting.summary()
    );
    ctx.storage.unregister_runtime(runtime).await.unwrap();
    (waiting, version, destination, requests)
}

#[rstest]
#[case::original_collection(true)]
#[case::outside_collection(false)]
#[actix_web::test]
async fn provider_wait_audit_records_the_original_scope(#[case] visible: bool) {
    with_overflow_backend(async |ctx| {
        let (task, _, _, _) = park_delayed_archive(ctx, ProviderReply::At(Utc::now())).await;
        let events = request_audit_facts(
            ctx,
            task.identity().unwrap(),
            "lifecycle.data_request.provider_wait",
            visible.then_some(ctx.fixture.collection.id()),
        )
        .await;
        if visible {
            let [event] = events.as_slice() else {
                panic!("Expected one provider wait")
            };
            assert_eq!(event["scope"]["collection_uuid"], json!(ctx.resource));
            assert_eq!(
                event["attribution"]["initiator_principal_uuid"],
                json!(ctx.principal)
            );
            assert_eq!(event["operation_revision"], "3");
            assert!(event["availability"].is_null());
        } else {
            assert!(events.is_empty());
        }
    })
    .await;
}

#[actix_web::test]
async fn standard_worker_parks_delayed_archive_under_its_original_capture() {
    with_overflow_backend(async |ctx| {
        let (waiting, _, _, _) = park_delayed_archive(ctx, ProviderReply::At(Utc::now())).await;
        assert!(!waiting.has_lease());
        waiting
            .checkpoint()
            .unwrap()
            .validate_archive_retrieval(waiting.identity().unwrap())
            .unwrap();
        assert!(waiting.control().deadline().is_some());
        let runtime = ctx.storage.register_runtime().await.unwrap();
        let replacement =
            task_reader_context(ctx, ctx.storage.clone().with_runtime_owner(runtime.owner()));
        crate::tasks::run_standard_iteration_for_test(&replacement, TaskWorkerId::generate())
            .await
            .unwrap();
        let (still_waiting, _) = ctx
            .storage
            .get_task_access(waiting.id())
            .await
            .unwrap()
            .into_parts();
        assert_eq!(still_waiting.status(), StorageTaskStatus::Waiting);
        assert_eq!(still_waiting.attempt_count(), waiting.attempt_count());
        ctx.storage
            .request_task_cancellation(StorageTaskCancellationRequest::new(
                &waiting,
                EventContext::system(),
            ))
            .await
            .unwrap();
        ctx.storage.unregister_runtime(runtime).await.unwrap();
    })
    .await;
}

/// Reopen the provider's saved release time and verify its exact published
/// block. New clients share only the durable ticket and immutable store.
#[derive(Clone, Copy)]
enum ProviderReply {
    At(chrono::DateTime<Utc>),
    Direct,
    Unreachable,
}

struct DelayedRetrievals {
    ready_at: chrono::DateTime<Utc>,
    issued: IssuedBlocks,
}

enum IssuedBlocks {
    Memory(std::sync::Mutex<std::collections::BTreeSet<[u8; 32]>>),
    #[cfg(unix)]
    Directory(std::path::PathBuf),
}

impl Default for IssuedBlocks {
    fn default() -> Self {
        Self::Memory(Default::default())
    }
}

impl IssuedBlocks {
    #[cfg(unix)]
    fn path(root: &std::path::Path, block: &[u8; 32]) -> std::path::PathBuf {
        use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
        root.join(URL_SAFE_NO_PAD.encode(block))
    }

    fn record(&self, block: [u8; 32]) {
        match self {
            Self::Memory(ids) => assert!(ids.lock().unwrap().insert(block), "duplicate restore"),
            #[cfg(unix)]
            Self::Directory(root) => {
                std::fs::File::create_new(Self::path(root, &block))
                    .expect("dispatch each restore only once");
            }
        }
    }

    fn contains(&self, block: &[u8; 32]) -> bool {
        match self {
            Self::Memory(ids) => ids.lock().unwrap().contains(block),
            #[cfg(unix)]
            Self::Directory(root) => Self::path(root, block).try_exists().unwrap(),
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Memory(ids) => ids.lock().unwrap().len(),
            #[cfg(unix)]
            Self::Directory(root) => std::fs::read_dir(root).unwrap().count(),
        }
    }
}

struct DelayedArchiveProvider {
    requests: Arc<DelayedRetrievals>,
    store: Arc<dyn hubuum_artifacts::ArtifactStore>,
    reply: ProviderReply,
}

impl DelayedArchiveProvider {
    async fn source(
        &self,
        reference: &ArtifactReference,
    ) -> hubuum_artifacts::ArtifactResult<HistoryArchiveRetrievalSource> {
        let reader = hubuum_artifacts::ArtifactReader::open(self.store.as_ref(), reference).await?;
        Ok(HistoryArchiveRetrievalSource::new(
            reader.manifest().clone(),
        ))
    }

    fn binding(
        &self,
        source: &HistoryArchiveRetrievalSource,
        ordinal: u32,
    ) -> hubuum_artifacts::ArtifactResult<HistoryArchiveRetrievalBlock> {
        use sha2::{Digest, Sha256};
        let mut hash = Sha256::new();
        hash.update(source.reference().identity().artifact().as_bytes());
        hash.update(ordinal.to_be_bytes());
        source
            .block(
                ordinal,
                hash.finalize().into(),
                self.requests.ready_at.timestamp().to_be_bytes().to_vec(),
            )
            .map_err(|_| ArtifactError::Corrupt("Invalid delayed fixture block".into()))
    }
}

#[async_trait::async_trait]
impl hubuum_artifacts::ArchiveRetrievalProvider for DelayedArchiveProvider {
    async fn plan(
        &self,
        reference: &ArtifactReference,
    ) -> hubuum_artifacts::ArtifactResult<hubuum_storage_core::HistoryArchiveRetrievalPlan> {
        let source = self.source(reference).await?;
        hubuum_storage_core::HistoryArchiveRetrievalPlan::from_manifest(&source, |ordinal| {
            self.binding(&source, ordinal)
        })
    }

    async fn dispatch(
        &self,
        reference: &ArtifactReference,
        attempts: Vec<HistoryArchiveRetrievalAttempt>,
    ) -> hubuum_artifacts::ArtifactResult<Vec<hubuum_storage_core::HistoryArchiveDispatchReceipt>>
    {
        let source = self.source(reference).await?;
        let mut receipts = Vec::new();
        for attempt in attempts {
            assert!(attempt.matches(&self.binding(&source, attempt.block().ordinal())?));
            self.requests.issued.record(*attempt.physical_identity());
            receipts.push(
                attempt
                    .confirm_dispatch(HistoryArchiveRetrievalObservation::Restoring)
                    .unwrap(),
            );
        }
        if matches!(self.reply, ProviderReply::Unreachable) {
            // Every restore reached the provider, but the caller lost the response.
            return Err(ArtifactError::Backend("Dispatch reply lost".into()));
        }
        Ok(receipts)
    }

    async fn observe(
        &self,
        poll: &HistoryArchiveRetrievalPoll,
    ) -> hubuum_artifacts::ArtifactResult<HistoryArchiveRetrievalObservation> {
        let reference = poll.reference();
        let reader = hubuum_artifacts::ArtifactReader::open(self.store.as_ref(), reference).await?;
        let source = HistoryArchiveRetrievalSource::new(reader.manifest().clone());
        let bad_ticket = || ArtifactError::Corrupt("Invalid delayed provider ticket".into());
        let release = i64::from_be_bytes(poll.ticket().try_into().map_err(|_| bad_ticket())?);
        let ready_at = chrono::DateTime::from_timestamp(release, 0).ok_or_else(bad_ticket)?;
        if !poll.matches(&self.binding(&source, poll.ordinal())?) {
            return Err(bad_ticket());
        }
        if !self.requests.issued.contains(poll.physical_identity()) {
            return Ok(HistoryArchiveRetrievalObservation::Archived);
        }
        let now = match self.reply {
            ProviderReply::Direct => return Ok(HistoryArchiveRetrievalObservation::Direct),
            ProviderReply::At(now) => now,
            ProviderReply::Unreachable => {
                return Err(ArtifactError::Backend(
                    "Delayed provider connection lost".into(),
                ));
            }
        };
        Ok(if now < ready_at {
            HistoryArchiveRetrievalObservation::Restoring
        } else {
            HistoryArchiveRetrievalObservation::Temporary {
                until: ready_at + TimeDelta::hours(1),
            }
        })
    }
}

#[rstest]
#[case::acknowledged(ProviderReply::At(Utc::now()))]
#[case::lost_reply(ProviderReply::Unreachable)]
#[actix_web::test]
async fn cancelling_the_dispatch_owner_preserves_an_already_joined_archive_task(
    #[case] reply: ProviderReply,
) {
    use crate::services::archive::{ArchiveTaskDownload, reconcile_archive_retrieval};
    use hubuum_artifacts::ArchiveRetrievalProvider;

    with_overflow_backend(async |ctx| {
        let (waiting, version, destination, requests) = park_delayed_archive(ctx, reply).await;
        let operator = pin_operator(ctx);
        let target = StorageRecordIdentity::new(ctx.resource, version);
        let inventory = || operator.history_archive_copy_history(target, ctx.permit.fence());
        let original = inventory().await.unwrap();
        let blocks = requests.issued.len();
        assert!(blocks > 0);
        assert_eq!(original.retrieval_attempts().len(), blocks);

        let provider = Arc::new(DelayedArchiveProvider {
            requests: requests.clone(),
            store: ctx.storage.artifact_store(),
            reply: ProviderReply::Direct,
        });
        let api = task_reader_context(ctx, ctx.storage.clone())
            .with_archive_retrieval_provider(destination, provider.clone());
        let key = IdempotencyKey::new(prefix("joined_archive_consumer")).unwrap();
        let other = submit_result_task(ctx, &api, version, key.clone()).await;
        let stable = other.identity().unwrap();
        assert_ne!(waiting.identity(), Some(stable));
        let check_survivor = async |expected: HistoryArchiveRetrievalState| {
            let id = uuid::Uuid::from_bytes(*stable.as_bytes());
            let status = HistoryArchiveQuery::retrieval_status(
                &api,
                &ctx.subject,
                None,
                id,
                ctx.archive_work.as_ref().unwrap(),
            )
            .await
            .unwrap();
            assert_eq!(status.capture_id(), id);
            assert_eq!(status.state(), expected);
            assert_eq!(
                inventory().await.unwrap().retrieval_attempts(),
                original.retrieval_attempts()
            );
            assert_eq!(requests.issued.len(), blocks);
        };
        check_survivor(HistoryArchiveRetrievalState::Waiting).await;
        let replay = submit_result_task(ctx, &api, version, key).await;
        assert_eq!(replay.identity(), Some(stable));
        check_survivor(HistoryArchiveRetrievalState::Waiting).await;

        let cancelled = ctx
            .storage
            .request_task_cancellation(StorageTaskCancellationRequest::new(
                &waiting,
                EventContext::system(),
            ))
            .await
            .unwrap();
        assert_eq!(cancelled.task().status(), StorageTaskStatus::Cancelled);
        check_survivor(HistoryArchiveRetrievalState::Waiting).await;

        // Observe every original ticket before the worker can claim the queued survivor.
        let (worker, runtime, owner) = replacement_reader(ctx).await;
        let storage = storage_handle(&worker);
        for _ in 0..blocks {
            let observed =
                reconcile_archive_retrieval(&storage, destination, owner.permit(), async |poll| {
                    assert!(original.retrieval_attempts().contains(&poll.attempt()));
                    provider.observe(poll).await
                })
                .await
                .unwrap();
            assert_eq!(observed, Some(HistoryArchiveRetrievalObservation::Direct));
        }
        check_survivor(HistoryArchiveRetrievalState::Readable { until: None }).await;
        let worker = worker.with_archive_retrieval_provider(destination, provider);
        let finished = process_archive_request(&ctx.storage, &worker, &other).await;
        assert_eq!(finished.identity(), Some(stable));
        assert_eq!(finished.status(), StorageTaskStatus::Succeeded);
        let output = ArchiveTaskDownload::read(&worker, &ctx.subject, None, stable, owner)
            .await
            .unwrap();
        let document: serde_json::Value = serde_json::from_slice(output.bytes()).unwrap();
        assert_eq!(document["row"]["version"], json!(version));
        assert_eq!(document["capture_id"], json!(stable));
        let cancelled_output = ctx
            .with_archive(ctx.storage.history_archive_task_result(
                waiting.identity().unwrap(),
                ctx.principal,
                &ctx.archive_permit,
            ))
            .await
            .unwrap();
        assert!(cancelled_output.is_none());
        let after = inventory().await.unwrap();
        assert_eq!(after.retrieval_attempts(), original.retrieval_attempts());
        assert_eq!(after.result_copies().len(), 1);
        assert_eq!(requests.issued.len(), blocks);
        ctx.storage.unregister_runtime(runtime).await.unwrap();
    })
    .await;
}

#[actix_web::test]
async fn lost_dispatch_reply_preserves_the_observed_attempt_for_a_later_task() {
    with_overflow_backend(async |ctx| {
        let (waiting, version, destination, requests) =
            park_delayed_archive(ctx, ProviderReply::Unreachable).await;
        let operator = pin_operator(ctx);
        let target = StorageRecordIdentity::new(ctx.resource, version);
        let inventory = || operator.history_archive_copy_history(target, ctx.permit.fence());
        let original = inventory().await.unwrap();
        let blocks = requests.issued.len();
        assert!(blocks > 0);
        assert_eq!(original.retrieval_attempts().len(), blocks);

        let cancelled = ctx
            .storage
            .request_task_cancellation(StorageTaskCancellationRequest::new(
                &waiting,
                EventContext::system(),
            ))
            .await
            .unwrap();
        assert_eq!(cancelled.task().status(), StorageTaskStatus::Cancelled);

        // With no consumers left, direct readability would settle a confirmed
        // dispatch. A lost reply must leave the original attempt charged.
        let runtime = ctx.storage.register_runtime().await.unwrap();
        let provider = Arc::new(DelayedArchiveProvider {
            requests: requests.clone(),
            store: ctx.storage.artifact_store(),
            reply: ProviderReply::Direct,
        });
        let worker =
            task_reader_context(ctx, ctx.storage.clone().with_runtime_owner(runtime.owner()))
                .with_archive_retrieval_provider(destination, provider.clone());
        let worker_id = TaskWorkerId::generate();
        let poll = || crate::tasks::run_standard_iteration_for_test(&worker, worker_id);
        for _ in 0..blocks {
            assert!(poll().await.unwrap());
        }
        assert!(!poll().await.unwrap());
        assert_eq!(
            inventory().await.unwrap().retrieval_attempts(),
            original.retrieval_attempts()
        );

        let api = task_reader_context(ctx, ctx.storage.clone())
            .with_archive_retrieval_provider(destination, provider);
        let key = IdempotencyKey::new(prefix("late_archive_consumer")).unwrap();
        let later = submit_result_task(ctx, &api, version, key).await;
        assert_ne!(later.identity(), waiting.identity());
        let status = HistoryArchiveQuery::retrieval_status(
            &api,
            &ctx.subject,
            None,
            uuid::Uuid::from_bytes(*later.identity().unwrap().as_bytes()),
            ctx.archive_work.as_ref().unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(
            status.state(),
            HistoryArchiveRetrievalState::Readable { until: None }
        );
        let finished = process_archive_request(&ctx.storage, &worker, &later).await;
        assert_eq!(finished.status(), StorageTaskStatus::Succeeded);
        assert!(finished.discovery_state().output_present());
        let after = inventory().await.unwrap();
        assert_eq!(after.retrieval_attempts(), original.retrieval_attempts());
        assert_eq!(after.result_copies().len(), 1);
        assert_eq!(requests.issued.len(), blocks);
        ctx.storage.unregister_runtime(runtime).await.unwrap();
    })
    .await;
}

async fn publish_multiple_blocks(
    ctx: &TestContext,
) -> (HistoryArchiveRetrievalSource, HistoryArchivePoint) {
    use sha2::{Digest, Sha256};
    use std::fmt::Write;

    // Keep the actual compressed publication larger than one segment block.
    let mut description = String::new();
    for index in 0_u32..4096 {
        for byte in Sha256::digest(index.to_be_bytes()) {
            write!(description, "{byte:02x}").unwrap();
        }
    }
    ctx.storage
        .collection_store()
        .update_collection(
            ctx.fixture.collection.id(),
            StorageCollectionUpdate::new(None, Some(description)),
            &EventContext::system(),
        )
        .await
        .unwrap()
        .into_value();
    let published = published(ctx).await;
    assert!(published.0.manifest().block_count() > 1);
    published
}

#[actix_web::test]
async fn a_late_retrieval_conflict_rolls_back_task_and_earlier_block_reservations() {
    with_overflow_backend(async |ctx| {
        let (source, point) = publish_multiple_blocks(ctx).await;
        let count = source.manifest().block_count();
        let provider = DelayedArchiveProvider {
            store: ctx.storage.artifact_store(),
            requests: Arc::new(DelayedRetrievals {
                ready_at: Utc::now(),
                issued: Default::default(),
            }),
            reply: ProviderReply::At(Utc::now()),
        };
        let last = provider.binding(&source, count - 1).unwrap();
        let original = ctx.query(point.clone()).await;
        original
            .reserve_retrieval(&ctx.context, &ctx.subject, None, last.clone())
            .await
            .unwrap();
        let generation = ctx
            .with_archive(
                ctx.storage
                    .history_archive_catalog(ctx.resource, &ctx.archive_permit),
            )
            .await
            .unwrap()
            .generation();
        let task = submission(ctx, &prefix("atomic_archive_enrollment"), &point);
        let submit = async |conflict| {
            let plan = HistoryArchiveRetrievalPlan::from_manifest(&source, |ordinal| {
                if conflict && ordinal == count - 1 {
                    return Ok(source
                        .block(
                            ordinal,
                            *last.physical_identity(),
                            b"changed-ticket".to_vec(),
                        )
                        .unwrap());
                }
                provider.binding(&source, ordinal)
            })
            .unwrap();
            let capture = HistoryArchiveCaptureRequest::with_default_lifetime(
                ctx.principal,
                HistoryArchiveSelection::new(
                    StorageBackupHistorySection::CollectionHistory,
                    ctx.resource,
                    point.clone(),
                ),
                generation,
            );
            let reviewed = ctx
                .with_archive(
                    ctx.storage
                        .review_history_archive_task(capture, &ctx.archive_permit),
                )
                .await
                .unwrap();
            ctx.with_archive(
                ctx.storage.admit_history_archive_task(
                    reviewed
                        .with_retrieval(plan)
                        .into_admission(task.clone())
                        .unwrap(),
                    &ctx.archive_permit,
                ),
            )
            .await
        };
        assert_eq!(
            submit(true).await.unwrap_err().kind(),
            StorageErrorKind::Conflict
        );
        let (outcome, grants) = submit(false).await.unwrap().into_parts();
        assert!(matches!(
            outcome,
            StorageTaskSubmissionOutcome::CreatedReady(_)
        ));
        assert_eq!(grants.len(), count as usize - 1);
        let (duplicate, repeated) = submit(false).await.unwrap().into_parts();
        assert!(matches!(
            duplicate,
            StorageTaskSubmissionOutcome::DuplicateAvailable(_)
        ));
        assert!(repeated.is_empty());
    })
    .await;
}

#[actix_web::test]
async fn replacement_worker_delivers_a_due_archive_wait_after_logout() {
    use crate::services::archive::ArchiveTaskDownload;
    use hubuum_storage_postgres::test_support::{IsolatedRestoreTarget, age_isolated_archive_wait};

    let runtime_url = crate::test_support::archive_test_runtime_database_url();
    let migration_url = crate::test_support::archive_test_migration_database_url();
    let isolated = IsolatedRestoreTarget::new(
        &migration_url,
        &hubuum_storage_postgres::test_support::integration_test_database_url(),
    )
    .unwrap();
    let pool = crate::test_support::postgres_test_pool(&migration_url, 2);
    with_isolated_archive_backend(StorageBackendKind::Postgres, &runtime_url, async |ctx| {
        let (waiting, version, destination, requests) =
            park_delayed_archive(ctx, ProviderReply::At(Utc::now())).await;
        let ready_at = requests.ready_at;
        let stable = waiting.identity().unwrap();
        let worker_for = |runtime: &RuntimeRegistration, destination, reply| {
            let storage = ctx.storage.clone().with_runtime_owner(runtime.owner());
            let observer = DelayedArchiveProvider {
                store: storage.artifact_store(),
                requests: requests.clone(),
                reply,
            };
            task_reader_context(ctx, storage)
                .with_archive_retrieval_provider(destination, Arc::new(observer))
        };
        let revoked = ctx
            .storage
            .revoke_token(StorageTokenRevoke::new(
                waiting.scope_snapshot().token_id().unwrap(),
                ctx.user.principal_id,
                EventContext::system(),
            ))
            .await
            .unwrap()
            .into_value();
        assert_eq!(revoked.count(), 1);
        // A worker for a different store cannot spend the original poll.
        // The matching worker observes the exact block still restoring, then stops.
        let runtime = ctx.storage.register_runtime().await.unwrap();
        for store in [DestinationId::generate(), destination] {
            let worker = worker_for(
                &runtime,
                store,
                ProviderReply::At(ready_at - TimeDelta::minutes(1)),
            );
            let worked =
                crate::tasks::run_standard_iteration_for_test(&worker, TaskWorkerId::generate())
                    .await
                    .unwrap();
            assert_eq!(worked, store == destination);
        }
        ctx.storage.unregister_runtime(runtime).await.unwrap();
        age_isolated_archive_wait(
            &pool,
            &isolated,
            stable,
            HistoryArchiveRetrievalObservation::Restoring,
            1,
        )
        .await
        .unwrap();

        let runtime = ctx.storage.register_runtime().await.unwrap();
        let worker = worker_for(&runtime, destination, ProviderReply::Unreachable);
        let retry = process_archive_request(&ctx.storage, &worker, &waiting).await;
        assert_eq!(retry.status(), StorageTaskStatus::Waiting);
        assert_eq!(retry.checkpoint(), waiting.checkpoint());
        assert_eq!(retry.control().deadline(), waiting.control().deadline());
        assert_eq!(
            request_audit_facts(
                ctx,
                stable,
                "lifecycle.data_request.provider_wait",
                Some(ctx.fixture.collection.id())
            )
            .await
            .len(),
            1,
            "rechecking the original provider wait must preserve its first audit fact"
        );
        assert!(
            request_audit_facts(
                ctx,
                stable,
                "lifecycle.data_request.preparing",
                Some(ctx.fixture.collection.id())
            )
            .await
            .is_empty(),
            "a parked worker has not started processing a readable source"
        );
        ctx.storage.unregister_runtime(runtime).await.unwrap();
        age_isolated_archive_wait(
            &pool,
            &isolated,
            stable,
            HistoryArchiveRetrievalObservation::Unavailable,
            2,
        )
        .await
        .unwrap();

        let runtime = ctx.storage.register_runtime().await.unwrap();
        let worker = worker_for(&runtime, destination, ProviderReply::At(ready_at));
        let finished = process_archive_request(&ctx.storage, &worker, &retry).await;
        assert_eq!(
            finished.status(),
            StorageTaskStatus::Succeeded,
            "summary: {:?}",
            finished.summary()
        );
        let facts = request_audit_facts(
            ctx,
            stable,
            "lifecycle.data_request.preparing",
            Some(ctx.fixture.collection.id()),
        )
        .await;
        let [preparing] = facts.as_slice() else {
            panic!("expected one resumed preparation fact")
        };
        assert_eq!(preparing["operation_revision"], "4");
        assert_eq!(finished.identity(), Some(stable));
        assert_eq!(finished.control().deadline(), waiting.control().deadline());
        assert_eq!(finished.attempt_count(), waiting.attempt_count() + 2);
        ctx.storage.unregister_runtime(runtime).await.unwrap();

        let (session, runtime, owner) = replacement_reader(ctx).await;
        let result = ArchiveTaskDownload::read(&session, &ctx.subject, None, stable, owner)
            .await
            .unwrap();
        assert_eq!(
            result.expires_at() - result.ready_at(),
            TimeDelta::hours(48)
        );
        assert!(result.expires_at() > ready_at + TimeDelta::hours(1));
        let document: serde_json::Value = serde_json::from_slice(result.bytes()).unwrap();
        assert_eq!(document["row"]["version"], json!(version));
        assert_eq!(document["capture_id"], json!(stable));
        ctx.storage.unregister_runtime(runtime).await.unwrap();
    })
    .await;
}

#[rstest]
#[case::complete(false)]
#[case::integrity_failure(true)]
#[actix_web::test]
async fn archive_finalization_rollback_keeps_its_unpublished_copy_in_erasure_inventory(
    #[case] corrupt: bool,
) {
    let runtime_url = crate::test_support::archive_test_runtime_database_url();
    with_isolated_archive_backend(StorageBackendKind::Postgres, &runtime_url, async |ctx| {
        let row = ctx.closed().await;
        let source = row.identity();
        if corrupt {
            ctx.publish(ctx.descriptor(&row, true, Vec::new()).await)
                .await;
        }
        let task = reviewed_result_task(ctx, source.version()).await;
        let claimed = claim_archive_task(ctx, &task).await;
        let stable = task.identity().unwrap();
        let (worker, runtime, owner) = replacement_reader(ctx).await;
        let HistoryArchiveResumption::Read(read) = HistoryArchiveQuery::resume_retrieval(
            &worker,
            &ctx.subject,
            None,
            uuid::Uuid::from_bytes(*stable.as_bytes()),
            owner,
        )
        .await
        .unwrap() else {
            panic!("expected the reviewed source")
        };
        let staged = read
            .stage_task_result(&worker, &ctx.subject, None, &claimed)
            .await
            .unwrap();
        let reference = staged.sealed_result().reference();
        let failure = PostgresFaultController::failing(PostgresFaultPoint::TaskFinalizeAfterEvent);
        let outcome = failure
            .run(staged.publish(&worker, &ctx.subject, None, &claimed, 172_800))
            .await;
        let error = outcome.expect_err("the injected failure must roll back the task");
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            failure.wait_until_reached(),
        )
        .await
        .unwrap_or_else(|_| {
            panic!("publication failed before reaching the terminal event: {error}")
        });
        let result = ctx
            .with_archive(ctx.storage.history_archive_task_result(
                stable,
                ctx.principal,
                &ctx.archive_permit,
            ))
            .await
            .unwrap();
        for name in [
            "lifecycle.archive.integrity_failed",
            "lifecycle.data_request.ready",
        ] {
            assert!(
                request_audit_facts(ctx, stable, name, Some(ctx.fixture.collection.id()))
                    .await
                    .is_empty(),
                "{name} survived a rolled-back archive result"
            );
        }
        assert!(result.is_none());
        assert!(
            ctx.storage
                .artifact_store()
                .published_manifest(&reference)
                .await
                .is_err()
        );
        let copies = pin_operator(ctx)
            .history_archive_copy_history(source, ctx.permit.fence())
            .await
            .unwrap();
        assert!(
            copies
                .result_copies()
                .contains(&reference.identity().artifact())
        );
        ctx.storage.unregister_runtime(runtime).await.unwrap();
    })
    .await;
}

#[actix_web::test]
async fn published_archive_result_is_bound_to_its_principal_after_input_expiry() {
    use crate::services::archive::ArchiveTaskDownload;
    with_overflow_backend(async |ctx| {
        let row = ctx.closed().await;
        let point = HistoryArchivePoint::Exact {
            version: row.identity().version(),
        };
        let cutoff = Utc::now() + TimeDelta::seconds(15);
        let request = HistoryArchiveCaptureRequest::new(
            ctx.principal,
            HistoryArchiveSelection::new(
                StorageBackupHistorySection::CollectionHistory,
                ctx.resource,
                point.clone(),
            ),
            HistoryArchiveCatalogGeneration::default(),
            cutoff,
        );
        let review = ctx
            .with_archive(
                ctx.storage
                    .review_history_archive_task(request, &ctx.archive_permit),
            )
            .await
            .unwrap();
        let admission = review
            .into_admission(submission(ctx, &prefix("retained_result"), &point))
            .unwrap();
        let StorageTaskSubmissionOutcome::CreatedReady(task) = ctx
            .with_archive(
                ctx.storage
                    .admit_history_archive_task(admission, &ctx.archive_permit),
            )
            .await
            .unwrap()
            .into_parts()
            .0
        else {
            panic!("expected a new archive task")
        };
        let stable = task.identity().unwrap();
        let capture = uuid::Uuid::from_bytes(*stable.as_bytes());
        let lookup = |principal| {
            ctx.with_archive(ctx.storage.history_archive_task_result(
                stable,
                principal,
                &ctx.archive_permit,
            ))
        };
        assert!(lookup(ctx.principal).await.unwrap().is_none());
        let claimed = claim_archive_task(ctx, &task).await;
        let (worker, runtime, owner) = replacement_reader(ctx).await;
        let HistoryArchiveResumption::Read(read) =
            HistoryArchiveQuery::resume_retrieval(&worker, &ctx.subject, None, capture, owner)
                .await
                .unwrap()
        else {
            panic!("expected the reviewed archive source")
        };
        let staged = read
            .stage_task_result(&worker, &ctx.subject, None, &claimed)
            .await
            .unwrap();
        let reference = staged.sealed_result().reference();
        let status = staged
            .publish(&worker, &ctx.subject, None, &claimed, 48 * 3600)
            .await
            .unwrap();
        assert_eq!(status, crate::models::TaskStatus::Succeeded);
        ctx.storage.unregister_runtime(runtime).await.unwrap();
        if let Ok(remaining) = (cutoff - Utc::now()).to_std() {
            tokio::time::sleep(remaining).await;
        }
        assert!(
            lookup(PrincipalIdentity::generate())
                .await
                .unwrap()
                .is_none()
        );
        let kept = lookup(ctx.principal).await.unwrap().unwrap();
        assert_eq!(kept.reference(), &reference);
        assert_eq!(kept.expires_at() - kept.ready_at(), TimeDelta::hours(48));

        let (session, runtime, owner) = replacement_reader(ctx).await;
        let download = ArchiveTaskDownload::read(&session, &ctx.subject, None, stable, owner)
            .await
            .unwrap();
        assert_eq!(
            (download.ready_at(), download.expires_at()),
            (kept.ready_at(), kept.expires_at())
        );
        let result: serde_json::Value = serde_json::from_slice(download.bytes()).unwrap();
        assert_eq!(result["capture_id"], json!(capture));
        assert_eq!(result["row"]["version"], json!(row.identity().version()));
        ctx.storage.unregister_runtime(runtime).await.unwrap();

        let current_only = prefix("archive_download_renamed");
        rename(ctx, &current_only).await;
        let (session, runtime, owner) = replacement_reader(ctx).await;
        let session = reader_for_name(ctx, &session, current_only);
        assert!(matches!(
            ArchiveTaskDownload::read(&session, &ctx.subject, None, stable, owner).await,
            Err(ApiError::Forbidden(_))
        ));
        ctx.storage.unregister_runtime(runtime).await.unwrap();
    })
    .await;
}
