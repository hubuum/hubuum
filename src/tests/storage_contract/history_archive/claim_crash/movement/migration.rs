//! Reopen the verified source and reuse the original queued migration assignment.
use super::*;
use crate::extractors::AdminAccess;
use crate::services::deletion_recovery::history_policy;
use crate::services::history::segments::SegmentTimelineBudget;
use crate::services::identity::get_user;
use hubuum_storage_core::{HistoryWarmMigrationPublication, StorageTaskExecutionAdmission};
use hubuum_task_core::{TaskExecutionContext, TaskExecutionLimit};
use std::time::Duration;

#[rstest::rstest]
#[case::hot(false)]
#[case::retired(true)]
#[actix_web::test]
async fn warm_migration_reuses_the_original_assignment_after_reopening_both_stores(
    #[case] retired: bool,
) {
    let observations = Arc::new(Observations::default());
    let storage = StorageHandle::from_registered_backend_with_observer(
        MemoryStorage::new(),
        observations.clone(),
    );
    let fixture = Fixture::with_storage(storage.clone()).await;
    fs::DirBuilder::new()
        .mode(0o700)
        .create(fixture.root.join("provider"))
        .unwrap();
    verify_durable_assignment(&fixture, storage, retired, None, &observations).await;
}

pub(super) async fn verify_durable_assignment(
    fixture: &Fixture,
    runtime: StorageHandle,
    retired: bool,
    database: Option<&PostgresPool>,
    observations: &Observations,
) {
    let root = fixture.root.canonicalize().unwrap();
    let mut source =
        archive_source_for_policy(runtime.clone(), &root, Some(fixture), TimeDelta::hours(1)).await;
    let old = source.location.destination();
    let replacement = Destination::new(DestinationId::generate(), prefix("replacement")).unwrap();
    let new_root = super::super::super::filesystem::ArchiveRoot::create();
    let new_store = FilesystemArtifactStore::open(&new_root.0).await.unwrap();
    new_store.register_destination(&replacement).await.unwrap();
    let replacement = replacement.id();
    let source_binding = format!("{}={}", String::from(old), root.join("provider").display())
        .parse()
        .unwrap();
    let replacement_binding = format!("{}={}", String::from(replacement), new_root.0.display())
        .parse()
        .unwrap();
    let user = owner_user(&runtime, &source.fixture).await;
    let policy = Arc::new(MockTreetopBackend::new());
    policy.add_admin_rule(source.fixture.owned_group.as_ref().unwrap().id().id());
    policy.add_rule(MockAllowRule {
        group_id: source.fixture.owned_group.as_ref().unwrap().id().id(),
        action: crate::models::Permissions::ReadCollection,
        resource_kind: ResourceKind::Collection,
        resource_id: None,
        attrs: ResourceFields {
            collection_id: Some(source.fixture.collection.id().id()),
            ..Default::default()
        },
    });
    let context = AppContext::new(source.storage.clone(), policy);
    let principal = match runtime
        .resolve_logical_identity(StorageIdentityTarget::Principal(user.principal_id))
        .await
        .unwrap()
        .subject()
        .unwrap()
    {
        StorageIdentitySubject::Principal { identity } => identity.known_identity().unwrap(),
        _ => panic!("missing human principal identity"),
    };
    let row = source.capture.hot().unwrap();
    let selection: HistoryArchiveMigrationSelection = serde_json::from_value(json!({
        "window": HistoryArchiveCatalogWindow::new(row.identity().resource(), row.valid_from(), row.valid_to().unwrap()).unwrap(),
        "source": old,
        "replacement": replacement,
    })).unwrap();
    if retired {
        settle_reader(&source.storage, source.owner.take().unwrap()).await;
        let original = context
            .clone()
            .with_history_archive_filesystems(Some(&source_binding), &[])
            .await
            .unwrap();
        measurement::publish_and_retire(fixture, &source, &original).await;
    } else {
        let drained = ClaimedFilesystemHistory::drain(
            &source.storage,
            &source.store,
            source.owner.take().unwrap(),
            source.capture.clone(),
            source.location.clone(),
        )
        .await
        .unwrap();
        drained.settle().await.unwrap();
    }
    // The reviewed version closed under the old policy. Switch its effective
    // destination using the same retrospective preview and apply as an administrator.
    let replaced = context
        .clone()
        .with_history_archive_filesystems(
            Some(&replacement_binding),
            std::slice::from_ref(&source_binding),
        )
        .await
        .unwrap();
    let storage = &source.storage;
    let admin = AdminAccess {
        user: crate::tasks::history::run(storage, get_user(&replaced, user.id.id()))
            .await
            .unwrap(),
    };
    let key = HistoryPolicyKey::new(
        StorageIdentityHistoryKind::Collection,
        HistoryPolicyScope::Collection {
            identity: row.identity().resource(),
        },
    )
    .unwrap();
    let snapshot = runtime.capture_history_lifecycle().await.unwrap();
    let change = HistoryPolicyChange::new(
        key,
        snapshot
            .control()
            .authority()
            .policies()
            .current_revision(key),
        HistoryPolicyBinding::Indefinite,
        HistoryPolicyApplication::Retrospective {
            closed_through: row.valid_to().unwrap(),
        },
    )
    .unwrap()
    .with_warm_archive(HistoryWarmArchiveBinding::Archive {
        destination: replacement,
        trigger: HistoryExpiryTrigger::Age {
            age_seconds: HistoryRetentionSeconds::new(0).unwrap(),
            deleted_age_seconds: None,
        },
    })
    .unwrap();
    let review = crate::tasks::history::run(
        storage,
        history_policy::preview(&replaced, &admin, change.clone()),
    )
    .await
    .unwrap();
    crate::tasks::history::run(
        storage,
        history_policy::apply(
            &replaced,
            &admin,
            &fixture.options(),
            HistoryPolicyApplyRequest::new(change, Some(review.reference().clone())),
        ),
    )
    .await
    .unwrap();

    let application = storage.admit_application_work().await.unwrap();
    let owner = storage
        .run_in_scope(
            StorageExecutionScope::default().with_application_access(application),
            storage.admit_history_archive_execution(),
        )
        .await
        .unwrap();
    let permit = owner.permit();
    let catalog = storage
        .run_in_scope(
            permit.execution_scope().clone(),
            storage.history_archive_catalog(selection.window().resource(), permit),
        )
        .await
        .unwrap();
    let fence = permit.application().fence();
    let preview = selection.preview(&catalog, fence).unwrap();
    let plan = selection
        .confirm(&catalog, fence, preview.fingerprint())
        .unwrap();
    let settled = observations.settlements() + 2;
    let submit = async || {
        let reopened = context
            .clone()
            .with_history_retention(fixture.options())
            .with_history_archive_filesystems(
                Some(&replacement_binding),
                std::slice::from_ref(&source_binding),
            )
            .await
            .unwrap();
        let (origin, server) = http::listen(reopened);
        let handle = server.handle();
        let serving = actix_web::rt::spawn(server);
        let response = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(30))
            .build()
            .unwrap()
            .post(format!(
                "{origin}/api/v1/admin/history-lifecycle/warm-migration-runs"
            ))
            .bearer_auth(&user.raw_token)
            .json(&json!({"selection":selection, "fingerprint":preview.fingerprint()}))
            .send()
            .await
            .unwrap();
        let status = response.status();
        let body = response.bytes().await.unwrap();
        // Each replica owns its response until its publication driver drains.
        // Keep both Actix runtimes alive until both owners are released.
        observations.wait_for_settlements(settled).await;
        handle.stop(true).await;
        serving.await.unwrap().unwrap();
        assert!(
            matches!(
                status,
                reqwest::StatusCode::ACCEPTED | reqwest::StatusCode::OK
            ),
            "{status} {}",
            String::from_utf8_lossy(&body)
        );
        (
            status,
            serde_json::from_slice::<http::Reference>(&body).unwrap().id,
        )
    };
    let (first, second) = tokio::join!(submit(), submit());
    assert_ne!(first.0, second.0);
    assert_eq!(first.1, second.1);
    let stored = storage
        .run_in_scope(
            permit.execution_scope().clone(),
            storage.get_task_access(first.1),
        )
        .await
        .unwrap()
        .into_parts()
        .0;
    let assignment = HistoryWarmMigrationTask::decode(stored.request_payload().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(assignment.selection(), selection);
    assert_eq!(
        assignment.sources().collect::<Vec<_>>(),
        plan.sources().members()
    );
    assert_eq!(assignment.principal(), principal);
    // A replica can propose a fresh output after losing the admission response.
    // The queue must still return the original task and its chosen publisher.
    let submission = replaced
        .history_archive_readers()
        .prepare_migration_submission(
            user.principal_id,
            principal,
            &plan,
            &mut SegmentTimelineBudget::default(),
        )
        .await
        .unwrap();
    assert_ne!(submission.output().location(), assignment.location());
    let replay = storage
        .run_in_scope(
            permit.execution_scope().clone(),
            storage.submit_history_warm_migration_task(submission, permit),
        )
        .await
        .unwrap();
    assert!(!replay.created());
    assert_eq!(replay.task().id(), stored.id());
    assert_eq!(replay.task().request_payload(), stored.request_payload());
    for destination in [old, replacement] {
        let references = fixture
            .storage
            .review_history_archive_destination(destination, fence)
            .await
            .unwrap();
        assert!(references.contains(ArchiveDestinationReference::MovementTask));
    }
    let reopen = async |binding| {
        AppContext::new(storage.clone(), Arc::new(MockTreetopBackend::new()))
            .with_history_archive_filesystems(Some(binding), std::slice::from_ref(&source_binding))
            .await
            .unwrap()
    };
    let original = reopen(&replacement_binding)
        .await
        .history_archive_readers()
        .bound_migration_intent(&assignment)
        .await
        .unwrap();
    let retry = reopen(&replacement_binding)
        .await
        .history_archive_readers()
        .bound_migration_intent(&assignment)
        .await
        .unwrap();
    assert_eq!(original.encode().unwrap(), retry.encode().unwrap());
    let other_root = super::super::super::filesystem::ArchiveRoot::create();
    let other_store = FilesystemArtifactStore::open(&other_root.0).await.unwrap();
    other_store
        .register_destination(&Destination::new(replacement, "substituted").unwrap())
        .await
        .unwrap();
    let other_binding = format!("{}={}", String::from(replacement), other_root.0.display())
        .parse()
        .unwrap();
    assert!(matches!(
        reopen(&other_binding)
            .await
            .history_archive_readers()
            .bound_migration_intent(&assignment)
            .await,
        Err(ApiError::Conflict(_))
    ));
    let untouched = new_store.inspect_destination(replacement).await.unwrap();
    assert_eq!(
        serde_json::to_value(untouched).unwrap()["attempt_indexes"],
        0
    );
    let poll = StorageTaskClaimRequest::new(
        TaskWorkerId::generate(),
        StorageTaskLeaseDuration::from_milliseconds(60_000).unwrap(),
    )
    .with_kinds(TaskWorkerKinds::new(&[StorageTaskKind::HistoryExpiry]).unwrap())
    .with_warm_archive_destination(Some(replacement));
    let claim = crate::tasks::history::run(storage, async {
        for unsupported in [
            poll,
            poll.with_warm_migration_source(DestinationId::generate()),
            poll.with_warm_migration_source(old)
                .with_warm_archive_destination(None),
        ] {
            assert!(storage.claim_next_task(unsupported).await?.is_none());
        }
        let claim = storage
            .claim_next_task(poll.with_warm_migration_source(old))
            .await?
            .unwrap();
        assert_eq!(claim.task().id(), stored.id());
        storage
            .admit_task_execution(StorageTaskExecutionAdmission::new(
                claim.lease().clone(),
                TaskExecutionLimit::from_milliseconds(60_000).unwrap(),
            ))
            .await?;
        Ok(claim)
    })
    .await
    .unwrap();
    let (execution, _stop) = TaskExecutionContext::new(Duration::from_secs(60)).unwrap();
    let scope = StorageExecutionScope::default()
        .with_application_access(storage.admit_application_work().await.unwrap())
        .with_task_execution(Some(execution))
        .with_task_lease(claim.lease().clone());
    let admit = async || {
        storage
            .run_in_scope(scope.clone(), storage.admit_history_archive_execution())
            .await
            .unwrap()
    };
    let replacement_context = reopen(&replacement_binding).await;
    let reserve = async |worker: &HistoryArchiveExecutionOwner| {
        let permit = worker.permit();
        storage
            .run_in_scope(permit.execution_scope().clone(), async {
                replacement_context
                    .history_archive_readers()
                    .reserve_warm_migration(
                        storage,
                        stored.identity().unwrap(),
                        &assignment,
                        permit,
                    )
                    .await
            })
            .await
    };
    let first_owner = admit().await;
    let first_attempt = reserve(&first_owner).await.unwrap();
    assert_eq!(
        first_attempt.attempt().intent().encoded(),
        original.encode().unwrap()
    );
    // Replaying a lost reservation response on the same lease cannot renew the deadline.
    let (_, record) = original_record(&source);
    let request = HistoryWarmMigrationAttemptRequest::new(
        stored.identity().unwrap(),
        HistoryWarmMigrationSources::from_frames(&plan, [record.archive_frame()]).unwrap(),
        first_attempt.attempt().intent().clone(),
    );
    let replay = storage
        .run_in_scope(
            first_owner.permit().execution_scope().clone(),
            storage.reserve_history_warm_migration_attempt(request, first_owner.permit()),
        )
        .await
        .unwrap();
    assert_eq!(replay.intent(), first_attempt.attempt().intent());
    assert_eq!(
        replay.task_deadline(),
        first_attempt.attempt().task_deadline()
    );
    let competing = admit().await;
    assert!(matches!(
        reserve(&competing).await,
        Err(ApiError::Conflict(_))
    ));
    settle_reader(storage, first_owner).await;
    let second_attempt = reserve(&competing).await.unwrap();
    assert_eq!(
        second_attempt.attempt().intent(),
        first_attempt.attempt().intent()
    );
    assert_eq!(
        second_attempt.attempt().task_deadline(),
        first_attempt.attempt().task_deadline()
    );
    let pending = fixture
        .storage
        .history_archive_copy_history(row.identity(), fence)
        .await
        .unwrap();
    assert!(
        pending
            .pending_publications()
            .contains(second_attempt.attempt().intent().digest())
    );
    for destination in [old, replacement] {
        assert!(
            fixture
                .storage
                .review_history_archive_destination(destination, fence)
                .await
                .unwrap()
                .contains(ArchiveDestinationReference::PendingPublication)
        );
    }
    let confirmed = storage
        .run_in_scope(
            competing.permit().execution_scope().clone(),
            second_attempt.publish(&replacement_context),
        )
        .await
        .unwrap();
    assert_eq!(confirmed.reference().identity(), assignment.location());
    let retry = reserve(&competing).await.unwrap();
    let republished = storage
        .run_in_scope(
            competing.permit().execution_scope().clone(),
            retry.publish(&replacement_context),
        )
        .await
        .unwrap();
    assert_eq!(republished.reference(), confirmed.reference());
    // A query admitted before cutover retains the exact original reference.
    let capture = async |point, generation| {
        let request = HistoryArchiveCaptureRequest::new(
            principal,
            HistoryArchiveSelection::new(
                StorageBackupHistorySection::CollectionHistory,
                row.identity().resource(),
                point,
            ),
            generation,
            Utc::now() + TimeDelta::hours(1),
        )
        .for_retained_read();
        storage
            .run_in_scope(
                permit.execution_scope().clone(),
                storage.capture_history_archive(request, permit),
            )
            .await
            .unwrap()
    };
    let exact = HistoryArchivePoint::Exact {
        version: row.identity().version(),
    };
    let earlier = capture(exact.clone(), catalog.generation()).await;
    assert_eq!(
        earlier
            .archive()
            .unwrap()
            .location()
            .identity()
            .destination(),
        old
    );
    let handoff = async |publication: &HistoryWarmMigrationPublication| {
        storage
            .run_in_scope(
                competing.permit().execution_scope().clone(),
                storage.handoff_history_warm_migration(publication),
            )
            .await
            .unwrap()
    };
    let generation = handoff(&confirmed).await;
    assert_eq!(generation.value(), catalog.generation().value() + 1);
    assert_eq!(handoff(&republished).await, generation);
    let copies = fixture
        .storage
        .history_archive_copy_history(row.identity(), fence)
        .await
        .unwrap();
    let old_location = earlier.archive().unwrap().location();
    for (store, location) in [
        (&source.store, old_location),
        (&new_store, confirmed.reference()),
    ] {
        let owner = copies
            .retirement_intent_digest(location)
            .expect("verified creation intent");
        let proof = store
            .retained_retirement_commitment(
                location,
                owner,
                *assignment.location().attempt().as_bytes(),
            )
            .await
            .expect("original issuing filesystem recognizes its retained owner");
        assert_ne!(proof, [0; 32]);
    }
    for (destination, obligation) in [
        (old, ArchiveDestinationReference::MigrationSourceRetirement),
        (
            replacement,
            ArchiveDestinationReference::VerifiedMigrationReplacement,
        ),
    ] {
        let review = fixture
            .storage
            .review_history_archive_destination(destination, fence)
            .await
            .unwrap();
        assert!(review.contains(obligation));
        assert!(!review.contains(ArchiveDestinationReference::PendingPublication));
    }
    for point in [
        exact,
        HistoryArchivePoint::AsOf {
            at: row.valid_from(),
        },
    ] {
        let after = capture(point.clone(), generation).await;
        if retired {
            assert!(after.hot().is_none());
            assert_eq!(after.authorization(), source.capture.authorization());
            let request = HistoryArchiveRequest::collection(
                row.collection().id(),
                point,
                Utc::now() + TimeDelta::hours(1),
            );
            super::super::retired_source::assert_archived_row(&replaced, &admin.user, request, row)
                .await;
        }
        assert_eq!(after.archive().unwrap().location(), confirmed.reference());
    }
    let original_capture = storage
        .run_in_scope(
            permit.execution_scope().clone(),
            storage.history_archive_capture(earlier.id(), principal, permit),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(original_capture.archive(), earlier.archive());
    let checkpoint = storage
        .run_in_scope(
            permit.execution_scope().clone(),
            storage.get_task_access(stored.id()),
        )
        .await
        .unwrap()
        .into_parts()
        .0;
    assert_eq!(
        checkpoint.checkpoint(),
        Some(&assignment.publication_checkpoint().unwrap())
    );
    settle_reader(storage, competing).await;
    // A new lease adopts the committed handoff. On PostgreSQL, also model a
    // queue restored to before the first lease while its protected receipt survives.
    crate::tasks::history::run(storage, async {
        assert!(
            storage
                .renew_task_lease(
                    claim.lease().clone(),
                    StorageTaskLeaseDuration::from_milliseconds(1).unwrap()
                )
                .await?
        );
        sleep(Duration::from_millis(20)).await;
        let requeued = storage
            .recover_expired_task_leases(100)
            .await?
            .into_iter()
            .find(|task| task.id() == stored.id())
            .unwrap();
        assert_eq!(requeued.status(), StorageTaskStatus::Queued);
        Ok(())
    })
    .await
    .unwrap();
    if let Some(database) = database {
        let changed = with_connection(database, async |connection| {
            sql_query(
                "UPDATE public.tasks SET task_checkpoint=NULL, execution_deadline_at=NULL,
                attempt_count=0,started_at=NULL WHERE id=$1 AND status='queued'",
            )
            .bind::<sql_types::Integer, _>(stored.id().id())
            .execute(connection)
            .await
            .map_err(PostgresStorageError::from)
        })
        .await
        .unwrap();
        assert_eq!(changed, 1);
    }
    let reclaimed = crate::tasks::history::run(storage, async {
        Ok(storage
            .claim_next_task(poll.with_warm_migration_source(old))
            .await?
            .unwrap())
    })
    .await
    .unwrap();
    assert_eq!(reclaimed.task().id(), stored.id());
    assert_eq!(reclaimed.task().checkpoint(), checkpoint.checkpoint());
    assert_eq!(
        reclaimed.task().control().deadline(),
        checkpoint.control().deadline()
    );
    storage
        .run_in_scope(
            permit.execution_scope().clone(),
            storage.request_task_cancellation(StorageTaskCancellationRequest::new(
                &stored,
                EventContext::system(),
            )),
        )
        .await
        .unwrap();
    let stopped = crate::tasks::history::run(storage, async {
        Ok(storage
            .acknowledge_task_stop(reclaimed.lease().clone())
            .await?)
    })
    .await
    .unwrap();
    assert_eq!(stopped.status(), StorageTaskStatus::Cancelled);
    settle_reader(storage, owner).await;
    storage
        .unregister_runtime(source.registration)
        .await
        .unwrap();
    source.lifetime.release();
    delete_backend_user(&runtime, user).await;
    delete_backend_object_fixture(&runtime, source.fixture).await;
}
