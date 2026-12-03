//! Exercise normal lifecycle claim and publication under a protected runtime.
use super::*;

#[tokio::test]
async fn lifecycle_worker_publishes_its_assigned_warm_version_before_waiting_for_retirement() {
    let storage = StorageHandle::memory();
    let fixture = Fixture::with_storage(storage.clone()).await;
    fs::DirBuilder::new()
        .mode(0o700)
        .create(fixture.root.join("provider"))
        .unwrap();
    assert_worker_publishes(&fixture, storage).await;
}

// The native crash contract calls this with its existing signed repository and
// runtime-role connection. Its durable task survives alongside the other work.
pub(super) async fn assert_worker_publishes(fixture: &Fixture, runtime: StorageHandle) {
    // The persisted failure summary is intentionally sanitized. Capture worker
    // warnings in the test output so a failed lifecycle transition is diagnosable.
    let _diagnostics = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_test_writer()
            .with_max_level(tracing::Level::WARN)
            .finish(),
    );
    let root = fixture.root.canonicalize().unwrap();
    let mut source = archive_source_for_policy(runtime.clone(), &root, Some(fixture)).await;
    let target = source.capture.hot().unwrap().identity();
    let key = HistoryPolicyKey::new(
        StorageIdentityHistoryKind::Collection,
        HistoryPolicyScope::Collection {
            identity: target.resource(),
        },
    )
    .unwrap();
    let scan = fixture
        .storage
        .scan_history_lifecycle(HistoryLifecycleScan::new(key, 1000).unwrap())
        .await
        .unwrap();
    let snapshot = fixture.storage.capture_history_lifecycle().await.unwrap();
    let selected = scan
        .candidates()
        .iter()
        .filter_map(|candidate| {
            snapshot
                .select_warm_archive(candidate, source.location.destination())
                .unwrap()
        })
        .find(|member| member.sample().target() == target)
        .expect("selected closed version");

    let user = owner_user(&runtime, &source.fixture).await;
    let admin = crate::extractors::AdminAccess {
        user: crate::services::identity::user_from_storage(
            runtime.get_user(user.id).await.unwrap(),
        ),
    };
    let policy = Arc::new(MockTreetopBackend::new());
    policy.add_admin_rule(source.fixture.owned_group.as_ref().unwrap().id().id());
    let config = format!(
        "{}={}",
        String::from(source.location.destination()),
        root.join("provider").display()
    )
    .parse()
    .unwrap();
    let context = AppContext::new(source.storage.clone(), policy);
    let other = Destination::new(DestinationId::generate(), prefix("other-warm")).unwrap();
    source.store.register_destination(&other).await.unwrap();
    let other_config = format!(
        "{}={}",
        String::from(other.id()),
        root.join("provider").display()
    )
    .parse()
    .unwrap();
    let other_worker = context
        .clone()
        .with_history_archive_filesystem(Some(&other_config))
        .await
        .unwrap();
    let hot_only_worker = context.clone();
    let context = context
        .with_history_archive_filesystem(Some(&config))
        .await
        .unwrap();
    let application = source.storage.admit_application_work().await.unwrap();
    let scope = StorageExecutionScope::default().with_application_access(application);
    let (first, duplicate) = source
        .storage
        .run_in_scope(scope.clone(), async {
            tokio::join!(
                crate::services::deletion_recovery::history_expiry::submit_manual_archive(
                    &context, &admin, target
                ),
                crate::services::deletion_recovery::history_expiry::submit_manual_archive(
                    &context, &admin, target
                ),
            )
        })
        .await;
    let first = first.unwrap();
    let duplicate = duplicate.unwrap();
    assert_ne!(first.created(), duplicate.created());
    assert_eq!(first.task().id(), duplicate.task().id());
    let task = first.task();
    let assignment = HistoryWarmArchiveTask::decode(task.request_payload().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(assignment.sample(), selected.sample());
    let policy_record = snapshot
        .control()
        .authority()
        .policies()
        .records()
        .iter()
        .find(|p| HistoryPolicyReference::from(*p) == *selected.sample().policy())
        .unwrap();
    let scheduled = HistoryWarmArchiveSubmission::scheduled(
        target,
        source.location.destination(),
        policy_record,
    )
    .unwrap();
    let coalesced = source
        .storage
        .run_in_scope(
            scope,
            crate::tasks::history::run(&source.storage, async {
                Ok(source
                    .storage
                    .submit_history_warm_archive_task(scheduled)
                    .await?)
            }),
        )
        .await
        .unwrap();
    assert!(!coalesced.created());
    assert_eq!(coalesced.task().id(), task.id());
    assert!(
        !crate::tasks::qualify_history_expiry_iteration(&hot_only_worker)
            .await
            .unwrap()
    );
    assert!(
        !crate::tasks::qualify_history_expiry_iteration(&other_worker)
            .await
            .unwrap()
    );
    assert!(
        crate::tasks::qualify_history_expiry_iteration(&context)
            .await
            .unwrap()
    );
    let stored = runtime
        .get_task_access(task.id())
        .await
        .unwrap()
        .into_parts()
        .0;
    assert_eq!(
        stored.status(),
        StorageTaskStatus::Waiting,
        "{:?}",
        stored.summary()
    );
    assert_eq!(
        stored.checkpoint(),
        Some(&assignment.publication_checkpoint().unwrap())
    );
    let catalog = source
        .storage
        .run_in_scope(
            source.permit.execution_scope().clone(),
            source
                .storage
                .history_archive_catalog(target.resource(), &source.permit),
        )
        .await
        .unwrap();
    let archived = catalog
        .versions()
        .iter()
        .find(|entry| entry.identity() == target)
        .unwrap();
    assert_eq!(archived.location().identity(), assignment.location());
    source
        .store
        .published_manifest(archived.location())
        .await
        .unwrap();
    let drained = source
        .owner
        .take()
        .unwrap()
        .after_drained(ready(Ok(())), ready(Ok(())))
        .await
        .unwrap();
    source
        .storage
        .settle_history_producer(drained.producer())
        .await
        .unwrap();
    source
        .storage
        .settle_history_publication(drained.into_publication())
        .await
        .unwrap();
    source.lifetime.release();
}
