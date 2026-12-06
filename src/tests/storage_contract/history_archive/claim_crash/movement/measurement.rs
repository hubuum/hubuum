//! Retirement without earlier readers and a finite native P5 measurement.
use super::*;
use hubuum_domain::TaskId;
use rand::{RngExt, SeedableRng, distr::Alphanumeric, rngs::StdRng};
use std::time::Instant;

#[derive(QueryableByName)]
struct WalSample {
    #[diesel(sql_type = sql_types::Text)]
    position: String,
    #[diesel(sql_type = sql_types::BigInt)]
    bytes: i64,
}

async fn wal_since(pool: &PostgresPool, first: Option<&str>) -> WalSample {
    with_connection(pool, async |connection| {
        sql_query(
            "SELECT lsn::text AS position,
                    pg_wal_lsn_diff(lsn, COALESCE($1::pg_lsn, lsn))::bigint AS bytes
             FROM pg_current_wal_insert_lsn() AS lsn",
        )
        .bind::<sql_types::Nullable<sql_types::Text>, _>(first)
        .get_result(connection)
        .await
        .map_err(PostgresStorageError::from)
    })
    .await
    .unwrap()
}

async fn unblocked_source(
    fixture: &Fixture,
    runtime: StorageHandle,
) -> (ArchiveSource, AppContext) {
    let root = fixture.root.canonicalize().unwrap();
    let directory = root.join("provider");
    fs::DirBuilder::new()
        .mode(0o700)
        .create(&directory)
        .unwrap();
    let mut source =
        archive_source_for_policy(runtime, &root, Some(fixture), TimeDelta::hours(1)).await;
    let config = format!(
        "{}={}",
        String::from(source.location.destination()),
        directory.display()
    )
    .parse()
    .unwrap();
    let context = AppContext::new(source.storage.clone(), Arc::new(MockTreetopBackend::new()))
        .with_history_archive_filesystems(Some(&config), &[])
        .await
        .unwrap();
    settle_reader(&source.storage, source.owner.take().unwrap()).await;
    (source, context)
}

async fn scheduled(
    fixture: &Fixture,
    source: &ArchiveSource,
    target: StorageRecordIdentity,
) -> HistoryWarmArchiveSubmission {
    let key = HistoryPolicyKey::new(
        StorageIdentityHistoryKind::Collection,
        HistoryPolicyScope::Collection {
            identity: target.resource(),
        },
    )
    .unwrap();
    let snapshot = fixture.storage.capture_history_lifecycle().await.unwrap();
    let policy = snapshot
        .control()
        .authority()
        .policies()
        .records()
        .iter()
        .find(|record| record.proposal().key() == key)
        .unwrap();
    HistoryWarmArchiveSubmission::scheduled(target, source.location.destination(), policy).unwrap()
}

async fn submit(source: &ArchiveSource, submission: HistoryWarmArchiveSubmission) -> TaskId {
    let submitted = crate::tasks::history::run(&source.storage, async {
        Ok(source
            .storage
            .submit_history_warm_archive_task(submission)
            .await?)
    })
    .await
    .unwrap();
    assert!(submitted.created());
    submitted.task().id()
}

#[rstest::rstest]
#[case::memory(false)]
#[case::postgres(true)]
#[actix_web::test]
async fn warm_worker_retires_an_unblocked_source_on_its_publication_lease(#[case] postgres: bool) {
    let _guard = if postgres {
        Some(crate::test_support::RESTORE_TEST_LOCK.lock().await)
    } else {
        None
    };
    let (observer, runtime) = if postgres {
        let (pool, runtime) = isolated_claim_database(Arc::new(Observations::default())).await;
        (StorageHandle::postgres(pool), runtime)
    } else {
        let runtime = StorageHandle::memory();
        (runtime.clone(), runtime)
    };
    let fixture = Fixture::with_storage(observer).await;
    let (source, context) = unblocked_source(&fixture, runtime.clone()).await;
    let target = source.capture.hot().unwrap().identity();
    let id = submit(&source, scheduled(&fixture, &source, target).await).await;
    assert!(
        crate::tasks::qualify_history_expiry_iteration(&context)
            .await
            .unwrap()
    );
    let finished = runtime.get_task_access(id).await.unwrap().into_parts().0;
    assert_eq!(
        finished.status(),
        StorageTaskStatus::Succeeded,
        "{:?}",
        finished.summary()
    );
    assert_eq!(finished.progress().succeeded(), 1);
    let inventory = archive_inventory(&fixture, target).await;
    assert!(inventory["settled_handoff"]["publication"].is_string());
    assert_eq!(
        inventory["source_retirement"]["publication"],
        inventory["settled_handoff"]["publication"]
    );
    source
        .storage
        .unregister_runtime(source.registration)
        .await
        .unwrap();
    source.lifetime.release();
}

#[actix_web::test]
#[ignore = "P5 measurement requires an idle, isolated PostgreSQL instance and real filesystem"]
async fn warm_worker_wal_and_logical_throughput() {
    let _guard = crate::test_support::RESTORE_TEST_LOCK.lock().await;
    let (admin, runtime) = isolated_claim_database(Arc::new(Observations::default())).await;
    let fixture = Fixture::with_storage(StorageHandle::postgres(admin.clone())).await;
    let (source, context) = unblocked_source(&fixture, runtime.clone()).await;
    let collection = source.fixture.collection.id();
    let description: String = StdRng::seed_from_u64(515)
        .sample_iter(Alphanumeric)
        .take(3 * 1024 * 1024)
        .map(char::from)
        .collect();
    let change = async |description| {
        runtime
            .collection_store()
            .update_collection(
                collection,
                StorageCollectionUpdate::new(None, Some(description)),
                &EventContext::system(),
            )
            .await
            .unwrap()
            .into_value();
    };
    change(description).await;
    let target = runtime
        .resolve_logical_identity(StorageIdentityTarget::Resource {
            kind: StorageIdentityResourceKind::Collection,
            id: collection.into(),
        })
        .await
        .unwrap()
        .subject()
        .and_then(StorageIdentitySubject::record_identity)
        .unwrap();
    change("after the measured version".into()).await;
    let submission = scheduled(&fixture, &source, target).await;
    let start = wal_since(&admin, None).await;
    let timer = Instant::now();
    let id = submit(&source, submission).await;
    let work = async || {
        assert!(
            crate::tasks::qualify_history_expiry_iteration(&context)
                .await
                .unwrap()
        );
        runtime.get_task_access(id).await.unwrap().into_parts().0
    };
    let first = work().await;
    let first_seconds = timer.elapsed().as_secs_f64();
    let first_wal = wal_since(&admin, Some(&start.position)).await;
    let first_status = first.status();
    let finished = if first_status == StorageTaskStatus::Waiting {
        let due = first.updated_at() + HistoryWarmArchiveTask::RETIREMENT_RECHECK_INTERVAL;
        if let Ok(remaining) = (due - Utc::now()).to_std() {
            sleep(remaining).await;
        }
        work().await
    } else {
        first
    };
    assert_eq!(
        finished.status(),
        StorageTaskStatus::Succeeded,
        "{:?}",
        finished.summary()
    );
    assert_eq!(finished.progress().succeeded(), 1);
    let elapsed = timer.elapsed().as_secs_f64();
    let end = wal_since(&admin, Some(&start.position)).await;
    #[derive(QueryableByName)]
    struct Handoff {
        #[diesel(sql_type = sql_types::Jsonb)]
        record: serde_json::Value,
    }
    let record = with_connection(&admin, async |connection| {
        sql_query("SELECT h.record FROM hubuum_control.history_archive_reconciled_handoffs h
          JOIN hubuum_control.history_archive_retired_sources r USING (publication_id)
          WHERE r.version_uuid=$1 AND r.resource_uuid=$2 AND NOT EXISTS (
            SELECT 1 FROM public.collections_history WHERE logical_identity #>> '{subject,version}'=$1::text)")
            .bind::<sql_types::Uuid,_>(Uuid::from_bytes(*target.version().as_bytes()))
            .bind::<sql_types::Uuid,_>(Uuid::from_bytes(*target.resource().as_bytes()))
            .get_result::<Handoff>(connection).await.map_err(PostgresStorageError::from)
    }).await.unwrap();
    let handoff: HistoryArchiveHandoffRecord = serde_json::from_value(record.record).unwrap();
    assert_eq!(handoff.manifest().identity(), target);
    let logical_bytes = handoff.manifest().source_bytes();
    assert!((3 * 1024 * 1024..=HISTORY_ARCHIVE_ROW_BYTES as u64).contains(&logical_bytes));
    let (reference, intent) = handoff.retained_artifact().unwrap();
    source
        .store
        .verify_retained_publication(&reference, intent)
        .await
        .unwrap();
    let bytes = source.store.published_manifest(&reference).await.unwrap();
    let artifact = ArtifactManifest::decode(
        &bytes,
        reference.identity(),
        ArtifactLimits::format_ceiling(),
    )
    .unwrap();
    println!(
        "WARM_MOVEMENT_MEASUREMENT {}",
        json!({
            "rows": 1, "logical_bytes": logical_bytes, "published_artifact_bytes": artifact.stored_bytes(),
            "start_lsn": start.position, "first_lease_end_lsn": first_wal.position, "end_lsn": end.position,
            "first_lease_status": first_status.as_str(), "first_lease_wal": first_wal.bytes, "wal_through_completion": end.bytes,
            "first_lease_seconds": first_seconds, "seconds_through_completion": elapsed,
        })
    );
    source
        .storage
        .unregister_runtime(source.registration)
        .await
        .unwrap();
    source.lifetime.release();
}
