//! Retirement without earlier readers and finite native P5 measurements.
use super::*;
use crate::tests::storage_contract::history_archive::memory::Monitor;
use hubuum_domain::TaskId;
use rand::{RngExt, SeedableRng, distr::Alphanumeric, rngs::StdRng};
use std::time::Instant;

mod eligibility;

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

pub(in super::super) async fn unblocked_source(
    fixture: &Fixture,
    runtime: StorageHandle,
) -> (ArchiveSource, AppContext) {
    let root = fixture.root.canonicalize().unwrap();
    let directory = root.join("provider");
    fs::DirBuilder::new()
        .mode(0o700)
        .recursive(true)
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

pub(in super::super) async fn scheduled(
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

pub(in super::super) async fn submit(
    source: &ArchiveSource,
    submission: HistoryWarmArchiveSubmission,
) -> TaskId {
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

#[actix_web::test]
async fn warm_worker_retires_an_unblocked_source_on_its_publication_lease() {
    let runtime = StorageHandle::memory();
    let fixture = Fixture::with_storage(runtime.clone()).await;
    assert_unblocked_retirement(&fixture, runtime).await;
}

pub(super) async fn assert_unblocked_retirement(fixture: &Fixture, runtime: StorageHandle) {
    let (source, context) = unblocked_source(fixture, runtime).await;
    publish_and_retire(fixture, &source, &context).await;
    source
        .storage
        .unregister_runtime(source.registration)
        .await
        .unwrap();
    source.lifetime.release();
}

pub(super) async fn publish_and_retire(
    fixture: &Fixture,
    source: &ArchiveSource,
    context: &AppContext,
) {
    let target = source.capture.hot().unwrap().identity();
    let id = submit(source, scheduled(fixture, source, target).await).await;
    assert!(
        crate::tasks::qualify_history_expiry_iteration(context)
            .await
            .unwrap()
    );
    let finished = fixture
        .storage
        .get_task_access(id)
        .await
        .unwrap()
        .into_parts()
        .0;
    assert_eq!(
        finished.status(),
        StorageTaskStatus::Succeeded,
        "{:?}",
        finished.summary()
    );
    assert_eq!(finished.progress().succeeded(), 1);
    let inventory = archive_inventory(fixture, target).await;
    assert!(inventory["settled_handoff"]["publication"].is_string());
    assert_eq!(
        inventory["source_retirement"]["publication"],
        inventory["settled_handoff"]["publication"]
    );
}

#[actix_web::test]
#[ignore = "P5 measurement requires an idle, isolated PostgreSQL instance and real filesystem"]
async fn warm_worker_wal_and_logical_throughput() {
    measure_movement(1).await;
}

#[actix_web::test]
#[ignore = "P5 backlog measurement requires an idle, isolated PostgreSQL instance and real filesystem"]
async fn warm_worker_backlog_throughput() {
    // Four consecutive one-row claims, each with its own publication and retirement.
    measure_movement(4).await;
}

#[actix_web::test]
#[ignore = "sustained movement requires an idle, isolated PostgreSQL instance and real filesystem"]
async fn warm_worker_sustained_throughput() {
    // Cross the 64 MiB WAL ceiling for a single batch in aggregate. Each
    // one-version movement task still has its own independently measured limit.
    measure_movement(32).await;
}

const DESCRIPTION_BYTES: usize = 3 * 1024 * 1024;

async fn close_versions(
    fixture: &Fixture,
    source: &ArchiveSource,
    runtime: &StorageHandle,
    rows: usize,
) -> Vec<HistoryWarmArchiveSubmission> {
    let collection = source.fixture.collection.id();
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
    let mut targets = Vec::with_capacity(rows);
    let mut bytes = StdRng::seed_from_u64(515).sample_iter(Alphanumeric);
    for _ in 0..rows {
        change(
            bytes
                .by_ref()
                .take(DESCRIPTION_BYTES)
                .map(char::from)
                .collect(),
        )
        .await;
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
        targets.push(target);
    }
    change("after the measured version".into()).await;
    let mut submissions = Vec::with_capacity(rows);
    for target in targets {
        submissions.push(scheduled(fixture, source, target).await);
    }
    submissions
}

#[derive(serde::Serialize)]
struct Transfer {
    logical_bytes: u64,
    published_artifact_bytes: u64,
    closure_to_retirement_ms: i64,
}

#[derive(serde::Serialize)]
struct Batch {
    completed_after_seconds: f64,
    end_lsn: String,
    wal_bytes: i64,
}

async fn verify_transfer(
    admin: &PostgresPool,
    source: &ArchiveSource,
    target: StorageRecordIdentity,
    task: TaskId,
) -> Transfer {
    #[derive(QueryableByName)]
    struct Handoff {
        #[diesel(sql_type = sql_types::Jsonb)]
        record: serde_json::Value,
        #[diesel(sql_type = sql_types::Timestamptz)]
        retired_at: chrono::DateTime<Utc>,
    }
    let record = with_connection(admin, async |connection| {
        sql_query(
            "SELECT h.record, t.retired_at
             FROM hubuum_control.history_archive_reconciled_handoffs h
             JOIN hubuum_control.history_archive_retired_sources r USING (publication_id)
             JOIN hubuum_control.history_archive_source_retirements t USING (publication_id, removal_xid)
             WHERE r.version_uuid=$1 AND r.resource_uuid=$2 AND h.live_receipt IS NOT NULL
               AND NOT EXISTS (SELECT 1 FROM public.collections_history WHERE logical_identity #>> '{subject,version}'=$1::text)
               AND NOT EXISTS (SELECT 1 FROM hubuum_control.history_archive_publication_claims WHERE publication_id=h.publication_id)
               AND NOT EXISTS (SELECT 1 FROM hubuum_control.history_publication_producers WHERE publication_id=h.publication_id)
               AND NOT EXISTS (SELECT 1 FROM hubuum_control.history_publication_owners WHERE id=h.publication_id)
               AND NOT EXISTS (SELECT 1 FROM hubuum_control.history_archive_captures WHERE id=(h.record #>> '{manifest,capture}')::uuid AND publication_claimed)",
        )
        .bind::<sql_types::Uuid, _>(Uuid::from_bytes(*target.version().as_bytes()))
        .bind::<sql_types::Uuid, _>(Uuid::from_bytes(*target.resource().as_bytes()))
        .get_result::<Handoff>(connection)
        .await
        .map_err(PostgresStorageError::from)
    }).await.unwrap();
    let handoff: HistoryArchiveHandoffRecord = serde_json::from_value(record.record).unwrap();
    assert_eq!(handoff.manifest().identity(), target);
    let (id, _, assignment) = handoff.manifest().movement_task().unwrap();
    assert_eq!(id, task);
    let lag = record.retired_at - assignment.sample().closed_at();
    assert!(lag >= TimeDelta::zero());
    let logical_bytes = handoff.manifest().source_bytes();
    assert!((1..=HISTORY_ARCHIVE_ROW_BYTES as u64).contains(&logical_bytes));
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
    Transfer {
        logical_bytes,
        published_artifact_bytes: artifact.stored_bytes(),
        closure_to_retirement_ms: lag.num_milliseconds(),
    }
}

async fn measure_movement(rows: usize) {
    let _guard = crate::test_support::RESTORE_TEST_LOCK.lock().await;
    let (admin, runtime) = isolated_claim_database(Arc::new(Observations::default())).await;
    let fixture = Fixture::with_storage(StorageHandle::postgres(admin.clone())).await;
    let (source, context) = unblocked_source(&fixture, runtime.clone()).await;
    let submissions = close_versions(&fixture, &source, &runtime, rows).await;
    let mut completed = Vec::with_capacity(rows);
    let mut batches = Vec::with_capacity(rows);
    let mut first_lease = None;
    // Sample one database round trip through the same control pool. Do this
    // outside the timed worker window so the probes do not compete with it.
    let mut round_trip_us = Vec::with_capacity(64);
    for _ in 0..64 {
        let sent = Instant::now();
        wal_since(&admin, None).await;
        round_trip_us.push(sent.elapsed().as_micros());
    }
    let report = fixture.root.join("movement-memory.json");
    let monitor = Monitor::start(report.clone());
    let start = wal_since(&admin, None).await;
    let mut previous_lsn = start.position.clone();
    let timer = Instant::now();
    // Keep the default single outstanding slot. Each completed version frees
    // capacity for the next admission. Never reset the timer between claims.
    for submission in submissions {
        let target = submission.target();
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
        if first_lease.is_none() {
            first_lease = Some((
                first.status(),
                timer.elapsed(),
                wal_since(&admin, Some(&start.position)).await,
            ));
        }
        let finished = if first.status() == StorageTaskStatus::Waiting {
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
        completed.push((target, id));
        let completed_after_seconds = timer.elapsed().as_secs_f64();
        let wal = wal_since(&admin, Some(&previous_lsn)).await;
        previous_lsn.clone_from(&wal.position);
        batches.push(Batch {
            completed_after_seconds,
            end_lsn: wal.position,
            wal_bytes: wal.bytes,
        });
    }
    let elapsed = batches.last().unwrap().completed_after_seconds;
    let wal_bytes: i64 = batches.iter().map(|batch| batch.wal_bytes).sum();
    monitor.finish();
    let memory: serde_json::Value = serde_json::from_slice(&fs::read(report).unwrap()).unwrap();

    // Reopen each artifact after the measured window. Only the source of a
    // verified, retired version contributes to the throughput numerator.
    let mut transfers = Vec::with_capacity(rows);
    for (target, id) in completed {
        let transfer = verify_transfer(&admin, &source, target, id).await;
        assert!(transfer.logical_bytes >= DESCRIPTION_BYTES as u64);
        transfers.push(transfer);
    }
    assert_eq!(transfers.len(), rows);
    let logical_bytes: u64 = transfers.iter().map(|item| item.logical_bytes).sum();
    let stored_bytes: u64 = transfers
        .iter()
        .map(|item| item.published_artifact_bytes)
        .sum();
    let (first_status, first_duration, first_wal) = first_lease.unwrap();
    // The live handoff and source retirement each require a full provider
    // readback. This lower bound excludes sealing, other reads and retries.
    println!(
        "WARM_MOVEMENT_MEASUREMENT {}",
        json!({
            "rows": rows, "logical_bytes": logical_bytes, "published_artifact_bytes": stored_bytes,
            "receipt_readback_bytes_lower_bound": 2 * stored_bytes,
            "logical_mib_per_second": logical_bytes as f64 / (1024.0 * 1024.0) / elapsed,
            "start_lsn": start.position, "first_lease_end_lsn": first_wal.position, "end_lsn": previous_lsn,
            "first_lease_status": first_status.as_str(), "first_lease_wal": first_wal.bytes, "wal_through_completion": wal_bytes,
            "first_lease_seconds": first_duration.as_secs_f64(), "seconds_through_completion": elapsed,
            "transfers": transfers, "process_memory": memory,
            "batches": batches, "control_round_trip_us": round_trip_us,
        })
    );
    for name in ["native_peak_bytes", "sampled_peak_bytes"] {
        assert!(memory[name].as_u64().unwrap() <= 512 * 1024 * 1024);
    }
    assert!(
        batches
            .iter()
            .all(|batch| (0..=64 * 1024 * 1024).contains(&batch.wal_bytes))
    );
    source
        .storage
        .unregister_runtime(source.registration)
        .await
        .unwrap();
    source.lifetime.release();
}
