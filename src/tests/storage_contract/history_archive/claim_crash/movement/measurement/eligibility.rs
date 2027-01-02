//! Can one ordinary warm worker keep up with a full eligible queue?
use super::*;
use hubuum_storage_postgres::with_transaction;
use std::collections::HashSet;
use std::time::Duration;

const POPULATION: usize = 10_000;
const MAX_LAG: Duration = Duration::from_secs(60);

#[derive(QueryableByName)]
struct Closed {
    #[diesel(sql_type = sql_types::Jsonb)]
    evidence: serde_json::Value,
    #[diesel(sql_type = sql_types::Timestamptz)]
    closed_at: chrono::DateTime<Utc>,
    #[diesel(sql_type = sql_types::Bool)]
    dependency: bool,
}

async fn seed(admin: &PostgresPool, source: &ArchiveSource) {
    // The first update opens the first measured version. Real history triggers
    // supply all identities, revisions and intervals. The final row stays open.
    let id = source.fixture.collection.id().id();
    // Bound setup transactions so the normal per-statement timeout also
    // applies during preparation. The timed window starts after the census.
    const CHUNK: usize = 128;
    for first in (1..=POPULATION + 1).step_by(CHUNK) {
        let last = (first + CHUNK - 1).min(POPULATION + 1);
        let update = format!(
            "DO $fixture$ BEGIN FOR n IN {first}..{last} LOOP
                UPDATE public.collections SET description =
                    'p6:' || n::text || ':' || (SELECT string_agg(md5(n::text || ':' || b::text), '' ORDER BY b)
                      FROM generate_series(1, CASE WHEN n % 100 = 0 THEN 2048 ELSE 8 END) b)
                WHERE id = {id};
            END LOOP; END $fixture$"
        );
        with_transaction(admin, async |connection| {
            sql_query(update).execute(connection).await
        })
        .await
        .unwrap();
    }
}

async fn eligible(
    admin: &PostgresPool,
    fixture: &Fixture,
    source: &ArchiveSource,
) -> Vec<(StorageRecordIdentity, chrono::DateTime<Utc>)> {
    // Fixture census outside the worker window. Count only rows selected by
    // the live policy, including the native open-dependency check.
    let rows = with_connection(admin, async |connection| {
        sql_query(
            "SELECT logical_identity AS evidence, valid_to AS closed_at,
                    public.hubuum_history_expiry_dependency('collection',logical_identity) AS dependency
             FROM public.collections_history
             WHERE id=$1 AND valid_to IS NOT NULL AND op<>'D' AND description LIKE 'p6:%'
             ORDER BY valid_to, history_id LIMIT $2",
        )
        .bind::<sql_types::Integer, _>(source.fixture.collection.id().id())
        .bind::<sql_types::BigInt, _>(i64::try_from(POPULATION + 1).unwrap())
        .load::<Closed>(connection)
        .await
    })
    .await
    .unwrap();
    assert_eq!(rows.len(), POPULATION);
    let snapshot = fixture.storage.capture_history_lifecycle().await.unwrap();
    rows.into_iter()
        .map(|row| {
            let candidate = HistoryExpiryCandidate::from_evidence(
                StorageIdentityHistoryKind::Collection,
                &serde_json::from_value(row.evidence).unwrap(),
                Some(HistoryRetentionAnchor::Closed(row.closed_at)),
                row.dependency,
            )
            .unwrap()
            .unwrap();
            snapshot
                .select_warm_archive(&candidate, source.location.destination())
                .unwrap()
                .expect("all seeded and replacement versions must be eligible");
            (candidate.target(), row.closed_at)
        })
        .collect()
}

#[actix_web::test]
#[ignore = "P6 requires a dedicated PostgreSQL instance, storage and one minute of steady refill"]
async fn warm_worker_eligible_backlog() {
    let _guard = crate::test_support::RESTORE_TEST_LOCK.lock().await;
    let (admin, runtime) = isolated_claim_database(Arc::new(Observations::default())).await;
    let fixture = Fixture::with_storage(StorageHandle::postgres(admin.clone())).await;
    let (source, context) = unblocked_source(&fixture, runtime.clone()).await;
    seed(&admin, &source).await;
    let initial = eligible(&admin, &fixture, &source).await;
    let mut remaining: HashSet<_> = initial.iter().map(|(v, _)| v.version()).collect();
    assert_eq!(remaining.len(), POPULATION);
    let report = fixture.root.join("movement-memory.json");
    let monitor = Monitor::start(report.clone());
    let timer = Instant::now();
    let mut completed = Vec::new();
    let mut refill = StdRng::seed_from_u64(515).sample_iter(Alphanumeric);
    for (target, _) in initial {
        if timer.elapsed() >= MAX_LAG {
            break;
        }
        let task = submit(&source, scheduled(&fixture, &source, target).await).await;
        assert!(
            crate::tasks::qualify_history_expiry_iteration(&context)
                .await
                .unwrap()
        );
        let finished = runtime.get_task_access(task).await.unwrap().into_parts().0;
        assert_eq!(
            finished.status(),
            StorageTaskStatus::Succeeded,
            "{:?}",
            finished.summary()
        );
        assert_eq!(finished.progress().succeeded(), 1);
        assert!(remaining.remove(&target.version()));
        completed.push((target, task));

        // Refill the slot with a newly closed version, behind the entire
        // original cohort. Never move the original eligibility clock.
        let width = if completed.len().is_multiple_of(100) {
            64 * 1024
        } else {
            256
        };
        let payload: String = refill.by_ref().take(width).map(char::from).collect();
        runtime
            .collection_store()
            .update_collection(
                source.fixture.collection.id(),
                StorageCollectionUpdate::new(None, Some(format!("p6:replacement-{payload}"))),
                &EventContext::system(),
            )
            .await
            .unwrap()
            .into_value();
    }
    let observed_at = Utc::now();
    let elapsed = timer.elapsed();
    monitor.finish();
    let memory: serde_json::Value = serde_json::from_slice(&fs::read(report).unwrap()).unwrap();
    let pending = eligible(&admin, &fixture, &source).await;
    let mut oldest = None;
    for (target, closed) in pending {
        if remaining.remove(&target.version()) {
            oldest.get_or_insert(closed);
        }
    }
    assert!(remaining.is_empty(), "lost a member of the original cohort");
    let mut lags = Vec::with_capacity(completed.len());
    for (target, task) in completed {
        lags.push(
            verify_transfer(&admin, &source, target, task)
                .await
                .closure_to_retirement_ms,
        );
    }
    // Even giving every initial member a full extra minute from the start,
    // each one still pending has missed P6. Never infer a pass from early
    // completions. Exclude completed lags from this bound to remove any
    // effect of fixture construction time.
    let pending_count = POPULATION - lags.len();
    let late = lags.iter().filter(|&&ms| ms > 60_000).count();
    let misses = pending_count;
    assert!(pending_count == 0 || elapsed >= MAX_LAG);
    println!(
        "WARM_ELIGIBILITY_MEASUREMENT {}",
        json!({
            "population": POPULATION, "seconds": elapsed.as_secs_f64(),
            "completed": lags.len(), "replenished": lags.len(),
            "original_pending": pending_count, "completed_late": late,
            "deadline_misses_lower_bound": misses, "p95_missed": misses > POPULATION / 20,
            "completed_lag_ms": lags, "oldest_pending_ms": oldest.map(|at| (observed_at - at).num_milliseconds()),
            "process_memory": memory,
        })
    );
    source
        .storage
        .unregister_runtime(source.registration)
        .await
        .unwrap();
    source.lifetime.release();
}
