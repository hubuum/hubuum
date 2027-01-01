//! Process death during an admitted batch, up to completion before task settlement.
use super::*;
use diesel::sql_types::{BigInt, Integer, Text};
use hubuum::errors::ApiError;
use hubuum_storage_postgres::PostgresStorageError;
use hubuum_storage_postgres::test_support::{
    database_role_tests_enabled, integration_test_database_roles,
};
use serde::{Deserialize, Serialize};
use std::os::unix::process::ExitStatusExt;
use std::process::Stdio;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;
use tokio::time::sleep;

mod external;

const PAUSED: &str = "expiry-paused ";

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
enum StopAfter {
    SignedManifest,
    FirstRemoval,
    LastRemoval,
    ProtectedCompletion,
}

impl StopAfter {
    fn removals(self, members: usize) -> usize {
        match self {
            Self::SignedManifest => 0,
            Self::FirstRemoval => 1,
            Self::LastRemoval | Self::ProtectedCompletion => members,
        }
    }
}

#[tokio::test]
#[ignore = "subprocess fixture for PostgreSQL history expiry crash recovery"]
async fn pause_history_worker() {
    let (key, stop): (HistoryPolicyKey, StopAfter) =
        serde_json::from_str(&std::env::var("HUBUUM_TEST_EXPIRY_CRASH").unwrap()).unwrap();
    let pool = postgres_test_pool_with_timeout(
        &runtime_database_url(),
        2,
        DEFAULT_DB_STATEMENT_TIMEOUT_MS,
    );
    let worker = PostgresStorage::unobserved(pool.clone());
    let directory = Path::new("repository");
    let key_file = Path::new("key");
    RestoreContractFixture::with_isolated_history_worker(
        &pool,
        directory,
        key_file,
        async |scope| {
            let (task, policy) = submit_periodic(&worker, key, &scope).await;
            let (lease, batch) = admit_periodic(&worker, &scope, task, policy).await;
            let protection = history_replay_fixture_protection(&pool, directory, key_file)
                .await
                .unwrap();
            let signed = protection.authority().expiry().intent(batch).unwrap();
            assert!(signed.removals().is_empty());
            let members = signed.manifest().members().len();
            // The worker reuses the signed membership until the final removal
            // requests independent receipt protection.
            for index in 0..stop.removals(members) {
                let next = worker
                    .run_in_scope(
                        scope.clone(),
                        worker.process_history_expiry_task(
                            HistoryExpiryTaskRequest::new(lease.clone(), None)
                                .with_protection(protection.clone()),
                        ),
                    )
                    .await
                    .unwrap();
                assert!(next.admitted());
                assert_eq!(next.needs_receipt_protection(), index + 1 == members);
            }
            external::stage_if_requested(&pool, &scope).await;
            if matches!(stop, StopAfter::ProtectedCompletion) {
                let receipts = history_replay_fixture_protection(&pool, directory, key_file)
                    .await
                    .unwrap();
                assert!(
                    receipts
                        .authority()
                        .expiry()
                        .intent(batch)
                        .unwrap()
                        .is_complete()
                );
                let completed = worker
                    .run_in_scope(
                        scope,
                        worker.process_history_expiry_task(
                            HistoryExpiryTaskRequest::new(lease, None).with_protection(receipts),
                        ),
                    )
                    .await
                    .unwrap();
                assert!(completed.finished());
                assert_eq!(completed.removed_count() as usize, members);
            }
            // Keep the runtime lock and claim live. No next checkpoint, finalization
            // or registration cleanup can occur before the parent kills this process.
            println!("\n{PAUSED}{}", json!([batch, task]));
            std::future::pending::<()>().await;
        },
    )
    .await
    .unwrap();
}

#[derive(diesel::QueryableByName)]
struct Ownership {
    #[diesel(sql_type = BigInt)]
    runtimes: i64,
    #[diesel(sql_type = BigInt)]
    claims: i64,
    #[diesel(sql_type = BigInt)]
    archive_claims: i64,
}

async fn ownership(pool: &PostgresPool, task: TaskId) -> (i64, i64) {
    let (runtimes, claims, archive_claims) = all_ownership(pool, task).await;
    assert_eq!(
        archive_claims, 0,
        "hot-only expiry must not claim a provider"
    );
    (runtimes, claims)
}

async fn all_ownership(pool: &PostgresPool, task: TaskId) -> (i64, i64, i64) {
    with_transaction(pool, async |connection| {
        if database_role_tests_enabled() {
            diesel::sql_query("SELECT set_config('role',$1,true)")
                .bind::<Text, _>(integration_test_database_roles().owner().as_str())
                .execute(connection).await?;
        }
        let row = diesel::sql_query(
            "SELECT (SELECT count(*) FROM hubuum_control.runtime_registrations) AS runtimes,
                    (SELECT count(*) FROM hubuum_control.task_execution_claims WHERE task_id=$1) AS claims,
                    (SELECT count(*) FROM hubuum_control.history_archive_publication_claims) AS archive_claims",
        )
        .bind::<Integer, _>(task.id())
        .get_result::<Ownership>(connection)
        .await?;
        Ok::<_, PostgresStorageError>((row.runtimes, row.claims, row.archive_claims))
    })
    .await
    .unwrap()
}

async fn crash_worker(
    signed: &SignedRestore<'_>,
    key: HistoryPolicyKey,
    stop: StopAfter,
) -> (Uuid, TaskId) {
    crash_worker_with_archive(signed, key, stop, None).await
}

async fn crash_worker_with_archive(
    signed: &SignedRestore<'_>,
    key: HistoryPolicyKey,
    stop: StopAfter,
    source: Option<StorageRecordIdentity>,
) -> (Uuid, TaskId) {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "restore_contract::history_expiry::worker::crash::pause_history_worker",
            "--ignored",
            "--nocapture",
        ])
        .env(
            "HUBUUM_TEST_EXPIRY_CRASH",
            serde_json::to_string(&(key, stop)).unwrap(),
        )
        .env(
            external::ARCHIVE_SOURCE,
            serde_json::to_string(&source).unwrap(),
        )
        .current_dir(signed.repository.parent().unwrap())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let paused = timeout(Duration::from_secs(60), async {
        while let Ok(Some(line)) = lines.next_line().await {
            if let Some(record) = line.strip_prefix(PAUSED) {
                return serde_json::from_str(record).ok();
            }
        }
        None
    })
    .await;
    let live = if matches!(paused, Ok(Some(_))) {
        timeout(
            Duration::from_secs(15),
            signed
                .fixture
                .recover_without_replay(signed.repository, signed.key_file),
        )
        .await
        .ok()
    } else {
        None
    };
    if child.try_wait().unwrap().is_none() {
        child.kill().await.unwrap();
    }
    let paused = paused
        .expect("worker timed out")
        .expect("worker exited before reaching its crash point");
    assert_eq!(child.wait().await.unwrap().signal(), Some(libc::SIGKILL));
    assert!(
        matches!(live, Some(Err(ApiError::ServiceUnavailable(ref reason))) if reason.contains("Runtime isolation is busy")),
        "offline recovery must exclude a live worker: {live:?}"
    );
    paused
}

async fn assert_member_audit(worker: &PostgresStorage, intent: &HistoryExpiryIntent) {
    let journal = HistoryExpiryJournal::new(vec![intent.clone()]).unwrap();
    let facts = journal
        .audit_events_since(&HistoryExpiryJournal::default())
        .unwrap();
    assert_eq!(facts.len(), 2 + intent.removals().len());
    with_worker(worker, async |scope| {
        with_publication(
            worker,
            &scope,
            HistoryPublicationKind::HttpResponse,
            async {
                for member in intent.manifest().members() {
                    let target = member.target();
                    let expected: BTreeSet<_> = facts
                        .iter()
                        .filter_map(|fact| {
                            let id = fact.event_id().as_uuid();
                            journal
                                .audit_membership(id)
                                .unwrap()
                                .targets()
                                .contains(&target)
                                .then(|| (id, fact.occurred_at().unwrap()))
                        })
                        .collect();
                    let query = StorageAuditEventListQuery::new(
                        Vec::new(),
                        true,
                        StorageAuditEventFilters::new()
                            .member(Some(LifecycleAuditMemberFilter::Exact(target))),
                        QueryOptions::empty(),
                    );
                    let (rows, count) = worker.list_audit_events(query).await.unwrap().into_parts();
                    assert_eq!(count, Some(expected.len() as i64));
                    assert_eq!(
                        rows.iter()
                            .map(|row| {
                                let fact = row.as_parts().0;
                                (fact.event_id(), fact.occurred_at())
                            })
                            .collect::<BTreeSet<_>>(),
                        expected
                    );
                }
            },
        )
        .await;
    })
    .await;
}

#[rstest]
#[case::signed_manifest(StopAfter::SignedManifest)]
#[case::first_removal(StopAfter::FirstRemoval)]
#[case::last_removal(StopAfter::LastRemoval)]
#[case::protected_completion(StopAfter::ProtectedCompletion)]
#[tokio::test]
async fn signed_recovery_reconciles_a_killed_history_worker_before_replay(
    #[case] stop: StopAfter,
    #[values(
        Family::Collection,
        Family::Class,
        Family::Object,
        Family::ClassRelation,
        Family::ObjectRelation,
        Family::ExportTemplate,
        Family::RemoteTarget,
        Family::ComputedDefinitions,
        Family::ClassSchema
    )]
    family: Family,
) {
    with_signed_restore(StorageBackendKind::Postgres, async |signed, admitted| {
        verify_crash_recovery(signed, admitted, stop, family).await;
    })
    .await;
}

async fn verify_crash_recovery(
    signed: SignedRestore<'_>,
    admitted: &mut Option<AdmittedBackup>,
    stop: StopAfter,
    family: Family,
) {
    let SignedRestore {
        fixture,
        pool,
        repository,
        key_file,
        trace,
    } = signed;
    let storage = fixture.storage();
    let worker = PostgresStorage::unobserved(postgres_test_pool_with_timeout(
        &runtime_database_url(),
        2,
        DEFAULT_DB_STATEMENT_TIMEOUT_MS,
    ));
    let ExpiryHistory {
        key,
        closed,
        backup,
        survivors,
        ..
    } = prepare_expiry_history(
        fixture,
        family,
        HistoryExpiryTrigger::Age {
            age_seconds: HistoryRetentionSeconds::new(0).unwrap(),
            deleted_age_seconds: None,
        },
        PrincipalIdentity::generate(),
    )
    .await;
    let previous = storage.read_application_control().await.unwrap();
    let before_recovery = AssertUnwindSafe(async {
        let (batch, task) = crash_worker(&signed, key, stop).await;
        assert_eq!(ownership(pool, task).await, (1, 1));
        let crashed = storage.capture_history_lifecycle().await.unwrap();
        let partial = crashed
            .control()
            .authority()
            .expiry()
            .intent(batch)
            .unwrap();

        assert_member_audit(&worker, partial).await;

        if partial.is_complete() {
            // No remaining physical copy for a new hold to protect.
            return (task, partial.clone(), None);
        }

        // A new hold can arrive after admission. Productive release is itself
        // fenced during quarantine, so use PostgreSQL's clock for both boundaries.
        let until = with_worker(&worker, async |scope| {
            let current = worker.capture_history_lifecycle().await.unwrap();
            let until = current.observed_at() + chrono::Duration::seconds(10);
            let hold = HistoryRetentionHold::new(
                Uuid::new_v4(),
                key,
                current.observed_at(),
                Some(until),
                PrincipalIdentity::generate(),
            )
            .unwrap();
            let change = current
                .control()
                .create_hold(hold, current.fence())
                .unwrap();
            worker
                .run_in_scope(scope, worker.commit_history_lifecycle(change))
                .await
                .unwrap();
            until
        })
        .await;
        (task, partial.clone(), Some(until))
    })
    .catch_unwind()
    .await;

    // A failed subprocess can still have left a registration and an admitted
    // batch. Reconcile unconditionally and give fixture teardown the exact image.
    // Do not publish the crashed database over its signed predecessor first.
    let recovery = fixture.recover_without_replay(repository, key_file).await;
    let (task, partial, until) = match before_recovery {
        Ok(facts) => facts,
        Err(panic) => {
            if let Ok(snapshot) = storage.capture_history_lifecycle().await
                && let Some(intent) = snapshot
                    .control()
                    .authority()
                    .expiry()
                    .intents()
                    .iter()
                    .find(|intent| intent.manifest().key() == key)
            {
                *admitted = Some(AdmittedBackup {
                    batch: intent.identity(),
                    backup,
                });
            }
            resume_unwind(panic)
        }
    };
    let batch = partial.identity();
    *admitted = Some(AdmittedBackup {
        batch,
        backup: backup.clone(),
    });
    recovery.unwrap();
    assert_eq!(ownership(pool, task).await, (0, 0));
    let quarantined = storage.read_application_control().await.unwrap();
    assert_ne!(
        quarantined.fence().incarnation(),
        previous.fence().incarnation()
    );
    assert!(!quarantined.is_released_for(&storage.read_deletion_control().await.unwrap()));
    assert_eq!(partial.manifest().key(), key);
    assert_eq!(partial.manifest().members().len(), closed.len());
    for member in partial.manifest().members() {
        assert_eq!(member.family(), family);
        assert!(closed.contains(&member.target()));
    }
    assert_eq!(partial.removals().len(), stop.removals(closed.len()));
    if until.is_some() {
        let blocked = fixture
            .reapply_recovered_control(repository, key_file)
            .await
            .unwrap_err();
        assert!(
            blocked
                .to_string()
                .contains("Current policy, hold or dependency blocks history removal"),
            "{blocked}"
        );
        assert_eq!(
            storage.read_application_control().await.unwrap(),
            quarantined
        );
    }
    let held = storage.capture_history_lifecycle().await.unwrap();
    assert_eq!(
        held.control().authority().expiry().intent(batch),
        Some(&partial)
    );
    let mut observer = pool.get().await.unwrap();
    for &target in &closed {
        assert_eq!(
            race::copy_present(&mut observer, family, target).await,
            !partial
                .removals()
                .iter()
                .any(|receipt| receipt.target() == target)
        );
    }
    if let Some(until) = until {
        timeout(Duration::from_secs(30), async {
            while storage
                .capture_history_lifecycle()
                .await
                .unwrap()
                .observed_at()
                < until
            {
                sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("database clock did not reach the hold expiry");
    }

    trace.operations.lock().unwrap().clear();
    fixture
        .reapply_recovered_control(repository, key_file)
        .await
        .unwrap();
    trace.assert_captures(closed.len(), partial.removals().len());
    let complete = storage.capture_history_lifecycle().await.unwrap();
    let intent = complete
        .control()
        .authority()
        .expiry()
        .intent(batch)
        .unwrap();
    assert_eq!(intent.manifest(), partial.manifest());
    assert!(intent.is_complete());
    for receipt in partial.removals() {
        assert!(intent.removals().contains(receipt));
    }
    assert!(
        storage
            .read_application_control()
            .await
            .unwrap()
            .is_released_for(&storage.read_deletion_control().await.unwrap())
    );
    assert_eq!(
        FamilyImage::read(fixture.capture(true).await.unwrap(), family),
        survivors
    );
    assert_member_audit(&worker, intent).await;

    // A full image brings all closed copies back. Physical replay must remove
    // them again without replacing any original receipt or audit clock.
    fixture
        .restore_with_recovery(backup, repository, key_file)
        .await
        .unwrap();
    let replayed = storage.capture_history_lifecycle().await.unwrap();
    assert_eq!(
        replayed.control().authority().expiry().intent(batch),
        Some(intent)
    );
    assert_eq!(
        FamilyImage::read(fixture.capture(true).await.unwrap(), family),
        survivors
    );
    assert_member_audit(&worker, intent).await;
}
