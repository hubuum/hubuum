//! Kill a leased warm worker at committed storage boundaries.
//! The reader belongs to the parent so killing the worker cannot release it.
use super::*;
use crate::config::artifacts::HistoryArchiveFilesystem;
use crate::models::Permissions;
use crate::services::deletion_recovery::{checkpoint, verify};
use crate::tasks::{history, qualify_history_expiry_iteration};
use hubuum_domain::PrincipalId;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::os::unix::fs::MetadataExt;
use std::path::PathBuf;
use std::process::Stdio;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

const PAUSED: &str = "warm worker paused";

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
enum StopAfter {
    Claim,
    Verification,
    Catalog,
    Checkpoint,
    Retirement,
}

impl StorageObserver for StopAfter {
    fn operation_finished(&self, observation: &StorageObservation) {
        let operation = match self {
            Self::Claim => "claim_history_archive_publication",
            Self::Verification => "checkpoint_verified_history_archive",
            Self::Catalog => "handoff_history_archive",
            Self::Checkpoint => "complete_history_archive_handoff",
            Self::Retirement => "retire_warm_archive_source",
        };
        if observation.operation() == operation && observation.result() == "ok" {
            // The adapter transaction has returned. Hold the caller here so
            // neither retirement nor a durable wait can race the parent.
            println!("\n{PAUSED}");
            loop {
                std::thread::park();
            }
        }
    }
}

#[actix_web::test]
#[ignore = "leased archive worker killed by the isolated claim database test"]
async fn pause_warm_worker() {
    let (stop, config): (StopAfter, String) =
        serde_json::from_reader(std::io::stdin().lock()).unwrap();
    let adapter = AdapterPostgresStorage::new(
        postgres_test_pool(&claim_test_runtime_database_url(), 4),
        Arc::new(RecordingPostgresObserver::default()),
    );
    let storage =
        StorageHandle::from_postgres_backend_with_storage_observer(adapter, Arc::new(stop));
    let root = std::env::current_dir().unwrap();
    let options = serde_json::from_value(json!({
        "directory": root.join("repository"),
        "key": root.join("key"),
    }))
    .unwrap();
    let lifetime = after_repository_release(|| require_runtime_permit(&storage, &options))
        .await
        .unwrap()
        .into_runtime_lifetime();
    let registration = storage
        .register_history_runtime(lifetime.isolation_domain())
        .await
        .unwrap();
    let config = config.parse().unwrap();
    let context = AppContext::new(
        storage.with_runtime_owner(registration.owner()),
        Arc::new(MockTreetopBackend::new()),
    )
    .with_history_archive_filesystems(Some(&config), &[])
    .await
    .unwrap();
    let result = qualify_history_expiry_iteration(&context).await;
    panic!("worker returned before {stop:?}: {result:?}");
}

async fn kill_worker(root: &Path, config: &str, stop: StopAfter) {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "tests::storage_contract::history_archive::claim_crash::movement::interruption::pause_warm_worker",
            "--ignored",
            "--nocapture",
        ])
        .current_dir(root)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(&serde_json::to_vec(&(stop, config)).unwrap())
        .await
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    timeout(Duration::from_secs(60), async {
        while let Some(line) = lines.next_line().await.unwrap() {
            if line == PAUSED {
                return;
            }
        }
        panic!("worker exited before {stop:?}");
    })
    .await
    .unwrap_or_else(|_| panic!("worker did not reach {stop:?}"));
    child.kill().await.unwrap();
}

struct Reader {
    principal: PrincipalId,
    row: HistoryArchiveRow,
    policy: Arc<MockTreetopBackend>,
    config: HistoryArchiveFilesystem,
}

impl Reader {
    async fn new(runtime: &StorageHandle, source: &ArchiveSource, config: &str) -> Self {
        let user = owner_user(runtime, &source.fixture).await;
        let row = source.capture.hot().unwrap().clone();
        let policy = Arc::new(MockTreetopBackend::new());
        policy.add_rule(MockAllowRule {
            group_id: source.fixture.owned_group.as_ref().unwrap().id().id(),
            action: Permissions::ReadCollection,
            resource_kind: ResourceKind::Collection,
            resource_id: None,
            attrs: ResourceFields {
                collection_id: Some(row.collection().id().id()),
                ..Default::default()
            },
        });
        Self {
            principal: user.principal_id,
            row,
            policy,
            config: config.parse().unwrap(),
        }
    }

    async fn context(
        &self,
        storage: &StorageHandle,
        policy: Arc<MockTreetopBackend>,
    ) -> AppContext {
        AppContext::new(storage.clone(), policy)
            .with_history_archive_filesystems(Some(&self.config), &[])
            .await
            .unwrap()
    }

    async fn check(&self, storage: &StorageHandle) {
        let allowed = self.context(storage, self.policy.clone()).await;
        let denied = self
            .context(storage, Arc::new(MockTreetopBackend::new()))
            .await;
        let user = history::run(storage, async {
            Ok(storage
                .get_authentication_identity(self.principal)
                .await?
                .into_parts()
                .0)
        })
        .await
        .unwrap();
        for point in [
            HistoryArchivePoint::Exact {
                version: self.row.identity().version(),
            },
            HistoryArchivePoint::AsOf {
                at: self.row.valid_from(),
            },
        ] {
            let request = || {
                HistoryArchiveRequest::collection(
                    self.row.collection().id(),
                    point.clone(),
                    Utc::now() + TimeDelta::hours(1),
                )
            };
            assert!(matches!(
                HistoryArchiveQuery::capture(&denied, &user, None, request()).await,
                Err(ApiError::Forbidden(_))
            ));
            retired_source::assert_archived_row(&allowed, &user, request(), &self.row).await;
        }
    }
}

async fn expire_dead_lease(admin: &PostgresPool, id: TaskId) {
    let changed = with_connection(admin, async |c| {
        sql_query(
            "UPDATE public.tasks SET lease_expires_at=clock_timestamp() AT TIME ZONE 'UTC'
            WHERE id=$1 AND lease_token IS NOT NULL
              AND status IN ('running','validating')",
        )
        .bind::<sql_types::Integer, _>(id.id())
        .execute(c)
        .await
        .map_err(PostgresStorageError::from)
    })
    .await
    .unwrap();
    assert_eq!(changed, 1);
}

// A second physical artifact or replacement under the same path must not
// escape detection simply because the catalog still points at the first one.
fn provider_files(root: &Path) -> BTreeSet<(PathBuf, u64)> {
    let mut files = BTreeSet::new();
    for entry in fs::read_dir(root).unwrap() {
        let entry = entry.unwrap();
        let metadata = entry.metadata().unwrap();
        if metadata.is_dir() {
            files.extend(provider_files(&entry.path()));
        } else {
            files.insert((entry.path(), metadata.ino()));
        }
    }
    files
}

async fn requeue(storage: &StorageHandle, admin: &PostgresPool, stopped: &StorageTask) {
    expire_dead_lease(admin, stopped.id()).await;
    history::run(storage, async {
        let recovered = storage.recover_expired_task_leases(100).await?;
        let queued = recovered
            .iter()
            .find(|task| task.id() == stopped.id())
            .unwrap();
        assert_eq!(queued.status(), StorageTaskStatus::Queued);
        assert_eq!(queued.checkpoint(), stopped.checkpoint());
        assert_eq!(queued.control().deadline(), stopped.control().deadline());
        Ok(())
    })
    .await
    .unwrap();
}

struct Interrupted {
    source: ArchiveSource,
    reader: Reader,
    stopped: StorageTask,
    config: String,
}

async fn interrupt(fixture: &Fixture, runtime: &StorageHandle, stop: StopAfter) -> Interrupted {
    let root = fixture.root.canonicalize().unwrap();
    let source =
        archive_source_for_policy(runtime.clone(), &root, Some(fixture), TimeDelta::hours(1)).await;
    let config = format!(
        "{}={}",
        String::from(source.location.destination()),
        root.join("provider").display()
    );
    let reader = Reader::new(runtime, &source, &config).await;
    let storage = &source.storage;
    let target = reader.row.identity();
    let id = measurement::submit(
        &source,
        measurement::scheduled(fixture, &source, target).await,
    )
    .await;
    reader.check(storage).await;
    kill_worker(&root, &config, stop).await;
    let stopped = runtime.get_task_access(id).await.unwrap().into_parts().0;
    assert!(StorageTaskStatus::ACTIVE.contains(&stopped.status()));
    reader.check(storage).await;
    Interrupted {
        source,
        reader,
        stopped,
        config,
    }
}

#[actix_web::test]
async fn control_recovery_preserves_retired_reads_in_memory() {
    let runtime = StorageHandle::memory();
    let fixture = Fixture::with_storage(runtime.clone()).await;
    let (source, context) = measurement::unblocked_source(&fixture, runtime.clone()).await;
    let config = format!(
        "{}={}",
        String::from(source.location.destination()),
        fixture
            .root
            .canonicalize()
            .unwrap()
            .join("provider")
            .display()
    );
    let reader = Reader::new(&runtime, &source, &config).await;
    measurement::publish_and_retire(&fixture, &source, &context).await;
    reader.check(&source.storage).await;
    source
        .storage
        .unregister_runtime(source.registration)
        .await
        .unwrap();
    source.lifetime.release();
    replay(&fixture, runtime, &reader, None).await;
}

pub(super) async fn resume_published(
    fixture: &Fixture,
    runtime: StorageHandle,
    admin: &PostgresPool,
) {
    let Interrupted {
        mut source,
        reader,
        stopped,
        config,
    } = Box::pin(interrupt(fixture, &runtime, StopAfter::Checkpoint)).await;
    let root = fixture.root.canonicalize().unwrap();
    let files = provider_files(&root.join("provider"));
    let storage = &source.storage;
    let target = reader.row.identity();
    let id = stopped.id();
    let task = async || runtime.get_task_access(id).await.unwrap().into_parts().0;
    let work = HistoryWarmArchiveTask::decode(stopped.request_payload().unwrap())
        .unwrap()
        .unwrap();
    let deadline = stopped.control().deadline().unwrap();
    assert_eq!(
        stopped.checkpoint(),
        Some(&work.publication_checkpoint().unwrap())
    );
    let published = archive_inventory(fixture, target).await;
    assert!(published["settled_handoff"]["publication"].is_string());
    assert!(published.get("source_retirement").is_none());
    retirement_audit::check_hot_row_survived(admin, target).await;

    let audit = || {
        retirement_audit::check_transfer(
            &fixture.storage,
            &reader.row,
            &work,
            stopped.identity().unwrap(),
            serde_json::from_value(published["settled_handoff"]["publication"].clone()).unwrap(),
            retirement_audit::TransferStage::Publication,
        )
    };
    let original_events = audit().await;
    requeue(storage, admin, &stopped).await;
    let context = reader.context(storage, reader.policy.clone()).await;
    assert!(qualify_history_expiry_iteration(&context).await.unwrap());
    let waiting = task().await;
    assert_eq!(
        waiting.status(),
        StorageTaskStatus::Waiting,
        "{:?}",
        waiting.summary()
    );
    assert_eq!(waiting.attempt_count(), stopped.attempt_count() + 1);
    assert_eq!(waiting.control().deadline(), Some(deadline));
    assert_eq!(waiting.checkpoint(), stopped.checkpoint());
    retirement_audit::check_hot_row_survived(admin, target).await;
    reader.check(storage).await;
    let pinned = archive_inventory(fixture, target).await;
    assert_eq!(pinned["settled_handoff"], published["settled_handoff"]);
    assert!(pinned.get("source_retirement").is_none());
    assert_eq!(audit().await, original_events);
    assert_eq!(provider_files(&root.join("provider")), files);
    settle_reader(storage, source.owner.take().unwrap()).await;

    // Lose the physical removal response. A replacement worker must finish
    // against the receipt without attempting the destructive write again.
    make_retirement_due(admin, id).await;
    kill_worker(&root, &config, StopAfter::Retirement).await;
    let removed = task().await;
    assert_eq!(removed.checkpoint(), stopped.checkpoint());
    assert_eq!(removed.control().deadline(), Some(deadline));
    let receipt = archive_inventory(fixture, target).await;
    reader.check(storage).await;
    requeue(storage, admin, &removed).await;
    assert!(qualify_history_expiry_iteration(&context).await.unwrap());
    let finished = task().await;
    assert_eq!(
        finished.status(),
        StorageTaskStatus::Succeeded,
        "{:?}",
        finished.summary()
    );
    assert_eq!(finished.progress().succeeded(), 1);
    let retired = archive_inventory(fixture, target).await;
    assert_eq!(
        retired["source_retirement"]["publication"],
        published["settled_handoff"]["publication"]
    );
    assert_eq!(retired["source_retirement"], receipt["source_retirement"]);
    assert_eq!(provider_files(&root.join("provider")), files);
    assert_eq!(archive_inventory_counts(fixture, target).await, (1, 0));
    reader.check(storage).await;
    storage
        .unregister_runtime(source.registration)
        .await
        .unwrap();
    source.lifetime.release();

    replay(fixture, runtime, &reader, None).await;
    let replayed = archive_inventory(fixture, target).await;
    assert_eq!(replayed["settled_handoff"], published["settled_handoff"]);
    assert_eq!(replayed["source_retirement"], retired["source_retirement"]);
    assert_eq!(provider_files(&root.join("provider")), files);
    assert_restore_rotates_dataset(admin, target).await;
}

async fn assert_restore_rotates_dataset(admin: &PostgresPool, target: StorageRecordIdentity) {
    use diesel_async::SimpleAsyncConnection;
    use hubuum_storage_postgres::with_transaction;

    // Run the native replacement gate without replacing the table contents.
    // The exact same collection and version UUIDs must lose their binding.
    with_transaction(admin, async |c| {
        c.batch_execute("SAVEPOINT before_replacement").await?;
        for expected in [true, false] {
            if !expected {
                sql_query("SELECT public.hubuum_rotate_application_for_restore()")
                    .execute(c)
                    .await?;
            }
            #[derive(QueryableByName)]
            struct Binding {
                #[diesel(sql_type = sql_types::Bool)]
                matches: bool,
            }
            let observed = sql_query(
                "SELECT r.archive_dataset=a.archive_dataset AS matches
                 FROM hubuum_control.history_archive_retired_sources r
                 CROSS JOIN hubuum_control.application_control a
                 WHERE a.id=1 AND r.resource_uuid=$1 AND r.version_uuid=$2",
            )
            .bind::<sql_types::Uuid, _>(Uuid::from_bytes(*target.resource().as_bytes()))
            .bind::<sql_types::Uuid, _>(Uuid::from_bytes(*target.version().as_bytes()))
            .get_result::<Binding>(c)
            .await?;
            assert_eq!(observed.matches, expected);
        }
        c.batch_execute("ROLLBACK TO SAVEPOINT before_replacement")
            .await?;
        Ok::<_, PostgresStorageError>(())
    })
    .await
    .unwrap();
}

async fn replay(fixture: &Fixture, runtime: StorageHandle, reader: &Reader, pending: Option<Uuid>) {
    // Reopen against the signed repository under a fresh application fence.
    let control = &fixture.storage;
    let directory = &fixture.directory;
    let key = &fixture.key;
    after_repository_release(|| checkpoint(control, directory, key, false))
        .await
        .unwrap();
    let provider = fixture.root.join("provider").canonicalize().unwrap();
    after_repository_release(|| {
        recover_with_archive_cleanup(
            control,
            directory,
            key,
            pending.map(|id| (id, provider.as_path())),
        )
    })
    .await
    .unwrap();
    after_repository_release(|| reapply(control, directory, key))
        .await
        .unwrap();
    after_repository_release(|| verify(control, directory, key))
        .await
        .unwrap();
    let options = fixture.options();
    let lifetime = after_repository_release(|| require_runtime_permit(&runtime, &options))
        .await
        .unwrap()
        .into_runtime_lifetime();
    let registration = runtime
        .register_history_runtime(lifetime.isolation_domain())
        .await
        .unwrap();
    let restored = runtime.with_runtime_owner(registration.owner());
    reader.check(&restored).await;
    restored.unregister_runtime(registration).await.unwrap();
    lifetime.release();
}

// All cases use the claim database's one signed repository. Each case releases
// recovery isolation and verifies a fresh reader before the next worker starts.
pub(super) async fn cancel_interrupted(
    fixture: &Fixture,
    runtime: &StorageHandle,
    admin: &PostgresPool,
) {
    for stop in [
        StopAfter::Claim,
        StopAfter::Verification,
        StopAfter::Catalog,
        StopAfter::Checkpoint,
    ] {
        Box::pin(cancel_at(fixture, runtime, admin, stop)).await;
    }
}

async fn pending_publication(admin: &PostgresPool, id: TaskId) -> Uuid {
    #[derive(QueryableByName)]
    struct Pending {
        #[diesel(sql_type = sql_types::Uuid)]
        publication_id: Uuid,
    }
    let pending = with_connection(admin, async |c| {
        sql_query(
            "SELECT publication_id FROM hubuum_control.history_archive_publication_claims
            WHERE convert_from(material,'UTF8')::jsonb #>> '{movement,task}'=$1",
        )
        .bind::<sql_types::Text, _>(id.id().to_string())
        .load::<Pending>(c)
        .await
        .map_err(PostgresStorageError::from)
    })
    .await
    .unwrap();
    let [claim] = pending.as_slice() else {
        panic!("expected one interrupted publication")
    };
    claim.publication_id
}

async fn cancel_at(
    fixture: &Fixture,
    runtime: &StorageHandle,
    admin: &PostgresPool,
    stop: StopAfter,
) {
    let Interrupted {
        mut source,
        reader,
        stopped,
        ..
    } = Box::pin(interrupt(fixture, runtime, stop)).await;
    let id = stopped.id();
    let storage = &source.storage;
    let target = reader.row.identity();
    let settled = stop == StopAfter::Checkpoint;
    assert_eq!(stopped.checkpoint().is_some(), settled);
    let pending = if settled {
        None
    } else {
        let publication = pending_publication(admin, id).await;
        assert_eq!(retained_claim(admin, publication).await.2, target);
        Some(publication)
    };
    let published = matches!(stop, StopAfter::Catalog | StopAfter::Checkpoint);
    assert_eq!(
        archive_inventory_counts(fixture, target).await,
        (u64::from(published), u64::from(!settled))
    );
    let requested = runtime
        .request_task_cancellation(StorageTaskCancellationRequest::new(
            &stopped,
            EventContext::system(),
        ))
        .await
        .unwrap();
    assert_eq!(requested.change(), StorageTaskCancellationChange::Requested);
    expire_dead_lease(admin, id).await;
    history::run(storage, async {
        let recovered = storage.recover_expired_task_leases(100).await?;
        let cancelled = recovered.iter().find(|task| task.id() == id).unwrap();
        assert_eq!(cancelled.status(), StorageTaskStatus::Cancelled);
        Ok(())
    })
    .await
    .unwrap();
    settle_reader(storage, source.owner.take().unwrap()).await;
    source.lifetime.release();
    replay(fixture, runtime.clone(), &reader, pending).await;
    retirement_audit::check_hot_row_survived(admin, target).await;
    assert_eq!(
        archive_inventory_counts(fixture, target).await,
        (u64::from(published), 0)
    );
    let inventory = archive_inventory(fixture, target).await;
    assert!(inventory.get("source_retirement").is_none());
    assert_eq!(inventory.get("settled_handoff").is_some(), published);
    if stop == StopAfter::Catalog {
        assert_eq!(
            inventory["settled_handoff"]["publication"],
            json!(pending.unwrap())
        );
    }
}
