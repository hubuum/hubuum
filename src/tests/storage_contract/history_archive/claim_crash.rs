use super::*;
use crate::errors::ApiError;
use crate::middlewares::history_publication::tests::Observations;
use crate::services::archive::{ClaimedFilesystemHistory, HistoryArchiveReaders};
use crate::services::deletion_recovery::{
    ArchiveCopyReview, RuntimeRecoveryLifetime, reapply, recover, recover_with_archive_cleanup,
    require_runtime_permit, status,
    tests::{Fixture, after_repository_release},
};
use crate::test_support::{
    archive_test_runtime_database_url, claim_test_migration_database_url,
    claim_test_runtime_database_url, crash_test_runtime_database_url, postgres_test_pool,
    restore_test_runtime_database_url,
};
use diesel::{QueryableByName, sql_query, sql_types};
use diesel_async::RunQueryDsl;
use hubuum_artifacts::{
    ArtifactCleanupReceipt, ArtifactCreationIntent, ArtifactManifest, ArtifactStore,
    FilesystemArtifactStore, ManifestBuilder, OwnedArtifactAdmission, OwnedArtifactPhase,
    OwnedArtifactResolution, OwnedArtifactStore, VerifiedArtifact,
};
use hubuum_storage_postgres::test_support::{IsolatedRestoreTarget, integration_test_database_url};
use hubuum_storage_postgres::{PostgresPool, PostgresStorageError, with_connection};
use std::fs;
use std::future::ready;
use std::os::unix::fs::DirBuilderExt;
use std::path::Path;
use tokio::process::Command;
use tokio::time::{sleep, timeout};
use uuid::Uuid;

mod fencing;
mod movement;
mod retired_source;

#[tokio::test]
#[ignore = "subprocess for a committed archive claim interrupted during file staging"]
async fn archive_producer() {
    run_archive_producer(false).await;
}

#[tokio::test]
#[ignore = "subprocess for an archive claim interrupted after independent readback"]
async fn sealed_archive_producer() {
    run_archive_producer(true).await;
}

#[tokio::test]
#[ignore = "subprocess killed after committing a filesystem catalog handoff"]
async fn committed_archive_producer() {
    run_committed_archive_producer(false).await;
}

#[tokio::test]
#[ignore = "subprocess killed after a later legacy catalog retains the committed version"]
async fn committed_legacy_archive_producer() {
    run_committed_archive_producer(true).await;
}

async fn run_committed_archive_producer(legacy: bool) {
    let root = std::env::current_dir().unwrap();
    let storage =
        StorageHandle::postgres(postgres_test_pool(&claim_test_runtime_database_url(), 4));
    let source = archive_source(storage, &root).await;
    let claim = source.reserve().await;
    claim.seal(&source.store).await.unwrap();
    let published = claim.handoff(&source.store).await.unwrap();
    if legacy {
        let runtime = postgres_test_pool(&claim_test_runtime_database_url(), 1);
        let later = install_legacy_catalog_generation(&runtime, &source, &published).await;
        assert_eq!(later.versions(), published.versions());
    }
    signal_archive_commit(&root, source.permit.producer().parent().id()).await;
}

async fn signal_archive_commit(root: &Path, id: Uuid) {
    fs::write(root.join("staged.tmp"), id.as_bytes()).unwrap();
    fs::rename(root.join("staged.tmp"), root.join("staged")).unwrap();
    std::future::pending::<()>().await;
}

async fn run_archive_producer(sealed: bool) {
    let root = std::env::current_dir().unwrap();
    let storage =
        StorageHandle::postgres(postgres_test_pool(&claim_test_runtime_database_url(), 4));
    let (id, _lifetime) = if sealed {
        let source = archive_source(storage, &root).await;
        let attempt = source.reserve().await;
        let result = attempt.seal(&source.store).await.unwrap();
        assert_checkpoint_is_write_once(&source, &attempt, result.artifact()).await;
        assert_eq!(
            result.claim().manifest().location(),
            result.artifact().manifest().identity()
        );
        (source.permit.producer().parent().id(), source.lifetime)
    } else {
        let (id, _, lifetime) = stage_archive(storage, &root, true).await;
        (id, lifetime)
    };
    signal_archive_commit(&root, id).await;
}

struct ArchiveSource {
    fixture: BackendObjectFixture,
    storage: StorageHandle,
    lifetime: RuntimeRecoveryLifetime,
    permit: HistoryArchiveExecutionPermit,
    owner: Option<HistoryArchiveExecutionOwner>,
    capture: HistoryArchiveCapture,
    store: FilesystemArtifactStore,
    location: ArtifactIdentity,
    registration: RuntimeRegistration,
}

async fn archive_source(storage: StorageHandle, root: &Path) -> ArchiveSource {
    archive_source_for_policy(storage, root, None, TimeDelta::hours(1)).await
}

async fn archive_source_for_policy(
    storage: StorageHandle,
    root: &Path,
    retirement: Option<&Fixture>,
    capture_lifetime: TimeDelta,
) -> ArchiveSource {
    let options = serde_json::from_value(json!({
        "directory": root.join("repository"),
        "key": root.join("key"),
    }))
    .unwrap();
    // A parallel fork can briefly retain the checkpoint lock until exec.
    let isolation = after_repository_release(|| require_runtime_permit(&storage, &options))
        .await
        .unwrap()
        .into_runtime_lifetime();
    let fixture = create_backend_object_fixture(&storage, &prefix("claim_crash"), vec![]).await;
    let collection = fixture.collection.id();
    let identity = storage
        .resolve_logical_identity(StorageIdentityTarget::Resource {
            kind: StorageIdentityResourceKind::Collection,
            id: collection.into(),
        })
        .await
        .unwrap()
        .subject()
        .and_then(StorageIdentitySubject::record_identity)
        .unwrap();
    let destination = Destination::new(DestinationId::generate(), prefix("claim-crash")).unwrap();
    if let Some(fixture) = retirement {
        retired_source::install_policy(fixture, identity.resource(), destination.id()).await;
    }
    storage
        .collection_store()
        .update_collection(
            collection,
            StorageCollectionUpdate::new(None, Some("close original version".into())),
            &EventContext::system(),
        )
        .await
        .unwrap()
        .into_value();
    let registration = storage
        .register_history_runtime(isolation.isolation_domain())
        .await
        .unwrap();
    let storage = storage.with_runtime_owner(registration.owner());
    let application = storage.admit_application_work().await.unwrap();
    let owner = storage
        .run_in_scope(
            StorageExecutionScope::default().with_application_access(application),
            storage.admit_history_archive_execution(),
        )
        .await
        .unwrap();
    let permit = owner.permit();
    let scope = permit.execution_scope();
    let capture = storage
        .run_in_scope(
            scope.clone(),
            storage.capture_history_archive(
                HistoryArchiveCaptureRequest::new(
                    PrincipalIdentity::generate(),
                    HistoryArchiveSelection::new(
                        StorageBackupHistorySection::CollectionHistory,
                        identity.resource(),
                        HistoryArchivePoint::Exact {
                            version: identity.version(),
                        },
                    ),
                    HistoryArchiveCatalogGeneration::default(),
                    Utc::now() + capture_lifetime,
                ),
                permit,
            ),
        )
        .await
        .unwrap();

    let store = FilesystemArtifactStore::open(root.join("provider"))
        .await
        .unwrap();
    store.register_destination(&destination).await.unwrap();
    ArchiveSource {
        fixture,
        storage,
        lifetime: isolation,
        permit: permit.clone(),
        owner: Some(owner),
        capture,
        store,
        location: ArtifactIdentity::new(destination.id()),
        registration,
    }
}

pub(super) async fn publish_owned_erasure_source(
    fixture: &Fixture,
    runtime: StorageHandle,
) -> (
    HistoryArchiveDescriptor,
    crate::config::artifacts::HistoryArchiveFilesystem,
    FilesystemArtifactStore,
    StorageRecordIdentity,
) {
    let root = fixture.root.canonicalize().unwrap();
    let directory = root.join("provider");
    fs::DirBuilder::new()
        .mode(0o700)
        .create(&directory)
        .unwrap();
    let mut source = archive_source_for_policy(runtime, &root, None, TimeDelta::seconds(10)).await;
    // Both inputs expire together. Offline cleanup may touch only the reviewed version.
    let unrelated = source
        .storage
        .run_in_scope(
            source.permit.execution_scope().clone(),
            source.storage.capture_history_archive(
                HistoryArchiveCaptureRequest::new(
                    PrincipalIdentity::generate(),
                    HistoryArchiveSelection::new(
                        StorageBackupHistorySection::CollectionHistory,
                        source.capture.selection().resource(),
                        HistoryArchivePoint::AsOf { at: Utc::now() },
                    ),
                    HistoryArchiveCatalogGeneration::default(),
                    source.capture.available_until(),
                ),
                &source.permit,
            ),
        )
        .await
        .unwrap();
    let unrelated = unrelated.authorization().unwrap().identity();
    assert_ne!(
        unrelated,
        source.capture.authorization().unwrap().identity()
    );
    let config = format!(
        "{}={}",
        String::from(source.location.destination()),
        directory.display()
    )
    .parse()
    .unwrap();
    let catalog = ClaimedFilesystemHistory::transfer(
        &source.storage,
        &source.store,
        source.owner.take().unwrap(),
        source.capture.clone(),
        source.location.clone(),
    )
    .await
    .unwrap();
    source
        .storage
        .unregister_runtime(source.registration)
        .await
        .unwrap();
    source.lifetime.release();
    if let Ok(remaining) = (source.capture.available_until() - Utc::now()).to_std() {
        sleep(remaining).await;
    }
    (
        catalog.versions()[0].clone(),
        config,
        source.store,
        unrelated,
    )
}

async fn stage_archive(
    storage: StorageHandle,
    root: &Path,
    bound: bool,
) -> (Uuid, StorageRecordIdentity, RuntimeRecoveryLifetime) {
    let source = archive_source(storage, root).await;
    let ArchiveSource {
        storage,
        lifetime: isolation,
        permit,
        capture,
        store,
        location,
        ..
    } = source;
    let permit = &permit;
    let scope = permit.execution_scope();
    let manifest =
        HistoryArchivePublicationManifest::from_capture(&capture, permit, location, Utc::now())
            .unwrap();
    let limits = ArtifactLimits::builder()
        .artifact_bytes(HISTORY_ARCHIVE_PUBLICATION_BYTES)
        .build()
        .unwrap();
    let intent = ArtifactCreationIntent::new(
        manifest.location().clone(),
        limits,
        *permit.producer().id().as_bytes(),
        *permit.application().fence().incarnation().as_bytes(),
        manifest.request_commitment().unwrap(),
    )
    .unwrap();
    let intent = if bound {
        store.bind_intent(intent).await.unwrap()
    } else {
        intent
    };
    let encoded = HistoryArchiveEncodedArtifactIntent::try_new(
        intent.identity().clone(),
        limits,
        intent.encode().unwrap(),
        *intent.request_commitment(),
    )
    .unwrap();
    let identity = manifest.identity();
    let request = HistoryArchivePublicationRequest::try_new(manifest, encoded).unwrap();
    let claim = storage
        .run_in_scope(
            scope.clone(),
            storage.claim_history_archive_publication(request, permit),
        )
        .await
        .unwrap();
    let intent = ArtifactCreationIntent::decode(claim.request().intent().encoded()).unwrap();
    let OwnedArtifactAdmission::Created(receipt) = store.create_owned(&intent).await.unwrap()
    else {
        panic!("fresh claim must create its own attempt");
    };
    let row = serde_json::to_vec(capture.hot().expect("captured closed version")).unwrap();
    store.append_owned(&receipt, 0, &row[..16]).await.unwrap();
    (permit.producer().parent().id(), identity, isolation)
}

impl ArchiveSource {
    async fn record_location(
        &self,
        generation: HistoryArchiveCatalogGeneration,
        location: ArtifactReference,
        format: u16,
    ) -> HistoryArchiveCatalog {
        let descriptor =
            HistoryArchiveDescriptor::new(self.capture.hot().unwrap(), vec![], format, location)
                .unwrap();
        self.storage
            .run_in_scope(
                self.permit.execution_scope().clone(),
                self.storage
                    .publish_history_archive(generation, vec![descriptor], &self.permit),
            )
            .await
            .unwrap()
    }

    async fn reserve(&self) -> ClaimedFilesystemHistory {
        ClaimedFilesystemHistory::reserve(
            &self.storage,
            &self.store,
            &self.capture,
            &self.permit,
            self.location.clone(),
        )
        .await
        .unwrap()
    }
}

// Read the exact protected claim and pin through the migration login. The
// recovery observation must not depend on the killed producer's in-memory intent.
async fn retained_claim(
    pool: &PostgresPool,
    id: Uuid,
) -> (ArtifactCreationIntent, Uuid, StorageRecordIdentity) {
    #[derive(QueryableByName)]
    struct Claim {
        #[diesel(sql_type = sql_types::Binary)]
        encoded_intent: Vec<u8>,
        #[diesel(sql_type = sql_types::Uuid)]
        capture_id: Uuid,
        #[diesel(sql_type = sql_types::Jsonb)]
        target: serde_json::Value,
    }
    let row = with_connection(pool, async |connection| {
        sql_query("SELECT a.encoded_intent, a.capture_id,
            pg_catalog.convert_from(a.material,'UTF8')::jsonb->'identity' AS target
            FROM hubuum_control.history_archive_publication_claims a
            JOIN hubuum_control.history_publication_owners p ON p.id=a.publication_id AND p.ownership_token=a.publication_ownership
            JOIN hubuum_control.history_publication_producers c ON c.publication_id=p.id AND c.id=a.producer_id AND c.ownership_token=a.producer_ownership
            JOIN hubuum_control.history_archive_captures h ON h.id=a.capture_id
            WHERE p.id=$1 AND p.producer_count=1 AND c.publication_claimed AND NOT c.retired AND h.publication_claimed")
            .bind::<sql_types::Uuid,_>(id).get_result::<Claim>(connection).await.map_err(PostgresStorageError::from)
    }).await.unwrap();
    (
        ArtifactCreationIntent::decode(&row.encoded_intent).unwrap(),
        row.capture_id,
        serde_json::from_value(row.target).unwrap(),
    )
}

async fn interrupted_claim(root: &Path, sealed: bool) -> Uuid {
    let test = if sealed {
        "tests::storage_contract::history_archive::claim_crash::sealed_archive_producer"
    } else {
        "tests::storage_contract::history_archive::claim_crash::archive_producer"
    };
    interrupt_archive_process(root, test).await
}

async fn interrupt_archive_process(root: &Path, test: &str) -> Uuid {
    let mut producer = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test, "--ignored", "--nocapture"])
        .current_dir(root)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let id = timeout(Duration::from_secs(30), async {
        loop {
            match fs::read(root.join("staged")) {
                Ok(bytes) => break Uuid::from_slice(&bytes).unwrap(),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
                Err(error) => panic!("reading archive producer signal: {error}"),
            }
            assert!(
                producer.try_wait().unwrap().is_none(),
                "producer exited before staging"
            );
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("archive producer did not finish staging");
    producer.kill().await.unwrap();
    producer.wait().await.unwrap();
    fs::remove_file(root.join("staged")).unwrap();
    id
}

async fn assert_claim_blocks_release(fixture: &Fixture) {
    let result =
        after_repository_release(|| reapply(&fixture.storage, &fixture.directory, &fixture.key))
            .await;
    assert!(
        matches!(result, Err(ApiError::ServiceUnavailable(ref message))
        if message.contains("History publication drivers or producers lack positive retirement")),
        "expected the outstanding publication to block reapplication: {:?}",
        result.err()
    );
    assert!(fixture.storage.admit_application_work().await.is_err());
}

async fn isolated_claim_database(observations: Arc<Observations>) -> (PostgresPool, StorageHandle) {
    let runtime = claim_test_runtime_database_url();
    let target = IsolatedRestoreTarget::new(&runtime, &integration_test_database_url()).unwrap();
    for unrelated in [
        restore_test_runtime_database_url(),
        archive_test_runtime_database_url(),
        crash_test_runtime_database_url(),
    ] {
        IsolatedRestoreTarget::new(&runtime, &unrelated).unwrap();
    }
    let admin = postgres_test_pool(&claim_test_migration_database_url(), 2);
    target
        .validate_connection(&mut admin.get().await.unwrap())
        .await
        .unwrap();
    target
        .validate_connection(&mut postgres_test_pool(&runtime, 1).get().await.unwrap())
        .await
        .unwrap();
    // The lifecycle worker has six runtime connections and two for control.
    let adapter = AdapterPostgresStorage::new(
        postgres_test_pool(&runtime, 6),
        Arc::new(RecordingPostgresObserver::default()),
    );
    (
        admin,
        StorageHandle::from_postgres_backend_with_storage_observer(adapter, observations),
    )
}

#[actix_web::test]
async fn interrupted_filesystem_publication_requires_exact_cleanup_before_release() {
    let _guard = crate::test_support::RESTORE_TEST_LOCK.lock().await;
    let observations = Arc::new(Observations::default());
    let (admin, runtime) = isolated_claim_database(observations.clone()).await;
    let fixture = Fixture::with_storage(StorageHandle::postgres(admin.clone())).await;
    let provider = fixture.root.join("provider");
    fs::DirBuilder::new().mode(0o700).create(&provider).unwrap();
    let provider = provider.canonicalize().unwrap();
    // Exercise normal reader settlement before injecting crashes that leave
    // durable publication owners in this database.
    Box::pin(movement::assert_native_worker_publishes(
        &fixture,
        runtime.clone(),
        &admin,
        &observations,
    ))
    .await;
    Box::pin(fencing::check_native_fences(&fixture, &runtime)).await;
    Box::pin(recover_and_reconcile_publications(
        &fixture, &admin, runtime, &provider,
    ))
    .await;
}

async fn recover_and_reconcile_publications(
    fixture: &Fixture,
    admin: &PostgresPool,
    runtime: StorageHandle,
    provider: &Path,
) {
    // Keep the same independent repository through both recoveries. Its
    // authority advances after each release and must never be reinitialized.
    for sealed in [false, true] {
        recover_interrupted_claim(fixture, admin, provider, sealed).await;
    }
    recover_unstarted_claim(fixture, runtime.clone(), provider).await;
    for legacy in [false, true] {
        reconcile_committed_native_handoff(fixture, admin, provider, legacy).await;
    }
    let root = fixture.root.canonicalize().unwrap();
    let live =
        archive_source_for_policy(runtime.clone(), &root, Some(fixture), TimeDelta::hours(1)).await;
    assert_live_completion_rolls_back_and_replays(live, admin, fixture).await;
    // This final scenario deliberately leaves a displaced producer outstanding.
    // Its durable ownership must survive the catalog conflict.
    let source = archive_source(runtime, &root).await;
    assert_catalog_rollback_can_resume(&source, admin, fixture).await;
}

async fn assert_live_completion_rolls_back_and_replays(
    mut source: ArchiveSource,
    admin: &PostgresPool,
    fixture: &Fixture,
) {
    let id = source.permit.producer().parent().id();
    let capture = source.capture.id();
    let drained = ClaimedFilesystemHistory::drain(
        &source.storage,
        &source.store,
        source.owner.take().unwrap(),
        source.capture.clone(),
        source.location.clone(),
    )
    .await
    .unwrap();
    let catalog = source
        .storage
        .run_in_scope(
            source.permit.execution_scope().clone(),
            source
                .storage
                .history_archive_catalog(source.capture.selection().resource(), &source.permit),
        )
        .await
        .unwrap();
    let descriptor = serde_json::to_value(&catalog.versions()[0]).unwrap();
    let runtime = source.permit.application().owner().unwrap();
    #[derive(QueryableByName)]
    struct Check {
        #[diesel(sql_type=sql_types::Bool)]
        valid: bool,
    }
    with_connection(admin, async |connection| {
        let denied = sql_query("SELECT
                public.hubuum_history_archive_handoff_receipt(a.publication_id,a.publication_ownership,
                    a.producer_id,a.producer_ownership,$2,$3,a.request_commitment,a.intent_commitment,
                    a.verified_manifest_digest)=a.catalog_generation
                AND NOT public.hubuum_history_archive_complete(a.publication_id,a.publication_ownership,
                    a.producer_id,a.producer_ownership,$2,$3,a.request_commitment,a.intent_commitment,
                    a.verified_manifest_digest,a.catalog_generation,$4,$5) AS valid
            FROM hubuum_control.history_archive_publication_claims a WHERE a.publication_id=$1")
            .bind::<sql_types::Uuid,_>(id)
            .bind::<sql_types::Uuid,_>(runtime.id())
            .bind::<sql_types::Uuid,_>(runtime.ownership_token())
            .bind::<sql_types::Jsonb,_>(descriptor)
            .bind::<sql_types::Binary,_>([0;32].as_slice())
            .get_result::<Check>(connection).await?;
        assert!(denied.valid, "Only the original provider readback can complete the live claim");
        sql_query("CREATE FUNCTION public.reject_live_archive_release() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RAISE EXCEPTION ''interrupted archive release''; END'")
            .execute(connection).await?;
        sql_query("CREATE TRIGGER reject_live_archive_release BEFORE DELETE ON hubuum_control.history_archive_publication_claims FOR EACH ROW EXECUTE FUNCTION public.reject_live_archive_release()")
            .execute(connection).await?;
        Ok::<_,PostgresStorageError>(())
    }).await.unwrap();
    assert!(drained.settle().await.is_err());
    assert_eq!(retained_claim(admin, id).await.1, capture);
    with_connection(admin, async |connection| {
        let check = sql_query("SELECT NOT EXISTS(SELECT 1 FROM hubuum_control.history_archive_reconciled_handoffs WHERE publication_id=$1) AS valid")
            .bind::<sql_types::Uuid,_>(id).get_result::<Check>(connection).await?;
        assert!(check.valid);
        sql_query("DROP FUNCTION public.reject_live_archive_release() CASCADE").execute(connection).await?;
        Ok::<_,PostgresStorageError>(())
    }).await.unwrap();
    // A later legacy catalog may retain the exact member but make its interval ambiguous.
    let published = handoff_next_closed_version(&source, &catalog).await;
    let legacy_successor = |previous: &HistoryArchiveCatalog, start| {
        let mut legacy = serde_json::to_value(previous).unwrap();
        legacy["generation"] = json!(previous.generation().value() + 1);
        legacy["versions"][1]["valid_from"] = json!(start);
        serde_json::from_value(legacy).unwrap()
    };
    let overlapping = legacy_successor(&published, published.versions()[0].valid_from());
    store_legacy_catalog(admin, &source, &published, &overlapping).await;
    assert!(matches!(drained.settle().await, Err(ApiError::Conflict(_))));
    assert_eq!(retained_claim(admin, id).await.1, capture);
    let repaired = legacy_successor(&overlapping, published.versions()[1].valid_from());
    store_legacy_catalog(admin, &source, &overlapping, &repaired).await;
    drained.settle().await.unwrap();
    drained.settle().await.unwrap();
    let audit = archive_inventory(fixture, catalog.versions()[0].identity()).await;
    assert_eq!(audit["settled_handoff"]["publication"], json!(id));
    assert_eq!(audit["settled_handoff"]["settled_by"], "live_producer");
    assert!(audit["settled_handoff"].get("movement").is_none());
    assert_eq!(
        audit["settled_handoff"]["catalog_generation"],
        json!(catalog.generation())
    );
    assert_eq!(
        audit["settled_handoff"]["destination_still_catalogued"],
        true
    );
    let check=with_connection(admin,async |connection| {
        sql_query("SELECT EXISTS(SELECT 1 FROM hubuum_control.history_archive_reconciled_handoffs r
                JOIN public.collections_history h ON h.logical_identity #>> '{subject,version}'=r.record #>> '{manifest,identity,version}'
                WHERE r.publication_id=$1 AND octet_length(r.live_receipt)=32 AND r.record->>'live_producer'=r.record #>> '{manifest,execution,child}')
            AND NOT EXISTS(SELECT 1 FROM hubuum_control.history_archive_publication_claims WHERE publication_id=$1)
            AND NOT EXISTS(SELECT 1 FROM hubuum_control.history_publication_owners WHERE id=$1)
            AND NOT EXISTS(SELECT 1 FROM hubuum_control.history_publication_producers WHERE publication_id=$1)
            AND EXISTS(SELECT 1 FROM hubuum_control.history_archive_captures WHERE id=$2 AND NOT publication_claimed) AS valid")
            .bind::<sql_types::Uuid,_>(id).bind::<sql_types::Uuid,_>(capture).get_result::<Check>(connection).await.map_err(PostgresStorageError::from)
    }).await.unwrap();
    assert!(check.valid);
    retired_source::read_after_hot_removal(&source, admin, &repaired, fixture).await;
}

async fn reconcile_committed_native_handoff(
    fixture: &Fixture,
    admin: &PostgresPool,
    provider: &Path,
    legacy: bool,
) {
    let root = fixture.root.canonicalize().unwrap();
    let test = if legacy {
        "tests::storage_contract::history_archive::claim_crash::committed_legacy_archive_producer"
    } else {
        "tests::storage_contract::history_archive::claim_crash::committed_archive_producer"
    };
    let id = interrupt_archive_process(&root, test).await;
    let (intent, capture, identity) = retained_claim(admin, id).await;
    assert_pending_rewrite(fixture, identity, &intent, 1).await;
    let store = FilesystemArtifactStore::open_existing(provider)
        .await
        .unwrap();
    let OwnedArtifactResolution::Established {
        phase: OwnedArtifactPhase::Published(reference),
        ..
    } = store.resolve_owned(&intent).await.unwrap()
    else {
        panic!("original publication missing");
    };
    let recover_copy = || {
        recover_with_archive_cleanup(
            &fixture.storage,
            &fixture.directory,
            &fixture.key,
            Some((id, provider)),
        )
    };

    with_connection(admin,async |c| {
        sql_query("CREATE FUNCTION public.reject_archive_reconciliation() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RAISE EXCEPTION ''interrupted reconciliation''; END'").execute(c).await?;
        sql_query("CREATE TRIGGER reject_archive_reconciliation BEFORE DELETE ON hubuum_control.history_archive_publication_claims FOR EACH ROW EXECUTE FUNCTION public.reject_archive_reconciliation()").execute(c).await?;
        Ok::<_,PostgresStorageError>(())
    }).await.unwrap();
    assert!(after_repository_release(recover_copy).await.is_err());
    assert_eq!(
        retained_claim(admin, id).await,
        (intent.clone(), capture, identity)
    );
    #[derive(QueryableByName)]
    struct Check {
        #[diesel(sql_type=sql_types::Bool)]
        valid: bool,
    }
    let layout = with_connection(admin, async |c| {
        sql_query("SELECT (
                CASE WHEN $2 THEN c.material IS NOT NULL AND c.packed IS NULL AND c.generation=a.catalog_generation+1
                     ELSE c.material IS NULL AND c.packed IS NOT NULL AND c.generation=a.catalog_generation END
            ) AS valid FROM hubuum_control.history_archive_publication_claims a
            JOIN hubuum_control.history_archive_catalogs c
              ON c.resource=(convert_from(a.material,'UTF8')::jsonb #>> '{identity,resource}')::uuid
            WHERE a.publication_id=$1")
            .bind::<sql_types::Uuid, _>(id)
            .bind::<sql_types::Bool, _>(legacy)
            .get_result::<Check>(c).await.map_err(PostgresStorageError::from)
    }).await.unwrap();
    assert!(layout.valid);
    with_connection(admin,async |c| {
        let check=sql_query("SELECT NOT EXISTS(SELECT 1 FROM hubuum_control.history_archive_reconciled_handoffs WHERE publication_id=$1) AS valid").bind::<sql_types::Uuid,_>(id).get_result::<Check>(c).await?;
        assert!(check.valid);
        sql_query("DROP FUNCTION public.reject_archive_reconciliation() CASCADE").execute(c).await?;
        Ok::<_,PostgresStorageError>(())
    }).await.unwrap();
    assert_claim_blocks_release(fixture).await;
    after_repository_release(recover_copy).await.unwrap();
    after_repository_release(recover_copy).await.unwrap();
    let released=with_connection(admin,async |c| {
        sql_query("SELECT EXISTS(SELECT 1 FROM hubuum_control.history_archive_reconciled_handoffs r JOIN public.collections_history h
                ON h.logical_identity #>> '{subject,identity,identity}'=r.record #>> '{manifest,identity,resource}'
                AND h.logical_identity #>> '{subject,version}'=r.record #>> '{manifest,identity,version}'
                WHERE r.publication_id=$1 AND r.catalog_digest IS NOT NULL)
            AND NOT EXISTS(SELECT 1 FROM hubuum_control.history_archive_publication_claims WHERE publication_id=$1)
            AND NOT EXISTS(SELECT 1 FROM hubuum_control.history_publication_owners WHERE id=$1)
            AND NOT EXISTS(SELECT 1 FROM hubuum_control.history_publication_producers WHERE publication_id=$1)
            AND EXISTS(SELECT 1 FROM hubuum_control.history_archive_captures WHERE id=$2 AND NOT publication_claimed) AS valid")
            .bind::<sql_types::Uuid,_>(id).bind::<sql_types::Uuid,_>(capture).get_result::<Check>(c).await.map_err(PostgresStorageError::from)
    }).await.unwrap();
    assert!(released.valid);
    let review = archive_inventory(fixture, identity).await;
    let audit = &review["settled_handoff"];
    assert_eq!(audit["publication"], json!(id));
    assert_eq!(audit["settled_by"], "recovery");
    assert_eq!(audit["destination_still_catalogued"], true);
    assert_eq!(archive_inventory_counts(fixture, identity).await, (1, 0));
    assert_eq!(
        store
            .verify_owned_publication(&intent, &reference)
            .await
            .unwrap()
            .reference(),
        &reference
    );
    after_repository_release(|| reapply(&fixture.storage, &fixture.directory, &fixture.key))
        .await
        .unwrap();
    fixture.storage.admit_application_work().await.unwrap();
}

// This database belongs only to the interrupted-claim fixture. Fail the final receipt write
// after the real filesystem publication, then reconnect and retry through the original owner.
async fn assert_catalog_rollback_can_resume(
    source: &ArchiveSource,
    admin: &PostgresPool,
    fixture: &Fixture,
) {
    let attempt = source.reserve().await;
    let sealed = attempt.seal(&source.store).await.unwrap();
    assert_live_destination_claim(fixture, source).await;
    let reference = sealed.artifact().reference();
    let table = "hubuum_control.history_archive_publication_claims";
    with_connection(admin, async |connection| {
        sql_query(format!("ALTER TABLE {table} ADD CONSTRAINT handoff_rollback_fixture CHECK (catalog_generation IS NULL) NOT VALID"))
            .execute(connection).await.map_err(PostgresStorageError::from)
    }).await.unwrap();
    let failed = attempt.handoff(&source.store).await;
    with_connection(admin, async |connection| {
        sql_query(format!(
            "ALTER TABLE {table} DROP CONSTRAINT handoff_rollback_fixture"
        ))
        .execute(connection)
        .await
        .map_err(PostgresStorageError::from)
    })
    .await
    .unwrap();
    assert!(failed.is_err());
    assert!(source.store.published_manifest(&reference).await.is_ok());
    let original = source
        .storage
        .run_in_scope(
            source.permit.execution_scope().clone(),
            source
                .storage
                .history_archive_catalog(source.capture.selection().resource(), &source.permit),
        )
        .await
        .unwrap();
    assert_eq!(original.generation(), source.capture.generation());
    let published = attempt.handoff(&source.store).await.unwrap();
    assert_eq!(published.versions()[0].location(), &reference);
    assert_eq!(attempt.handoff(&source.store).await.unwrap(), published);
    assert_catalog_input_pins(source, &published).await;
    let packed = handoff_next_closed_version(source, &published).await;
    assert_eq!(attempt.handoff(&source.store).await.unwrap(), packed);
    let legacy = install_legacy_catalog_generation(admin, source, &packed).await;
    assert_eq!(attempt.handoff(&source.store).await.unwrap(), legacy);
    let newer = handoff_next_closed_version(source, &legacy).await;
    assert_eq!(attempt.handoff(&source.store).await.unwrap(), newer);
    #[derive(QueryableByName)]
    struct Recorded {
        #[diesel(sql_type=sql_types::BigInt)]
        generation: i64,
    }
    let receipt = with_connection(admin, async |connection| {
        sql_query("SELECT catalog_generation AS generation FROM hubuum_control.history_archive_publication_claims WHERE publication_id=$1")
            .bind::<sql_types::Uuid,_>(source.permit.producer().parent().id())
            .get_result::<Recorded>(connection).await.map_err(PostgresStorageError::from)
    }).await.unwrap();
    assert_eq!(receipt.generation, published.generation().value());
    republish_member(source, &newer, false).await;
    assert!(matches!(
        attempt.handoff(&source.store).await,
        Err(ApiError::Conflict(_))
    ));
}

async fn assert_catalog_input_pins(source: &ArchiveSource, published: &HistoryArchiveCatalog) {
    let row = source.capture.hot().unwrap();
    let resource = row.identity().resource();
    for point in [
        HistoryArchivePoint::Exact {
            version: row.identity().version(),
        },
        HistoryArchivePoint::AsOf {
            at: row.valid_from(),
        },
    ] {
        let fresh = source
            .storage
            .run_in_scope(
                source.permit.execution_scope().clone(),
                source.storage.capture_history_archive(
                    HistoryArchiveCaptureRequest::new(
                        source.capture.principal(),
                        HistoryArchiveSelection::new(
                            source.capture.selection().family(),
                            resource,
                            point,
                        ),
                        published.generation(),
                        source.capture.available_until(),
                    ),
                    &source.permit,
                ),
            )
            .await
            .unwrap();
        assert_eq!(fresh.archive(), Some(&published.versions()[0]));
    }
    let original = source
        .storage
        .run_in_scope(
            source.permit.execution_scope().clone(),
            source.storage.history_archive_capture(
                source.capture.id(),
                source.capture.principal(),
                &source.permit,
            ),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(original.archive(), None);
    assert_eq!(original.hot().unwrap(), row);
}

async fn handoff_next_closed_version(
    source: &ArchiveSource,
    previous: &HistoryArchiveCatalog,
) -> HistoryArchiveCatalog {
    let storage = &source.storage;
    let collection = source.capture.hot().unwrap().collection().id();
    let scope = StorageExecutionScope::default()
        .with_application_access(storage.admit_application_work().await.unwrap());
    let update = storage
        .run_in_scope(
            scope.clone(),
            storage.admit_history_publication(HistoryPublicationKind::HttpResponse),
        )
        .await
        .unwrap();
    let identity = storage
        .run_in_scope(scope.clone().with_history_read(update.context()), async {
            let identity = storage
                .resolve_logical_identity(StorageIdentityTarget::Resource {
                    kind: StorageIdentityResourceKind::Collection,
                    id: collection.into(),
                })
                .await
                .unwrap()
                .subject()
                .and_then(StorageIdentitySubject::record_identity)
                .unwrap();
            storage
                .collection_store()
                .update_collection(
                    collection,
                    StorageCollectionUpdate::new(None, Some(prefix("next closed version"))),
                    &EventContext::system(),
                )
                .await
                .unwrap()
                .into_value();
            identity
        })
        .await;
    storage
        .settle_history_publication(
            update
                .after_drained(ready(Ok(())), ready(Ok(())))
                .await
                .unwrap(),
        )
        .await
        .unwrap();
    let owner = storage
        .run_in_scope(scope, storage.admit_history_archive_execution())
        .await
        .unwrap();
    let permit = owner.permit();
    let capture = storage
        .run_in_scope(
            permit.execution_scope().clone(),
            storage.capture_history_archive(
                HistoryArchiveCaptureRequest::new(
                    source.capture.principal(),
                    HistoryArchiveSelection::new(
                        source.capture.selection().family(),
                        identity.resource(),
                        HistoryArchivePoint::Exact {
                            version: identity.version(),
                        },
                    ),
                    previous.generation(),
                    source.capture.available_until(),
                ),
                permit,
            ),
        )
        .await
        .unwrap();
    let attempt = ClaimedFilesystemHistory::reserve(
        storage,
        &source.store,
        &capture,
        permit,
        ArtifactIdentity::new(source.location.destination()),
    )
    .await
    .unwrap();
    let reference = attempt
        .seal(&source.store)
        .await
        .unwrap()
        .artifact()
        .reference();
    let published = attempt.handoff(&source.store).await.unwrap();
    let (new, earlier) = published.versions().split_last().unwrap();
    assert_eq!(new.location(), &reference);
    assert_eq!(earlier, previous.versions());
    assert_eq!(attempt.handoff(&source.store).await.unwrap(), published);
    published
}

async fn install_legacy_catalog_generation(
    admin: &PostgresPool,
    source: &ArchiveSource,
    previous: &HistoryArchiveCatalog,
) -> HistoryArchiveCatalog {
    let next = previous
        .publish(previous.generation(), previous.versions().to_vec())
        .unwrap();
    store_legacy_catalog(admin, source, previous, &next).await;
    next
}

// Exercise the protected legacy JSON writer. Fixtures preserve all physical locations.
async fn store_legacy_catalog(
    admin: &PostgresPool,
    source: &ArchiveSource,
    previous: &HistoryArchiveCatalog,
    next: &HistoryArchiveCatalog,
) {
    let app = source.permit.application();
    let owner = app.owner().unwrap();
    let resource = Uuid::from_bytes(*previous.resource().as_bytes());
    #[derive(QueryableByName)]
    struct Outcome {
        #[diesel(sql_type = sql_types::Bool)]
        committed: bool,
    }
    hubuum_storage_postgres::with_transaction(admin, async |conn| {
        let stored = sql_query("SELECT public.hubuum_history_archive_catalog_store($1,$2,$3,NULL,NULL,$4,$5,$6,$7) AS committed")
            .bind::<sql_types::Uuid,_>(resource).bind::<sql_types::BigInt,_>(previous.generation().value())
            .bind::<sql_types::Jsonb,_>(serde_json::to_value(next).unwrap())
            .bind::<sql_types::Uuid,_>(owner.id()).bind::<sql_types::Uuid,_>(owner.ownership_token())
            .bind::<sql_types::Uuid,_>(app.fence().incarnation()).bind::<sql_types::BigInt,_>(app.fence().revision())
            .get_result::<Outcome>(conn).await?;
        assert!(stored.committed);
        let accounted = sql_query("SELECT public.hubuum_history_archive_record_displacements($1,$2,'[]'::jsonb,$3,$4,$5,$6) AS committed")
            .bind::<sql_types::Uuid,_>(resource).bind::<sql_types::BigInt,_>(next.generation().value())
            .bind::<sql_types::Uuid,_>(owner.id()).bind::<sql_types::Uuid,_>(owner.ownership_token())
            .bind::<sql_types::Uuid,_>(app.fence().incarnation()).bind::<sql_types::BigInt,_>(app.fence().revision())
            .get_result::<Outcome>(conn).await?;
        assert!(accounted.committed);
        Ok::<_,PostgresStorageError>(())
    }).await.unwrap();
}

async fn recover_interrupted_claim(
    fixture: &Fixture,
    admin: &PostgresPool,
    provider: &Path,
    sealed: bool,
) {
    let id = interrupted_claim(&fixture.root, sealed).await;
    let (intent, capture, identity) = retained_claim(admin, id).await;
    assert_pending_rewrite(fixture, identity, &intent, 0).await;
    after_repository_release(|| recover(&fixture.storage, &fixture.directory, &fixture.key))
        .await
        .unwrap();
    assert_claim_blocks_release(fixture).await;

    let store = FilesystemArtifactStore::open(provider).await.unwrap();
    let OwnedArtifactResolution::Established { artifact, phase } =
        store.resolve_owned(&intent).await.unwrap()
    else {
        panic!("interrupted attempt must still have an owner");
    };
    assert_eq!(
        phase,
        if sealed {
            OwnedArtifactPhase::Sealed
        } else {
            OwnedArtifactPhase::Staging
        }
    );
    let expected = if sealed {
        let bytes = store.manifest(intent.identity()).await.unwrap();
        let manifest =
            ArtifactManifest::decode(&bytes, intent.identity(), intent.limits()).unwrap();
        Some(ArtifactReference::from_catalog(
            intent.identity().clone(),
            manifest.manifest_digest(),
        ))
    } else {
        None
    };
    assert_recovered_reference(fixture, id, expected).await;
    store.abort_owned(&artifact).await.unwrap();
    assert!(matches!(
        store.resolve_owned(&intent).await.unwrap(),
        OwnedArtifactResolution::Established {
            phase: OwnedArtifactPhase::Fenced,
            ..
        }
    ));
    assert_claim_blocks_release(fixture).await;
    assert_eq!(
        retained_claim(admin, id).await,
        (intent.clone(), capture, identity)
    );

    // Simulate a lost acknowledgement after physical removal. A fresh provider
    // session can issue the same receipt, but only the control transaction can
    // retire the original native claim and unpin its capture.
    let receipt = store.discard_owned_step(&intent).await.unwrap().unwrap();
    assert_eq!(receipt.encoded_intent(), intent.encode().unwrap());
    if sealed {
        assert_settlement_rechecks_copy_history(fixture, admin, id, &receipt).await;
    }
    assert_claim_blocks_release(fixture).await;
    after_repository_release(|| {
        recover_with_archive_cleanup(
            &fixture.storage,
            &fixture.directory,
            &fixture.key,
            Some((id, provider)),
        )
    })
    .await
    .unwrap();
    assert!(fixture.storage.admit_application_work().await.is_err());
    after_repository_release(|| reapply(&fixture.storage, &fixture.directory, &fixture.key))
        .await
        .unwrap();
    #[derive(QueryableByName)]
    struct Released {
        #[diesel(sql_type = sql_types::Bool)]
        complete: bool,
    }
    let released = with_connection(admin, async |connection| {
        sql_query("SELECT EXISTS(SELECT 1 FROM hubuum_control.history_archive_captures WHERE id=$2 AND NOT publication_claimed)
            AND NOT EXISTS(SELECT 1 FROM hubuum_control.history_archive_publication_claims WHERE publication_id=$1)
            AND NOT EXISTS(SELECT 1 FROM hubuum_control.history_publication_producers WHERE publication_id=$1)
            AND NOT EXISTS(SELECT 1 FROM hubuum_control.history_publication_owners WHERE id=$1) AS complete")
            .bind::<sql_types::Uuid,_>(id).bind::<sql_types::Uuid,_>(capture)
            .get_result::<Released>(connection).await.map_err(PostgresStorageError::from)
    }).await.unwrap();
    assert!(released.complete);
    assert_eq!(archive_inventory_counts(fixture, identity).await, (0, 0));
    fixture.storage.admit_application_work().await.unwrap();
}

// Restore one retained pin after cleanup was admitted. Settlement must observe
// it before releasing the original reservation, even with a genuine receipt.
async fn assert_settlement_rechecks_copy_history(
    fixture: &Fixture,
    admin: &PostgresPool,
    id: Uuid,
    receipt: &ArtifactCleanupReceipt,
) {
    let isolation = fixture.exclusive_isolation().await;
    let fence = fixture
        .storage
        .read_application_control()
        .await
        .unwrap()
        .fence();
    let request = HistoryArchiveCleanupRequest::new(id, fence, isolation.domain()).unwrap();
    let claim = fixture
        .storage
        .load_history_archive_cleanup(&request)
        .await
        .unwrap();
    let target = claim.manifest().identity();
    let location = claim.manifest().location();
    let pin = json!({
        "resource": target.resource(),
        "version": target.version(),
        "destination": location.destination(),
        "artifact": location.artifact(),
        "attempt": location.attempt(),
        "object_version": location.version(),
        "manifest_digest": format!("\\x{}", "00".repeat(32)),
    });
    let settlement = claim.after_cleanup(receipt).unwrap();
    with_connection(admin, async |connection| {
        sql_query("INSERT INTO hubuum_control.history_archive_reclaimed_pins
            (resource, version, destination, artifact, attempt, object_version, manifest_digest)
            SELECT resource, version, destination, artifact, attempt, object_version, manifest_digest
            FROM jsonb_populate_record(NULL::hubuum_control.history_archive_reclaimed_pins, $1)")
            .bind::<sql_types::Jsonb, _>(&pin).execute(connection).await.map_err(PostgresStorageError::from)
    }).await.unwrap();
    let result = fixture
        .storage
        .settle_history_archive_cleanup(settlement)
        .await;
    let removed = with_connection(admin, async |connection| {
        sql_query(
            "DELETE FROM hubuum_control.history_archive_reclaimed_pins AS p
            WHERE to_jsonb(p) @> $1",
        )
        .bind::<sql_types::Jsonb, _>(&pin)
        .execute(connection)
        .await
        .map_err(PostgresStorageError::from)
    })
    .await
    .unwrap();
    assert_eq!(removed, 1);
    assert_eq!(result.unwrap_err().kind(), StorageErrorKind::Conflict);
}

#[rstest::rstest]
#[case::original_root(true, true)]
#[case::different_root(true, false)]
#[case::legacy_unbound_intent(false, true)]
#[tokio::test]
async fn isolated_memory_recovery_requires_original_filesystem_receipt(
    #[case] bound: bool,
    #[case] original_root: bool,
) {
    let fixture = Fixture::with_storage(StorageHandle::memory()).await;
    let root = fixture.root.canonicalize().unwrap();
    let provider = root.join("provider");
    fs::DirBuilder::new().mode(0o700).create(&provider).unwrap();
    let (id, _, lifetime) = stage_archive(fixture.storage.clone(), &root, bound).await;
    lifetime.release();
    let selected = if original_root {
        provider
    } else {
        let other = root.join("other");
        fs::DirBuilder::new().mode(0o700).create(&other).unwrap();
        FilesystemArtifactStore::open(&other).await.unwrap();
        other
    };
    let result = after_repository_release(|| {
        recover_with_archive_cleanup(
            &fixture.storage,
            &fixture.directory,
            &fixture.key,
            Some((id, &selected)),
        )
    })
    .await;
    assert!(fixture.storage.admit_application_work().await.is_err());
    assert_eq!(result.is_ok(), bound && original_root);
    let release =
        after_repository_release(|| reapply(&fixture.storage, &fixture.directory, &fixture.key))
            .await;
    assert_eq!(release.is_ok(), bound && original_root);
}

async fn assert_pending_rewrite(
    fixture: &Fixture,
    target: StorageRecordIdentity,
    intent: &ArtifactCreationIntent,
    catalogued_locations: u64,
) {
    use sha2::{Digest, Sha256};
    let fence = fixture
        .storage
        .read_application_control()
        .await
        .unwrap()
        .fence();
    let observed = fixture
        .storage
        .history_archive_copy_history(target, fence)
        .await
        .unwrap();
    let commitment: [u8; 32] = Sha256::new()
        .chain_update(intent.request_commitment())
        .chain_update(Sha256::digest(intent.encode().unwrap()))
        .finalize()
        .into();
    assert_eq!(observed.pending_publications(), &[commitment]);
    assert!(observed.settled_handoff().is_none());
    assert_eq!(
        archive_inventory_counts(fixture, target).await,
        (catalogued_locations, 1)
    );
    assert_rewrite_admission(fixture, target, true).await;
}

async fn assert_rewrite_admission(fixture: &Fixture, target: StorageRecordIdentity, blocked: bool) {
    let readers = HistoryArchiveReaders::new(fixture.storage.artifact_store());
    let fence = fixture
        .storage
        .read_application_control()
        .await
        .unwrap()
        .fence();
    let mut budget = ByteLimit::new(SEGMENT_BYTES).start();
    let plan = SegmentRewriteSelection::new([target])
        .unwrap()
        .admit_observed_archive_copies(
            &fixture.storage,
            &readers,
            fence,
            &rewrite_review(&fixture.storage, fence, [target]).await,
            &mut budget,
        )
        .await;
    if blocked {
        assert!(
            matches!(plan, Err(ApiError::Conflict(message)) if message.contains("unsettled archive publication"))
        );
    } else {
        assert!(plan.unwrap().locations().is_empty());
    }
    assert_eq!(budget.used(), 0);
}

async fn archive_inventory(fixture: &Fixture, target: StorageRecordIdentity) -> serde_json::Value {
    let report = status(
        &fixture.storage,
        &fixture.directory,
        &fixture.key,
        Some(ArchiveCopyReview::Single(target)),
    )
    .await
    .unwrap();
    serde_json::to_value(report).unwrap()["archive_copy_inventory"].take()
}

async fn archive_inventory_counts(fixture: &Fixture, target: StorageRecordIdentity) -> (u64, u64) {
    let inventory = archive_inventory(fixture, target).await;
    (
        inventory["recorded_locations"].as_u64().unwrap(),
        inventory["pending_publications"].as_u64().unwrap(),
    )
}

#[tokio::test]
async fn pending_archive_write_is_scoped_to_its_exact_version_until_settlement() {
    let fixture = Fixture::with_storage(StorageHandle::memory()).await;
    let root = fixture.root.canonicalize().unwrap();
    let provider = root.join("provider");
    fs::DirBuilder::new().mode(0o700).create(&provider).unwrap();
    let (id, target, lifetime) = stage_archive(fixture.storage.clone(), &root, true).await;
    let unrelated = StorageRecordIdentity::new(target.resource(), VersionIdentity::generate());
    let review = ArchiveCopyReview::from_targets(vec![unrelated, target]).unwrap();
    let report = status(&fixture.storage, &fixture.directory, &fixture.key, review)
        .await
        .unwrap();
    let report = serde_json::to_value(report).unwrap();
    assert!(report.get("archive_copy_inventory").is_none());
    let inventories = report["archive_copy_inventories"].as_array().unwrap();
    assert_eq!(inventories.len(), 2);
    for entry in inventories {
        let member: StorageRecordIdentity =
            serde_json::from_value(entry["target"].clone()).unwrap();
        assert_eq!(entry["recorded_locations"], 0);
        assert_eq!(entry["pending_publications"], u64::from(member == target));
    }
    assert_rewrite_admission(&fixture, target, true).await;
    assert_rewrite_admission(&fixture, unrelated, false).await;
    lifetime.release();
    after_repository_release(|| {
        recover_with_archive_cleanup(
            &fixture.storage,
            &fixture.directory,
            &fixture.key,
            Some((id, &provider)),
        )
    })
    .await
    .unwrap();
    after_repository_release(|| reapply(&fixture.storage, &fixture.directory, &fixture.key))
        .await
        .unwrap();
    assert_eq!(archive_inventory_counts(&fixture, target).await, (0, 0));
    assert_rewrite_admission(&fixture, target, false).await;
}

#[tokio::test]
async fn rotated_recovery_fence_rejects_verified_cleanup_settlement() {
    use hubuum_storage_core::HistoryArchiveCleanupRequest;
    let fixture = Fixture::with_storage(StorageHandle::memory()).await;
    let root = fixture.root.canonicalize().unwrap();
    let provider = root.join("provider");
    fs::DirBuilder::new().mode(0o700).create(&provider).unwrap();
    let (id, _, lifetime) = stage_archive(fixture.storage.clone(), &root, true).await;
    lifetime.release();
    after_repository_release(|| recover(&fixture.storage, &fixture.directory, &fixture.key))
        .await
        .unwrap();
    let isolation = fixture.exclusive_isolation().await;
    let fence = fixture
        .storage
        .read_application_control()
        .await
        .unwrap()
        .fence();
    let request = HistoryArchiveCleanupRequest::new(id, fence, isolation.domain()).unwrap();
    let claim = fixture
        .storage
        .load_history_archive_cleanup(&request)
        .await
        .unwrap();
    let intent = ArtifactCreationIntent::decode(claim.encoded_intent()).unwrap();
    let receipt = FilesystemArtifactStore::open_existing(&provider)
        .await
        .unwrap()
        .discard_owned_step(&intent)
        .await
        .unwrap()
        .unwrap();
    let settlement = claim.after_cleanup(&receipt).unwrap();
    drop(isolation);

    after_repository_release(|| recover(&fixture.storage, &fixture.directory, &fixture.key))
        .await
        .unwrap();
    let isolation = fixture.exclusive_isolation().await;
    assert!(
        fixture
            .storage
            .settle_history_archive_cleanup(settlement)
            .await
            .is_err()
    );
    let fence = fixture
        .storage
        .read_application_control()
        .await
        .unwrap()
        .fence();
    let current = HistoryArchiveCleanupRequest::new(id, fence, isolation.domain()).unwrap();
    let retained = fixture
        .storage
        .load_history_archive_cleanup(&current)
        .await
        .unwrap();
    assert_eq!(retained.encoded_intent(), receipt.encoded_intent());
}

async fn assert_recovered_reference(
    fixture: &Fixture,
    id: Uuid,
    expected: Option<ArtifactReference>,
) {
    let isolation = fixture.exclusive_isolation().await;
    let fence = fixture
        .storage
        .read_application_control()
        .await
        .unwrap()
        .fence();
    let request = HistoryArchiveCleanupRequest::new(id, fence, isolation.domain()).unwrap();
    let claim = fixture
        .storage
        .load_history_archive_cleanup(&request)
        .await
        .unwrap();
    assert_eq!(claim.verified_reference(), expected);
}

async fn assert_checkpoint_is_write_once(
    source: &ArchiveSource,
    attempt: &ClaimedFilesystemHistory,
    original: &VerifiedArtifact,
) {
    // A separately verified stream can use the same IDs. It must never replace
    // the original output even with the original live permit.
    let claim = attempt.claim();
    let other_bytes = b"different verified data";
    let mut builder =
        ManifestBuilder::new(source.location.clone(), claim.request().intent().limits());
    builder.push(other_bytes).unwrap();
    let mut verifier = builder.finish().unwrap().verifier();
    verifier.push(other_bytes).unwrap();
    let other = verifier.finish().unwrap();
    let write = |output| {
        source
            .storage
            .checkpoint_verified_history_archive(claim.verified_checkpoint(output).unwrap())
    };
    let conflict = source
        .storage
        .run_in_scope(source.permit.execution_scope().clone(), write(&other))
        .await
        .unwrap_err();
    assert_eq!(conflict.kind(), StorageErrorKind::Conflict);
    source
        .storage
        .run_in_scope(source.permit.execution_scope().clone(), write(original))
        .await
        .unwrap();
}

async fn assert_live_destination_claim(fixture: &Fixture, source: &ArchiveSource) {
    let review = fixture
        .storage
        .review_history_archive_destination(
            source.location.destination(),
            source.permit.application().fence(),
        )
        .await
        .unwrap();
    assert!(review.contains(ArchiveDestinationReference::PendingPublication));
}

#[tokio::test]
async fn sealed_memory_claim_preserves_first_verified_output_through_recovery() {
    let (fixture, source) = memory_source().await;
    let attempt = source.reserve().await;
    let sealed = attempt.seal(&source.store).await.unwrap();
    let expected = sealed.artifact().reference();
    assert_live_destination_claim(&fixture, &source).await;
    assert_checkpoint_is_write_once(&source, &attempt, sealed.artifact()).await;
    let id = source.permit.producer().parent().id();
    source.lifetime.release();
    after_repository_release(|| recover(&fixture.storage, &fixture.directory, &fixture.key))
        .await
        .unwrap();
    assert_recovered_reference(&fixture, id, Some(expected)).await;
}

#[rstest]
#[case::current(false, false)]
#[case::displaced(true, false)]
#[case::disagreeing_manifest(false, true)]
#[tokio::test]
async fn recovery_preserves_a_sealed_attempt_named_by_copy_history(
    #[case] displaced: bool,
    #[case] disagreeing_manifest: bool,
) {
    let (fixture, source) = memory_source().await;
    let attempt = source.reserve().await;
    let sealed = attempt.seal(&source.store).await.unwrap();
    let reference = sealed.artifact().reference();
    let location = if disagreeing_manifest {
        ArtifactReference::from_catalog(reference.identity().clone(), [0; 32])
    } else {
        reference
    };
    let catalog = source
        .record_location(source.capture.generation(), location, 2)
        .await;
    if displaced {
        publish_other_segment_at(&source, catalog.generation()).await;
    }

    let id = attempt.claim().manifest().publication_id();
    let intent =
        ArtifactCreationIntent::decode(attempt.claim().request().intent().encoded()).unwrap();
    source.lifetime.release();
    let provider = fixture.root.join("provider");
    let result = after_repository_release(|| {
        recover_with_archive_cleanup(
            &fixture.storage,
            &fixture.directory,
            &fixture.key,
            Some((id, &provider)),
        )
    })
    .await;
    assert!(
        matches!(result, Err(ApiError::Conflict(message)) if message.contains("retained archive location"))
    );
    assert!(matches!(
        source.store.resolve_owned(&intent).await.unwrap(),
        OwnedArtifactResolution::Established {
            phase: OwnedArtifactPhase::Sealed,
            ..
        }
    ));
    assert_claim_blocks_release(&fixture).await;
}

async fn memory_source() -> (Fixture, ArchiveSource) {
    let fixture = Fixture::with_storage(StorageHandle::memory()).await;
    let root = fixture.root.canonicalize().unwrap();
    fs::DirBuilder::new()
        .mode(0o700)
        .create(root.join("provider"))
        .unwrap();
    let source = archive_source(fixture.storage.clone(), &root).await;
    (fixture, source)
}

#[rstest]
#[case::same_destination(true)]
#[case::relocated(false)]
#[tokio::test]
async fn exact_version_handoff_report_tracks_the_original_destination(#[case] retained: bool) {
    let (fixture, mut source) = memory_source().await;
    let id = source.permit.producer().parent().id();
    let catalog = ClaimedFilesystemHistory::transfer(
        &source.storage,
        &source.store,
        source.owner.take().unwrap(),
        source.capture.clone(),
        source.location.clone(),
    )
    .await
    .unwrap();
    let target = catalog.versions()[0].identity();
    let application = source.storage.admit_application_work().await.unwrap();
    let successor = source
        .storage
        .run_in_scope(
            StorageExecutionScope::default().with_application_access(application),
            source.storage.admit_history_archive_execution(),
        )
        .await
        .unwrap();
    source.permit = successor.permit().clone();
    republish_member(&source, &catalog, retained).await;
    let settled = successor
        .after_drained(ready(Ok(())), ready(Ok(())))
        .await
        .unwrap();
    source
        .storage
        .settle_history_producer(settled.producer())
        .await
        .unwrap();
    source
        .storage
        .settle_history_publication(settled.into_publication())
        .await
        .unwrap();
    let unrelated = StorageRecordIdentity::new(target.resource(), VersionIdentity::generate());
    let review = ArchiveCopyReview::from_targets(vec![target, unrelated]).unwrap();
    let report = status(&fixture.storage, &fixture.directory, &fixture.key, review)
        .await
        .unwrap();
    let report = serde_json::to_value(report).unwrap();
    let entries = report["archive_copy_inventories"].as_array().unwrap();
    assert_eq!(entries.len(), 2);
    for entry in entries {
        if entry["target"] == json!(unrelated) {
            assert!(entry.get("settled_handoff").is_none());
            continue;
        }
        assert_eq!(entry["target"], json!(target));
        let audit = &entry["settled_handoff"];
        assert_eq!(audit["publication"], json!(id));
        assert_eq!(audit["catalog_generation"], json!(catalog.generation()));
        assert_eq!(audit["destination_still_catalogued"], retained);
        assert_eq!(audit["settled_by"], "live_producer");
        assert!(audit["settled_at"].is_string());
        assert!(audit["history_fence"].is_object());
        assert!(audit["publication_generation"].is_string());
        assert_eq!(audit.as_object().unwrap().len(), 7);
    }
}

#[tokio::test]
async fn live_filesystem_transfer_preserves_the_archive_and_recovery_confirms_its_receipt() {
    let (fixture, mut source) = memory_source().await;
    let id = source.permit.producer().parent().id();
    let catalog = ClaimedFilesystemHistory::transfer(
        &source.storage,
        &source.store,
        source.owner.take().unwrap(),
        source.capture.clone(),
        source.location.clone(),
    )
    .await
    .unwrap();
    let reference = catalog.versions()[0].location();
    assert!(source.store.published_manifest(reference).await.is_ok());
    source.lifetime.release();
    let provider = fixture.root.join("provider").canonicalize().unwrap();
    after_repository_release(|| {
        recover_with_archive_cleanup(
            &fixture.storage,
            &fixture.directory,
            &fixture.key,
            Some((id, &provider)),
        )
    })
    .await
    .unwrap();
    after_repository_release(|| reapply(&fixture.storage, &fixture.directory, &fixture.key))
        .await
        .unwrap();
    fixture.storage.admit_application_work().await.unwrap();
}

#[rstest]
#[case::retained(true)]
#[case::relocated(false)]
#[tokio::test]
async fn live_settlement_rechecks_the_member_after_the_filesystem_driver_releases(
    #[case] retained: bool,
) {
    let (_fixture, mut source) = memory_source().await;
    let drained = ClaimedFilesystemHistory::drain(
        &source.storage,
        &source.store,
        source.owner.take().unwrap(),
        source.capture.clone(),
        source.location.clone(),
    )
    .await
    .unwrap();
    let catalog = source
        .storage
        .run_in_scope(
            source.permit.execution_scope().clone(),
            source
                .storage
                .history_archive_catalog(source.capture.selection().resource(), &source.permit),
        )
        .await
        .unwrap();
    republish_member(&source, &catalog, retained).await;
    if retained {
        drained.settle().await.unwrap();
        source
            .storage
            .run_in_scope(
                source.permit.execution_scope().clone(),
                source
                    .storage
                    .complete_history_archive_handoff(drained.completion()),
            )
            .await
            .expect("the completed producer can confirm its original handoff");
    } else {
        assert!(matches!(drained.settle().await, Err(ApiError::Conflict(_))));
    }
}

#[rstest]
#[case::fresh(false)]
#[case::already_sealed(true)]
#[tokio::test]
async fn claimed_segment_reads_back_original_row_from_its_sealed_destination(#[case] reopen: bool) {
    let (fixture, source) = memory_source().await;
    let attempt = source.reserve().await;
    if reopen {
        attempt.seal(&source.store).await.unwrap();
    }
    let store = FilesystemArtifactStore::open_existing(
        fixture.root.join("provider").canonicalize().unwrap(),
    )
    .await
    .unwrap();
    let result = attempt.seal(&store).await.unwrap();
    let reference = result.artifact().reference();
    let original = source.capture.hot().unwrap();
    let mut budget = ByteLimit::new(HISTORY_ARCHIVE_PUBLICATION_BYTES as usize).start();
    let segment = HistorySegment::open_verified(&store, result.artifact().clone(), &mut budget)
        .await
        .unwrap();
    assert_eq!(segment.record_count(), 1);
    assert_eq!(segment.format_version(), 2);
    let record = segment
        .exact(
            &store,
            original.identity().resource(),
            original.identity().version(),
            &mut budget,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(record.payload(), original.payload());
    assert_eq!(record.interval().valid_from(), original.valid_from());
    assert_eq!(Some(record.interval().valid_to()), original.valid_to());
    assert!(store.published_manifest(&reference).await.is_err());
}

fn original_record(source: &ArchiveSource) -> (SegmentScope, SegmentRecord) {
    let row = source.capture.hot().unwrap();
    let identity = row.identity();
    let scope = SegmentScope::new(source.capture.selection().family(), identity.resource());
    let record = SegmentRecord::new(
        scope.clone(),
        VersionInterval::new(
            identity.resource(),
            identity.version(),
            row.valid_from(),
            row.valid_to().unwrap(),
        )
        .unwrap(),
        row.payload().clone(),
    );
    (scope, record)
}

async fn other_segment(source: &ArchiveSource) -> HistorySegment {
    let (scope, record) = original_record(source);
    let other = ArtifactIdentity::new(source.location.destination());
    HistorySegment::stage(&source.store, other, scope, [record])
        .await
        .unwrap()
}

#[tokio::test]
async fn committed_handoff_recovery_preserves_the_original_file_and_replays_its_completion() {
    let (fixture, source) = memory_source().await;
    let attempt = source.reserve().await;
    attempt.seal(&source.store).await.unwrap();
    let catalog = attempt.handoff(&source.store).await.unwrap();
    let reference = catalog.versions()[0].location();
    let id = source.permit.producer().parent().id();
    let provider = fixture.root.join("provider").canonicalize().unwrap();
    source.lifetime.release();
    let recover_copy = || {
        recover_with_archive_cleanup(
            &fixture.storage,
            &fixture.directory,
            &fixture.key,
            Some((id, &provider)),
        )
    };
    after_repository_release(recover_copy).await.unwrap();
    after_repository_release(recover_copy).await.unwrap();
    assert!(source.store.published_manifest(reference).await.is_ok());
    after_repository_release(|| reapply(&fixture.storage, &fixture.directory, &fixture.key))
        .await
        .unwrap();
    fixture.storage.admit_application_work().await.unwrap();
}

async fn republish_member(
    source: &ArchiveSource,
    original: &HistoryArchiveCatalog,
    retained: bool,
) -> HistoryArchiveCatalog {
    let replacement = if retained {
        original.versions()[0].clone()
    } else {
        let other = other_segment(source).await;
        let reference = source.store.publish(other.proof()).await.unwrap();
        HistoryArchiveDescriptor::new(
            source.capture.hot().unwrap(),
            vec![],
            other.format_version(),
            reference,
        )
        .unwrap()
    };
    source
        .storage
        .run_in_scope(
            source.permit.execution_scope().clone(),
            source.storage.publish_history_archive(
                original.generation(),
                vec![replacement],
                &source.permit,
            ),
        )
        .await
        .unwrap()
}

#[rstest]
#[case::retained(true)]
#[case::relocated(false)]
#[tokio::test]
async fn live_handoff_retry_checks_the_original_member_after_catalog_advance(
    #[case] retained: bool,
) {
    let (_fixture, source) = memory_source().await;
    let attempt = source.reserve().await;
    attempt.seal(&source.store).await.unwrap();
    let published = attempt.handoff(&source.store).await.unwrap();
    let current = republish_member(&source, &published, retained).await;
    let replay = attempt.handoff(&source.store).await;
    if retained {
        assert_eq!(replay.unwrap(), current);
    } else {
        assert!(matches!(replay, Err(ApiError::Conflict(_))));
    }
}

#[rstest]
#[case::retained(true)]
#[case::relocated(false)]
#[tokio::test]
async fn handoff_recovery_checks_the_member_after_a_later_catalog_publication(
    #[case] retained: bool,
) {
    let (fixture, source) = memory_source().await;
    let attempt = source.reserve().await;
    attempt.seal(&source.store).await.unwrap();
    let original = attempt.handoff(&source.store).await.unwrap();
    republish_member(&source, &original, retained).await;
    let id = source.permit.producer().parent().id();
    source.lifetime.release();
    let provider = fixture.root.join("provider").canonicalize().unwrap();
    let recovered = after_repository_release(|| {
        recover_with_archive_cleanup(
            &fixture.storage,
            &fixture.directory,
            &fixture.key,
            Some((id, &provider)),
        )
    })
    .await;
    assert_eq!(recovered.is_ok(), retained);
    assert!(
        source
            .store
            .published_manifest(original.versions()[0].location())
            .await
            .is_ok()
    );
}

#[derive(Clone, Copy, Debug)]
enum ArchiveMemberMismatch {
    Payload,
    Interval,
    Dependency,
    Family,
}

#[rstest]
#[case::changed_payload(ArchiveMemberMismatch::Payload)]
#[case::shifted_interval(ArchiveMemberMismatch::Interval)]
#[case::unexpected_dependency(ArchiveMemberMismatch::Dependency)]
#[case::wrong_family(ArchiveMemberMismatch::Family)]
#[tokio::test]
async fn recovery_keeps_the_claim_when_the_published_member_differs_from_the_source(
    #[case] mismatch: ArchiveMemberMismatch,
) {
    use crate::services::history::segments::encode_claimed_record;
    use hubuum_artifacts::verify;

    let (fixture, source) = memory_source().await;
    let attempt = source.reserve().await;
    let claim = attempt.claim();
    let intent = ArtifactCreationIntent::decode(claim.request().intent().encoded()).unwrap();
    let OwnedArtifactAdmission::Created(receipt) =
        source.store.create_owned(&intent).await.unwrap()
    else {
        panic!("fresh claim");
    };
    let (scope, original) = original_record(&source);
    let interval = original.interval();
    let record = match mismatch {
        ArchiveMemberMismatch::Payload => {
            let mut changed = original.payload().clone();
            changed["name"] = json!("different archived name");
            SegmentRecord::new(scope, interval.clone(), changed)
        }
        ArchiveMemberMismatch::Interval => SegmentRecord::new(
            scope,
            VersionInterval::new(
                interval.resource(),
                interval.version(),
                interval.valid_from(),
                interval.valid_to() + TimeDelta::seconds(1),
            )
            .unwrap(),
            original.payload().clone(),
        ),
        ArchiveMemberMismatch::Dependency => original
            .with_dependencies(vec![VersionIdentity::generate()])
            .unwrap(),
        ArchiveMemberMismatch::Family => SegmentRecord::new(
            SegmentScope::new(
                StorageBackupHistorySection::ObjectHistory,
                interval.resource(),
            ),
            interval.clone(),
            original.payload().clone(),
        ),
    };
    // Create a checkpoint through the adapter boundary. The provider and
    // catalog agree on these bytes, but the decoded member differs from its source.
    let bytes = encode_claimed_record(
        record,
        ByteLimit::new(intent.limits().artifact_bytes() as usize),
    )
    .unwrap();
    let session = receipt.session(&source.store);
    let mut writer = ArtifactWriter::new(&session, intent.identity().clone(), intent.limits())
        .await
        .unwrap();
    writer.write(&bytes).await.unwrap();
    let manifest = writer.seal().await.unwrap();
    let verified = verify(&session, &manifest).await.unwrap();
    let execution = source.permit.execution_scope();
    source
        .storage
        .run_in_scope(
            execution.clone(),
            source
                .storage
                .checkpoint_verified_history_archive(claim.verified_checkpoint(&verified).unwrap()),
        )
        .await
        .unwrap();
    let reference = source
        .store
        .publish_owned(&receipt, &verified)
        .await
        .unwrap();
    let handoff = HistoryArchiveCatalogHandoff::from_published(
        claim,
        &source.capture,
        &verified,
        &reference,
        2,
        Utc::now(),
    )
    .unwrap();
    source
        .storage
        .run_in_scope(
            execution.clone(),
            source.storage.handoff_history_archive(handoff),
        )
        .await
        .unwrap();
    let id = claim.manifest().publication_id();
    let provider = fixture.root.join("provider").canonicalize().unwrap();
    source.lifetime.release();
    let result = after_repository_release(|| {
        recover_with_archive_cleanup(
            &fixture.storage,
            &fixture.directory,
            &fixture.key,
            Some((id, &provider)),
        )
    })
    .await;
    match mismatch {
        ArchiveMemberMismatch::Family => {
            assert!(matches!(result, Err(ApiError::ServiceUnavailable(message))
            if message.contains("does not contain the claimed collection version")))
        }
        _ => assert!(matches!(result, Err(ApiError::Conflict(message))
            if message.contains("differs from the recorded handoff"))),
    }
    assert_claim_blocks_release(&fixture).await;
}

#[tokio::test]
async fn rotated_fence_preserves_a_published_handoff_after_physical_readback() {
    use hubuum_storage_core::{HistoryArchiveCleanupRequest, HistoryArchiveHandoffStatus};
    let (fixture, source) = memory_source().await;
    let attempt = source.reserve().await;
    attempt.seal(&source.store).await.unwrap();
    let catalog = attempt.handoff(&source.store).await.unwrap();
    let id = source.permit.producer().parent().id();
    source.lifetime.release();
    let recover_control = || recover(&fixture.storage, &fixture.directory, &fixture.key);
    after_repository_release(recover_control).await.unwrap();
    let isolation = fixture.exclusive_isolation().await;
    let fence = fixture
        .storage
        .read_application_control()
        .await
        .unwrap()
        .fence();
    let request = HistoryArchiveCleanupRequest::new(id, fence, isolation.domain()).unwrap();
    let HistoryArchiveHandoffStatus::Published(claim) = fixture
        .storage
        .load_history_archive_handoff(&request)
        .await
        .unwrap()
    else {
        panic!("published handoff was not retained");
    };
    let intent = ArtifactCreationIntent::decode(claim.attempt().encoded_intent()).unwrap();
    let receipt = source
        .store
        .verify_owned_publication(&intent, claim.reference())
        .await
        .unwrap();
    let mut budget = ByteLimit::new(HISTORY_ARCHIVE_PUBLICATION_BYTES as usize).start();
    let segment = RetainedHistorySegment::open(&source.store, claim.reference(), &mut budget)
        .await
        .unwrap();
    let record = segment
        .claimed_collection_member(
            &source.store,
            claim.attempt().manifest().identity(),
            &mut budget,
        )
        .await
        .unwrap()
        .unwrap();
    let settlement = claim
        .after_readback(&receipt, segment.format_version(), &record.archive_frame())
        .unwrap();
    drop(isolation);
    after_repository_release(recover_control).await.unwrap();
    let _isolation = fixture.exclusive_isolation().await;
    assert!(
        fixture
            .storage
            .settle_history_archive_handoff(settlement)
            .await
            .is_err()
    );
    assert!(
        source
            .store
            .published_manifest(catalog.versions()[0].location())
            .await
            .is_ok()
    );
}

#[rstest]
#[case::adjacent(false)]
#[case::overlapping(true)]
#[tokio::test]
async fn first_archive_handoff_checks_the_existing_version_interval(#[case] overlap: bool) {
    let (_fixture, mut source) = memory_source().await;
    let selection = source.capture.selection().clone();
    let empty = HistoryArchiveCatalog::empty(selection.resource());
    let previous = handoff_next_closed_version(&source, &empty).await;
    source.capture = source
        .storage
        .run_in_scope(
            source.permit.execution_scope().clone(),
            source.storage.capture_history_archive(
                HistoryArchiveCaptureRequest::new(
                    source.capture.principal(),
                    selection,
                    previous.generation(),
                    source.capture.available_until(),
                ),
                &source.permit,
            ),
        )
        .await
        .unwrap();
    let attempt = source.reserve().await;
    let sealed = attempt.seal(&source.store).await.unwrap();
    let published = attempt.handoff(&source.store).await.unwrap();
    let member = published.versions().last().unwrap();
    let handoff = HistoryArchiveCatalogHandoff::from_published(
        sealed.claim(),
        &source.capture,
        sealed.artifact(),
        member.location(),
        member.format_version(),
        Utc::now(),
    )
    .unwrap();
    let mut legacy = serde_json::to_value(&previous).unwrap();
    if overlap {
        legacy["versions"][0]["valid_from"] = json!(member.valid_from());
    }
    let observed = serde_json::from_value(legacy).unwrap();
    let result = handoff.catalog_after(&observed, None);
    if overlap {
        assert_eq!(result.unwrap_err().kind(), StorageErrorKind::Conflict);
    } else {
        assert_eq!(result.unwrap(), published);
    }
}

#[rstest]
#[case::adjacent_before(0, 1, true)]
#[case::adjacent_after(3, 4, true)]
#[case::starts_before(0, 2, false)]
#[case::ends_after(2, 4, false)]
#[case::same_interval(1, 3, false)]
#[case::contains_original(0, 4, false)]
#[case::inside_original(1, 2, false)]
#[tokio::test]
async fn archive_handoff_requires_unambiguous_coverage_of_the_whole_version(
    #[case] from: usize,
    #[case] to: usize,
    #[case] queryable: bool,
) {
    let (fixture, source) = memory_source().await;
    let attempt = source.reserve().await;
    let sealed = attempt.seal(&source.store).await.unwrap();
    let original = attempt.handoff(&source.store).await.unwrap();
    let member = &original.versions()[0];
    let start = member.valid_from();
    let end = member.valid_to();
    let middle = start + (end - start) / 2;
    assert!(start < middle && middle < end);
    let boundaries = [
        start - TimeDelta::seconds(1),
        start,
        middle,
        end,
        end + TimeDelta::seconds(1),
    ];

    // Legacy catalogs can contain distinct versions with overlapping intervals. Include
    // two neighbors so overlaps disjoint from the original member stay readable.
    let neighbors = (0..2)
        .map(|_| {
            let mut stored = serde_json::to_value(member).unwrap();
            stored["identity"]["version"] = json!(VersionIdentity::generate());
            stored["valid_from"] = json!(boundaries[from]);
            stored["valid_to"] = json!(boundaries[to]);
            serde_json::from_value(stored).unwrap()
        })
        .collect();
    let observed = original.publish(original.generation(), neighbors).unwrap();
    let handoff = HistoryArchiveCatalogHandoff::from_published(
        sealed.claim(),
        &source.capture,
        sealed.artifact(),
        member.location(),
        member.format_version(),
        Utc::now(),
    )
    .unwrap();
    let replay = handoff.catalog_after(&observed, Some(original.generation()));
    assert_eq!(replay.is_ok(), queryable);

    let id = source.permit.producer().parent().id();
    source.lifetime.release();
    after_repository_release(|| recover(&fixture.storage, &fixture.directory, &fixture.key))
        .await
        .unwrap();
    let isolation = fixture.exclusive_isolation().await;
    let fence = fixture
        .storage
        .read_application_control()
        .await
        .unwrap()
        .fence();
    let request = HistoryArchiveCleanupRequest::new(id, fence, isolation.domain()).unwrap();
    let HistoryArchiveHandoffStatus::Published(retained) = fixture
        .storage
        .load_history_archive_handoff(&request)
        .await
        .unwrap()
    else {
        panic!("expected the original published claim");
    };
    let recovered = HistoryArchiveRetainedHandoff::from_catalog(
        retained.attempt().clone(),
        &source.capture,
        original.generation(),
        &observed,
    );
    assert_eq!(recovered.is_ok(), queryable);
}

#[tokio::test]
async fn different_provider_preserves_the_committed_handoff_reservation() {
    let (fixture, source) = memory_source().await;
    let attempt = source.reserve().await;
    attempt.seal(&source.store).await.unwrap();
    let catalog = attempt.handoff(&source.store).await.unwrap();
    let id = source.permit.producer().parent().id();
    source.lifetime.release();
    let other = fixture
        .root
        .canonicalize()
        .unwrap()
        .join("unrelated-provider");
    fs::DirBuilder::new().mode(0o700).create(&other).unwrap();
    let other_store = FilesystemArtifactStore::open(&other).await.unwrap();
    other_store
        .register_destination(&Destination::new(source.location.destination(), "other").unwrap())
        .await
        .unwrap();
    let original =
        ArtifactCreationIntent::decode(attempt.claim().request().intent().encoded()).unwrap();
    let local = ArtifactCreationIntent::new(
        original.identity().clone(),
        original.limits(),
        *original.operation(),
        *original.incarnation(),
        *original.request_commitment(),
    )
    .unwrap();
    let local = other_store.bind_intent(local).await.unwrap();
    assert_ne!(local, original);
    assert!(
        after_repository_release(|| recover_with_archive_cleanup(
            &fixture.storage,
            &fixture.directory,
            &fixture.key,
            Some((id, &other))
        ))
        .await
        .is_err()
    );
    assert_claim_blocks_release(&fixture).await;
    assert!(
        source
            .store
            .published_manifest(catalog.versions()[0].location())
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn filesystem_handoff_retry_returns_the_committed_catalog_generation() {
    let (_fixture, source) = memory_source().await;
    let attempt = source.reserve().await;
    let reference = attempt
        .seal(&source.store)
        .await
        .unwrap()
        .artifact()
        .reference();
    let catalog = attempt.handoff(&source.store).await.unwrap();
    assert_eq!(catalog.versions()[0].location(), &reference);
    assert_eq!(
        catalog.generation().value(),
        source.capture.generation().value() + 1
    );
    assert_eq!(attempt.handoff(&source.store).await.unwrap(), catalog);
}

#[rstest]
#[case::successor(1)]
#[case::later(2)]
#[tokio::test]
async fn filesystem_handoff_rejects_an_identical_location_published_without_its_claim(
    #[case] publications: usize,
) {
    let (_fixture, source) = memory_source().await;
    let attempt = source.reserve().await;
    let sealed = attempt.seal(&source.store).await.unwrap();
    let intent =
        ArtifactCreationIntent::decode(attempt.claim().request().intent().encoded()).unwrap();
    let OwnedArtifactResolution::Established { artifact, .. } =
        source.store.resolve_owned(&intent).await.unwrap()
    else {
        panic!("sealed attempt missing");
    };
    let reference = source
        .store
        .publish_owned(&artifact, sealed.artifact())
        .await
        .unwrap();
    let descriptor =
        HistoryArchiveDescriptor::new(source.capture.hot().unwrap(), vec![], 2, reference.clone())
            .unwrap();
    let mut generation = source.capture.generation();
    for _ in 0..publications {
        generation = source
            .storage
            .run_in_scope(
                source.permit.execution_scope().clone(),
                source.storage.publish_history_archive(
                    generation,
                    vec![descriptor.clone()],
                    &source.permit,
                ),
            )
            .await
            .unwrap()
            .generation();
    }
    let handoff = HistoryArchiveCatalogHandoff::from_published(
        attempt.claim(),
        &source.capture,
        sealed.artifact(),
        &reference,
        2,
        Utc::now(),
    )
    .unwrap();
    let rejected = source
        .storage
        .run_in_scope(
            source.permit.execution_scope().clone(),
            source.storage.handoff_history_archive(handoff),
        )
        .await
        .unwrap_err();
    assert_eq!(rejected.kind(), StorageErrorKind::Conflict);
}

#[tokio::test]
async fn claimed_segment_replays_an_identical_unsealed_block() {
    let (_fixture, source) = memory_source().await;
    let attempt = source.reserve().await;
    let intent =
        ArtifactCreationIntent::decode(attempt.claim().request().intent().encoded()).unwrap();
    let OwnedArtifactAdmission::Created(receipt) =
        source.store.create_owned(&intent).await.unwrap()
    else {
        panic!("fresh claim");
    };
    // Reproduce the exact single-row block from the pre-compression writer.
    // This independent fixture catches a changed header, index layout or footer.
    let (scope, record) = original_record(&source);
    let mut bytes = b"HUBH\x02".to_vec();
    let mut frame = |value: Vec<u8>| {
        let start = bytes.len() as u32;
        let len = value.len() as u32;
        bytes.extend_from_slice(&len.to_le_bytes());
        bytes.extend_from_slice(&value);
        (start, len + 4)
    };
    frame(serde_json::to_vec(&scope).unwrap());
    let (offset, length) = frame(serde_json::to_vec(&record).unwrap());
    let interval = record.interval();
    bytes.extend_from_slice(interval.resource().as_bytes());
    bytes.extend_from_slice(interval.version().as_bytes());
    for time in [interval.valid_from(), interval.valid_to()] {
        bytes.extend_from_slice(&time.timestamp().to_le_bytes());
        bytes.extend_from_slice(&time.timestamp_subsec_nanos().to_le_bytes());
    }
    bytes.extend_from_slice(&offset.to_le_bytes());
    bytes.extend_from_slice(&length.to_le_bytes());
    bytes.extend_from_slice(&64u32.to_le_bytes());
    bytes.extend_from_slice(b"HUBI\x02");
    assert!(bytes.len() <= intent.limits().block_bytes() as usize);
    source
        .store
        .append_owned(&receipt, 0, &bytes)
        .await
        .unwrap();
    let result = attempt.seal(&source.store).await.unwrap();
    assert_eq!(result.artifact().manifest().byte_size(), bytes.len() as u64);
    assert_eq!(
        source.store.block(intent.identity(), 0).await.unwrap(),
        Some(bytes)
    );
}

#[tokio::test]
async fn claimed_segment_rejects_substituted_sealed_bytes() {
    let (_fixture, source) = memory_source().await;
    let attempt = source.reserve().await;
    let intent =
        ArtifactCreationIntent::decode(attempt.claim().request().intent().encoded()).unwrap();
    let OwnedArtifactAdmission::Created(receipt) =
        source.store.create_owned(&intent).await.unwrap()
    else {
        panic!("fresh claim");
    };
    let session = receipt.session(&source.store);
    let mut writer = ArtifactWriter::new(&session, intent.identity().clone(), intent.limits())
        .await
        .unwrap();
    writer
        .write(b"valid artifact with substituted content")
        .await
        .unwrap();
    writer.seal().await.unwrap();
    assert!(matches!(
        attempt.seal(&source.store).await,
        Err(ApiError::InternalServerError(_))
    ));
    assert!(matches!(
        source.store.resolve_owned(&intent).await.unwrap(),
        OwnedArtifactResolution::Established {
            phase: OwnedArtifactPhase::Sealed,
            ..
        }
    ));
}

#[rstest]
#[case::live_seal(true)]
#[case::recovered_claim(false)]
#[tokio::test]
async fn warm_publication_rechecks_sealed_bytes_before_handoff(#[case] live: bool) {
    let (fixture, source) = memory_source().await;
    let attempt = source.reserve().await;
    let sealed = attempt.seal(&source.store).await.unwrap();
    let intent =
        ArtifactCreationIntent::decode(attempt.claim().request().intent().encoded()).unwrap();
    let id = Uuid::from_bytes(*intent.identity().artifact().as_bytes());
    let block = fixture
        .root
        .join("provider")
        .join("artifacts")
        .join(id.simple().to_string())
        .join("00000000.block");
    let mut bytes = fs::read(&block).unwrap();
    bytes[0] ^= 1;
    fs::write(block, bytes).unwrap();

    let result = if live {
        sealed.publish(&source.store).await.map(|_| ())
    } else {
        attempt.handoff(&source.store).await.map(|_| ())
    };
    assert!(result.is_err());
    assert!(matches!(
        source.store.resolve_owned(&intent).await.unwrap(),
        OwnedArtifactResolution::Established {
            phase: OwnedArtifactPhase::Sealed,
            ..
        }
    ));
}

#[tokio::test]
async fn claimed_segment_refuses_a_different_store_before_creating_bytes() {
    let (fixture, source) = memory_source().await;
    let attempt = source.reserve().await;
    let path = fixture
        .root
        .canonicalize()
        .unwrap()
        .join("different-provider");
    fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
    let other = FilesystemArtifactStore::open(path).await.unwrap();
    other
        .register_destination(&Destination::new(source.location.destination(), "other").unwrap())
        .await
        .unwrap();
    let intent =
        ArtifactCreationIntent::decode(attempt.claim().request().intent().encoded()).unwrap();
    let local = ArtifactCreationIntent::new(
        intent.identity().clone(),
        intent.limits(),
        *intent.operation(),
        *intent.incarnation(),
        *intent.request_commitment(),
    )
    .unwrap();
    let local = other.bind_intent(local).await.unwrap();
    assert!(attempt.seal(&other).await.is_err());
    assert!(matches!(
        other.resolve_owned(&local).await.unwrap(),
        OwnedArtifactResolution::Pending
    ));
}

#[tokio::test]
async fn claimed_segment_rechecks_catalog_generation_before_creating_an_attempt() {
    let (_fixture, source) = memory_source().await;
    let attempt = source.reserve().await;
    publish_other_segment_at(&source, source.capture.generation()).await;
    assert!(matches!(
        attempt.seal(&source.store).await,
        Err(ApiError::Conflict(_))
    ));
    let intent =
        ArtifactCreationIntent::decode(attempt.claim().request().intent().encoded()).unwrap();
    assert!(matches!(
        source.store.resolve_owned(&intent).await.unwrap(),
        OwnedArtifactResolution::Pending
    ));
}

#[tokio::test]
async fn identical_verified_checkpoint_rechecks_catalog_generation() {
    let (_fixture, source) = memory_source().await;
    let attempt = source.reserve().await;
    let sealed = attempt.seal(&source.store).await.unwrap();
    publish_other_segment_at(&source, source.capture.generation()).await;
    let checkpoint = attempt
        .claim()
        .verified_checkpoint(sealed.artifact())
        .unwrap();
    let error = source
        .storage
        .run_in_scope(
            source.permit.execution_scope().clone(),
            source
                .storage
                .checkpoint_verified_history_archive(checkpoint),
        )
        .await
        .unwrap_err();
    assert_eq!(error.kind(), StorageErrorKind::Conflict);
}

async fn publish_other_segment_at(
    source: &ArchiveSource,
    generation: HistoryArchiveCatalogGeneration,
) {
    let replacement = other_segment(source).await;
    let reference = source.store.publish(replacement.proof()).await.unwrap();
    source
        .record_location(generation, reference, replacement.format_version())
        .await;
}

#[tokio::test]
async fn unknown_filesystem_destination_preserves_the_unclaimed_producer() {
    let (_fixture, source) = memory_source().await;
    let unknown = ArtifactIdentity::new(DestinationId::generate());
    let result = ClaimedFilesystemHistory::reserve(
        &source.storage,
        &source.store,
        &source.capture,
        &source.permit,
        unknown,
    )
    .await;
    assert!(matches!(result, Err(ApiError::NotFound(_))));
    source.reserve().await;
}

#[tokio::test]
async fn recovery_fences_a_committed_claim_before_its_first_provider_create() {
    let storage = StorageHandle::memory();
    let fixture = Fixture::with_storage(storage.clone()).await;
    let provider = fixture.root.canonicalize().unwrap().join("provider");
    fs::DirBuilder::new().mode(0o700).create(&provider).unwrap();
    recover_unstarted_claim(&fixture, storage, &provider).await;
}

async fn recover_unstarted_claim(fixture: &Fixture, runtime: StorageHandle, provider: &Path) {
    let root = fixture.root.canonicalize().unwrap();
    let source = archive_source(runtime, &root).await;
    let id = source.reserve().await.claim().manifest().publication_id();
    source.lifetime.release();
    after_repository_release(|| recover(&fixture.storage, &fixture.directory, &fixture.key))
        .await
        .unwrap();
    assert_claim_blocks_release(fixture).await;
    let isolation = fixture.exclusive_isolation().await;
    let fence = fixture
        .storage
        .read_application_control()
        .await
        .unwrap()
        .fence();
    let request = HistoryArchiveCleanupRequest::new(id, fence, isolation.domain()).unwrap();
    let claim = fixture
        .storage
        .load_history_archive_cleanup(&request)
        .await
        .unwrap();
    assert!(claim.verified_reference().is_none());
    let intent = ArtifactCreationIntent::decode(claim.encoded_intent()).unwrap();
    drop(isolation);
    let store = FilesystemArtifactStore::open_existing(provider)
        .await
        .unwrap();
    assert!(matches!(
        store.resolve_owned(&intent).await.unwrap(),
        OwnedArtifactResolution::Pending
    ));
    after_repository_release(|| {
        recover_with_archive_cleanup(
            &fixture.storage,
            &fixture.directory,
            &fixture.key,
            Some((id, provider)),
        )
    })
    .await
    .unwrap();
    let OwnedArtifactAdmission::ResumedSameOwner {
        artifact,
        phase: OwnedArtifactPhase::Fenced,
    } = store.create_owned(&intent).await.unwrap()
    else {
        panic!("late producer must be fenced");
    };
    assert!(store.append_owned(&artifact, 0, b"late").await.is_err());
    after_repository_release(|| reapply(&fixture.storage, &fixture.directory, &fixture.key))
        .await
        .unwrap();
    fixture.storage.admit_application_work().await.unwrap();
}
