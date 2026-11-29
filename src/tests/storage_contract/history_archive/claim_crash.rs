use super::*;
use crate::errors::ApiError;
use crate::services::archive::ClaimedFilesystemHistory;
use crate::services::deletion_recovery::{
    RuntimeRecoveryLifetime, reapply, recover, recover_with_archive_cleanup,
    require_runtime_permit,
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
    ArtifactCreationIntent, ArtifactManifest, ArtifactStore, FilesystemArtifactStore,
    ManifestBuilder, OwnedArtifactAdmission, OwnedArtifactPhase, OwnedArtifactResolution,
    OwnedArtifactStore, VerifiedArtifact,
};
use hubuum_storage_postgres::test_support::{IsolatedRestoreTarget, integration_test_database_url};
use hubuum_storage_postgres::{PostgresPool, PostgresStorageError, with_connection};
use std::fs;
use std::os::unix::fs::DirBuilderExt;
use std::path::Path;
use tokio::process::Command;
use tokio::time::{sleep, timeout};
use uuid::Uuid;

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
    let root = std::env::current_dir().unwrap();
    let storage =
        StorageHandle::postgres(postgres_test_pool(&claim_test_runtime_database_url(), 4));
    let source = archive_source(storage, &root).await;
    let claim = source.reserve().await;
    claim.seal(&source.store).await.unwrap();
    claim.handoff(&source.store).await.unwrap();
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
        stage_archive(storage, &root, true).await
    };
    signal_archive_commit(&root, id).await;
}

struct ArchiveSource {
    storage: StorageHandle,
    lifetime: RuntimeRecoveryLifetime,
    permit: HistoryArchiveExecutionPermit,
    owner: Option<HistoryArchiveExecutionOwner>,
    capture: HistoryArchiveCapture,
    store: FilesystemArtifactStore,
    location: ArtifactIdentity,
}

async fn archive_source(storage: StorageHandle, root: &Path) -> ArchiveSource {
    let options = serde_json::from_value(json!({
        "directory": root.join("repository"),
        "key": root.join("key"),
    }))
    .unwrap();
    // The fixture checkpoint has finished. A parallel fork can still hold
    // its lock descriptor briefly until exec.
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
                    Utc::now() + TimeDelta::hours(1),
                ),
                permit,
            ),
        )
        .await
        .unwrap();

    let store = FilesystemArtifactStore::open(root.join("provider"))
        .await
        .unwrap();
    let destination = Destination::new(DestinationId::generate(), prefix("claim-crash")).unwrap();
    store.register_destination(&destination).await.unwrap();
    ArchiveSource {
        storage,
        lifetime: isolation,
        permit: permit.clone(),
        owner: Some(owner),
        capture,
        store,
        location: ArtifactIdentity::new(destination.id()),
    }
}

async fn stage_archive(
    storage: StorageHandle,
    root: &Path,
    bound: bool,
) -> (Uuid, RuntimeRecoveryLifetime) {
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
    (permit.producer().parent().id(), isolation)
}

impl ArchiveSource {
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
async fn retained_claim(pool: &PostgresPool, id: Uuid) -> (ArtifactCreationIntent, Uuid) {
    #[derive(QueryableByName)]
    struct Claim {
        #[diesel(sql_type = sql_types::Binary)]
        encoded_intent: Vec<u8>,
        #[diesel(sql_type = sql_types::Uuid)]
        capture_id: Uuid,
    }
    let row = with_connection(pool, async |connection| {
        sql_query("SELECT a.encoded_intent, a.capture_id FROM hubuum_control.history_archive_publication_claims a
            JOIN hubuum_control.history_publication_owners p ON p.id=a.publication_id AND p.ownership_token=a.publication_ownership
            JOIN hubuum_control.history_publication_producers c ON c.publication_id=p.id AND c.id=a.producer_id AND c.ownership_token=a.producer_ownership
            JOIN hubuum_control.history_archive_captures h ON h.id=a.capture_id
            WHERE p.id=$1 AND p.producer_count=1 AND c.publication_claimed AND NOT c.retired AND h.publication_claimed")
            .bind::<sql_types::Uuid,_>(id).get_result::<Claim>(connection).await.map_err(PostgresStorageError::from)
    }).await.unwrap();
    (
        ArtifactCreationIntent::decode(&row.encoded_intent).unwrap(),
        row.capture_id,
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

#[tokio::test]
async fn interrupted_filesystem_publication_requires_exact_cleanup_before_release() {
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
    let fixture = Fixture::with_storage(StorageHandle::postgres(admin.clone())).await;
    let provider = fixture.root.join("provider");
    fs::DirBuilder::new().mode(0o700).create(&provider).unwrap();
    let provider = provider.canonicalize().unwrap();
    // Keep the same independent repository through both recoveries. Its
    // authority advances after each release and must never be reinitialized.
    for sealed in [false, true] {
        recover_interrupted_claim(&fixture, &admin, &provider, sealed).await;
    }
    reconcile_committed_native_handoff(&fixture, &admin, &provider).await;
    let runtime_storage = StorageHandle::postgres(postgres_test_pool(&runtime, 4));
    let root = fixture.root.canonicalize().unwrap();
    let live = archive_source(runtime_storage.clone(), &root).await;
    assert_live_completion_rolls_back_and_replays(live, &admin).await;
    let source = archive_source(runtime_storage, &root).await;
    assert_catalog_rollback_can_resume(&source, &admin).await;
}

async fn assert_live_completion_rolls_back_and_replays(
    mut source: ArchiveSource,
    admin: &PostgresPool,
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
    drained.settle().await.unwrap();
    drained.settle().await.unwrap();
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
}

async fn reconcile_committed_native_handoff(
    fixture: &Fixture,
    admin: &PostgresPool,
    provider: &Path,
) {
    let root = fixture.root.canonicalize().unwrap();
    let id = interrupt_archive_process(
        &root,
        "tests::storage_contract::history_archive::claim_crash::committed_archive_producer",
    )
    .await;
    let (intent, capture) = retained_claim(admin, id).await;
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
    assert_eq!(retained_claim(admin, id).await, (intent.clone(), capture));
    #[derive(QueryableByName)]
    struct Check {
        #[diesel(sql_type=sql_types::Bool)]
        valid: bool,
    }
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
async fn assert_catalog_rollback_can_resume(source: &ArchiveSource, admin: &PostgresPool) {
    let attempt = source.reserve().await;
    let sealed = attempt.seal(&source.store).await.unwrap();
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
    let newer = republish_member(source, &published, true).await;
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

async fn recover_interrupted_claim(
    fixture: &Fixture,
    admin: &PostgresPool,
    provider: &Path,
    sealed: bool,
) {
    let id = interrupted_claim(&fixture.root, sealed).await;
    after_repository_release(|| recover(&fixture.storage, &fixture.directory, &fixture.key))
        .await
        .unwrap();
    assert_claim_blocks_release(fixture).await;

    let (intent, capture) = retained_claim(admin, id).await;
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
    assert_eq!(retained_claim(admin, id).await, (intent.clone(), capture));

    // Simulate a lost acknowledgement after physical removal. A fresh provider
    // session can issue the same receipt, but only the control transaction can
    // retire the original native claim and unpin its capture.
    let receipt = store.discard_owned_step(&intent).await.unwrap().unwrap();
    assert_eq!(receipt.encoded_intent(), intent.encode().unwrap());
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
    fixture.storage.admit_application_work().await.unwrap();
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
    let (id, lifetime) = stage_archive(fixture.storage.clone(), &root, bound).await;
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

#[tokio::test]
async fn rotated_recovery_fence_rejects_verified_cleanup_settlement() {
    use hubuum_storage_core::HistoryArchiveCleanupRequest;
    let fixture = Fixture::with_storage(StorageHandle::memory()).await;
    let root = fixture.root.canonicalize().unwrap();
    let provider = root.join("provider");
    fs::DirBuilder::new().mode(0o700).create(&provider).unwrap();
    let (id, lifetime) = stage_archive(fixture.storage.clone(), &root, true).await;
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

#[tokio::test]
async fn sealed_memory_claim_preserves_first_verified_output_through_recovery() {
    let (fixture, source) = memory_source().await;
    let attempt = source.reserve().await;
    let sealed = attempt.seal(&source.store).await.unwrap();
    let expected = sealed.artifact().reference();
    assert_checkpoint_is_write_once(&source, &attempt, sealed.artifact()).await;
    let id = source.permit.producer().parent().id();
    source.lifetime.release();
    after_repository_release(|| recover(&fixture.storage, &fixture.directory, &fixture.key))
        .await
        .unwrap();
    assert_recovered_reference(&fixture, id, Some(expected)).await;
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

async fn other_segment(source: &ArchiveSource) -> HistorySegment {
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
    let settlement = claim
        .after_readback(&receipt, catalog.versions()[0].format_version())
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
    let expected = other_segment(&source).await;
    let other = expected.proof().manifest().identity();
    let first_block = source.store.block(other, 0).await.unwrap().unwrap();
    source
        .store
        .append_owned(&receipt, 0, &first_block)
        .await
        .unwrap();
    let result = attempt.seal(&source.store).await.unwrap();
    assert_eq!(
        result.artifact().manifest().stream_digest(),
        expected.proof().manifest().stream_digest()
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
    publish_other_segment(&source).await;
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
    publish_other_segment(&source).await;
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

async fn publish_other_segment(source: &ArchiveSource) {
    let replacement = other_segment(source).await;
    let reference = source.store.publish(replacement.proof()).await.unwrap();
    let descriptor = HistoryArchiveDescriptor::new(
        source.capture.hot().unwrap(),
        vec![],
        replacement.format_version(),
        reference,
    )
    .unwrap();
    source
        .storage
        .run_in_scope(
            source.permit.execution_scope().clone(),
            source.storage.publish_history_archive(
                source.capture.generation(),
                vec![descriptor],
                &source.permit,
            ),
        )
        .await
        .unwrap();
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
