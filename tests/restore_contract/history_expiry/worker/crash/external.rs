//! One dead runtime leaves both a hot expiry lease and an independent archive write.
use super::*;
use chrono::Utc;
use diesel::sql_types::{Binary, Jsonb, Uuid as SqlUuid};
use hubuum::services::archive::ClaimedFilesystemHistory;
use hubuum::test_support::history_expiry_qualification_storage;
use hubuum_artifacts::{
    ArtifactCreationIntent, ArtifactIdentity, ArtifactStore, Destination, DestinationId,
    FilesystemArtifactStore, OwnedArtifactPhase, OwnedArtifactResolution, OwnedArtifactStore,
};
use std::os::unix::fs::DirBuilderExt;

pub(super) const ARCHIVE_SOURCE: &str = "HUBUUM_TEST_EXPIRY_ARCHIVE_SOURCE";
const PROVIDER: &str = "provider";

pub(super) async fn stage_if_requested(pool: &PostgresPool, scope: &StorageExecutionScope) {
    let Some(source): Option<StorageRecordIdentity> =
        serde_json::from_str(&std::env::var(ARCHIVE_SOURCE).unwrap()).unwrap()
    else {
        return;
    };
    let storage = history_expiry_qualification_storage(pool.clone());
    let owner = storage
        .run_in_scope(scope.clone(), storage.admit_history_archive_execution())
        .await
        .unwrap();
    let permit = owner.permit();
    let capture = storage
        .run_in_scope(
            permit.execution_scope().clone(),
            storage.capture_history_archive(
                HistoryArchiveCaptureRequest::new(
                    PrincipalIdentity::generate(),
                    HistoryArchiveSelection::new(
                        StorageBackupHistorySection::CollectionHistory,
                        source.resource(),
                        HistoryArchivePoint::Exact {
                            version: source.version(),
                        },
                    ),
                    HistoryArchiveCatalogGeneration::default(),
                    Utc::now() + chrono::Duration::hours(1),
                ),
                permit,
            ),
        )
        .await
        .unwrap();
    let store = FilesystemArtifactStore::open(std::env::current_dir().unwrap().join(PROVIDER))
        .await
        .unwrap();
    let destination = Destination::new(DestinationId::generate(), "expiry-crash").unwrap();
    store.register_destination(&destination).await.unwrap();
    let attempt = ClaimedFilesystemHistory::reserve(
        &storage,
        &store,
        &capture,
        permit,
        ArtifactIdentity::new(destination.id()),
    )
    .await
    .unwrap();
    // The independent producer has verified bytes but has made no catalog handoff.
    // Dropping the in-process handles leaves both durable owners charged.
    attempt.seal(&store).await.unwrap();
}

#[derive(diesel::QueryableByName)]
struct Claim {
    #[diesel(sql_type = SqlUuid)]
    publication_id: Uuid,
    #[diesel(sql_type = Binary)]
    encoded_intent: Vec<u8>,
}

// Read the exact attempt from retained evidence, including on the panic path.
async fn retained_claim(pool: &PostgresPool, source: StorageRecordIdentity) -> Option<Claim> {
    with_transaction(pool, async |connection| {
        if database_role_tests_enabled() {
            diesel::sql_query("SELECT set_config('role',$1,true)")
                .bind::<Text, _>(integration_test_database_roles().owner().as_str())
                .execute(connection)
                .await?;
        }
        let mut rows = diesel::sql_query(
            "SELECT publication_id, encoded_intent
               FROM hubuum_control.history_archive_publication_claims
              WHERE convert_from(material, 'UTF8')::jsonb->'identity' = $1",
        )
        .bind::<Jsonb, _>(json!(source))
        .get_results::<Claim>(connection)
        .await?;
        assert!(rows.len() <= 1);
        Ok::<_, PostgresStorageError>(rows.pop())
    })
    .await
    .unwrap()
}

async fn phase(provider: &Path, intent: &ArtifactCreationIntent) -> OwnedArtifactPhase {
    let store = FilesystemArtifactStore::open_existing(provider)
        .await
        .unwrap();
    match store.resolve_owned(intent).await.unwrap() {
        OwnedArtifactResolution::Established { phase, .. } => phase,
        OwnedArtifactResolution::Pending => panic!("missing owned filesystem attempt"),
    }
}

#[tokio::test]
async fn hot_expiry_replay_waits_for_the_killed_workers_external_claim() {
    with_signed_restore(StorageBackendKind::Postgres, verify_external_claim).await;
}

async fn verify_external_claim(signed: SignedRestore<'_>, admitted: &mut Option<AdmittedBackup>) {
    let SignedRestore {
        fixture,
        pool,
        repository,
        key_file,
        trace,
    } = signed;
    let storage = fixture.storage();
    let provider = repository
        .parent()
        .unwrap()
        .canonicalize()
        .unwrap()
        .join(PROVIDER);
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&provider)
        .unwrap();
    let (key, closed) = expiry_source(fixture).await;
    let collection = fixture
        .create_collection(&TestScope::new().scoped_name("archive_source"), "original")
        .await
        .unwrap();
    let other = HistorySource::Collection(collection.id());
    let source = current_identity(fixture, other.target()).await;
    other.update(fixture, "live").await;
    let backup = fixture.capture(true).await.unwrap();
    let mut survivors = FamilyImage::read(backup.clone(), Family::Collection);
    survivors.remove_expected(&closed);

    let before_cleanup = AssertUnwindSafe(async {
        let (batch, task) =
            crash_worker_with_archive(&signed, key, StopAfter::FirstRemoval, Some(source)).await;
        *admitted = Some(AdmittedBackup {
            batch,
            backup: backup.clone(),
        });
        assert_eq!(all_ownership(pool, task).await, (1, 1, 1));
        let claim = retained_claim(pool, source).await.unwrap();
        let intent = ArtifactCreationIntent::decode(&claim.encoded_intent).unwrap();
        assert_eq!(phase(&provider, &intent).await, OwnedArtifactPhase::Sealed);
        let crashed = storage.capture_history_lifecycle().await.unwrap();
        let partial = crashed.control().authority().expiry().intent(batch).unwrap();
        assert_eq!(partial.removals().len(), 1);
        assert_eq!(partial.manifest().members().len(), closed.len());

        fixture
            .recover_without_replay(repository, key_file)
            .await
            .unwrap();
        assert_eq!(all_ownership(pool, task).await, (0, 0, 1));
        let blocked = fixture.reapply_recovered_control(repository, key_file).await;
        assert!(
            matches!(blocked, Err(ApiError::ServiceUnavailable(ref message))
                if message.contains("History publication drivers or producers lack positive retirement")),
            "unresolved provider must block replay: {blocked:?}"
        );
        assert!(storage.capture_application_execution(None).await.is_err());
        let held = storage.capture_history_lifecycle().await.unwrap();
        assert_eq!(
            held.control().authority().expiry().intent(batch),
            Some(partial)
        );
        let retained = retained_claim(pool, source).await.unwrap();
        assert_eq!(retained.publication_id, claim.publication_id);
        assert_eq!(retained.encoded_intent, claim.encoded_intent);
        assert_eq!(phase(&provider, &intent).await, OwnedArtifactPhase::Sealed);
        (task, partial.clone(), intent)
    })
    .catch_unwind()
    .await;

    // Even a failed assertion or a child that exited before announcing its batch
    // can leave a committed claim. Only reconcile this fixture's exact source.
    let recovery = if let Some(claim) = retained_claim(pool, source).await {
        fixture
            .recover_with_archive_cleanup(repository, key_file, claim.publication_id, &provider)
            .await
    } else {
        fixture.recover_without_replay(repository, key_file).await
    };
    if admitted.is_none()
        && let Ok(snapshot) = storage.capture_history_lifecycle().await
        && let Some(entry) = snapshot
            .control()
            .authority()
            .expiry()
            .intents()
            .iter()
            .find(|entry| entry.manifest().key() == key)
    {
        *admitted = Some(AdmittedBackup {
            batch: entry.identity(),
            backup,
        });
    }
    let (task, partial, intent) = before_cleanup.unwrap_or_else(|panic| resume_unwind(panic));
    recovery.unwrap();
    assert_eq!(all_ownership(pool, task).await, (0, 0, 0));
    assert_eq!(phase(&provider, &intent).await, OwnedArtifactPhase::Fenced);
    assert!(storage.capture_application_execution(None).await.is_err());

    trace.operations.lock().unwrap().clear();
    fixture
        .reapply_recovered_control(repository, key_file)
        .await
        .unwrap();
    storage.capture_application_execution(None).await.unwrap();
    trace.assert_captures(closed.len(), 1);
    let replayed = storage.capture_history_lifecycle().await.unwrap();
    let complete = replayed
        .control()
        .authority()
        .expiry()
        .intent(partial.identity())
        .unwrap();
    assert!(complete.is_complete());
    assert_eq!(complete.manifest(), partial.manifest());
    assert!(complete.removals().contains(&partial.removals()[0]));
    assert_eq!(
        FamilyImage::read(fixture.capture(true).await.unwrap(), Family::Collection),
        survivors
    );
}
