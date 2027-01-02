use super::super::path::validated_capture_on;
use super::*;
use hubuum_domain::{IdentityReference, VersionIdentity};
use hubuum_storage_core::artifacts::{ArtifactIdentity, ArtifactReference};
use serde_json::json;

fn path_capture(
    permit: &HistoryArchiveExecutionPermit,
    principal: PrincipalIdentity,
    group: HistoryArchiveReadGroup,
    now: DateTime<Utc>,
) -> HistoryArchiveCapture {
    let identity =
        StorageRecordIdentity::new(ResourceIdentity::generate(), VersionIdentity::generate());
    let evidence = StorageIdentityEvidence::try_new(
        Some(StorageIdentitySubject::Resource {
            identity: IdentityReference::Known {
                identity: identity.resource(),
            },
            version: identity.version(),
        }),
        Default::default(),
    )
    .unwrap();
    let start = now - chrono::Duration::seconds(2);
    let row = HistoryArchiveRow::new(
        identity,
        start,
        Some(now - chrono::Duration::seconds(1)),
        json!({"id":1,"name":"collection","description":"","created_at":start,
               "updated_at":start,"revision":1,"logical_identity":evidence}),
    )
    .unwrap();
    let descriptor = HistoryArchiveDescriptor::new(
        &row,
        Vec::new(),
        3,
        ArtifactReference::from_catalog(ArtifactIdentity::new(DestinationId::generate()), [42; 32]),
    )
    .unwrap();
    let empty = HistoryArchiveCatalog::empty(identity.resource());
    let catalog = empty.publish(empty.generation(), vec![descriptor]).unwrap();
    let request = HistoryArchiveCaptureRequest::new(
        principal,
        HistoryArchiveSelection::new(
            StorageBackupHistorySection::CollectionHistory,
            identity.resource(),
            HistoryArchivePoint::Exact {
                version: identity.version(),
            },
        ),
        catalog.generation(),
        now + chrono::Duration::hours(1),
    )
    .with_read_group(group);
    HistoryArchiveCapture::capture_for_execution(
        request,
        &catalog,
        permit,
        HistoryArchiveInput::Available(row),
        now,
        None,
    )
    .unwrap()
}

async fn begin_owner(connection: &mut PostgresConnection) {
    connection
        .batch_execute("BEGIN; SET LOCAL lock_timeout='5s'")
        .await
        .unwrap();
    if database_role_tests_enabled() {
        sql_query("SELECT set_config('role',$1,true)")
            .bind::<Text, _>(integration_test_database_roles().owner().as_str())
            .execute(connection)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn path_snapshot_keeps_one_view_during_withdrawal() {
    let storage = PostgresStorage::unobserved(integration_test_pool(2));
    let registration = storage.register_runtime().await.unwrap();
    let application = storage
        .capture_application_execution(Some(registration.owner()))
        .await
        .unwrap();
    let owner = storage
        .run_in_scope(
            StorageExecutionScope::default().with_application_access(application),
            storage.admit_history_archive_execution(),
        )
        .await
        .unwrap();
    let permit = owner.permit();
    let principal = PrincipalIdentity::generate();
    let now = Utc::now();
    let leaf = path_capture(permit, principal, HistoryArchiveReadGroup::start(), now);
    let ancestor = path_capture(
        permit,
        principal,
        HistoryArchiveReadGroup::join(leaf.id()).unwrap(),
        now,
    );
    let pin = |capture: &HistoryArchiveCapture| {
        HistoryArchivePathPin::new(capture, "collection".into(), permit.clone(), None).unwrap()
    };
    let first = pin(&leaf);
    let second = pin(&ancestor);
    let pool = if database_role_tests_enabled() {
        integration_test_migration_pool(1)
    } else {
        integration_test_pool(1)
    };
    let mut writer = pool.get().await.unwrap();
    begin_owner(&mut writer).await;
    for pin in [&leaf, &ancestor] {
        sql_query("WITH saved AS (
            INSERT INTO hubuum_control.history_archive_captures(id,principal,expires_at,material,bytes)
            VALUES ($1,$2,$3,$4,octet_length($4::text)+64) RETURNING bytes)
            UPDATE hubuum_control.history_archive_capture_capacity
            SET captures=captures+1, bytes=bytes+(SELECT bytes FROM saved) WHERE id=1")
            .bind::<SqlUuid,_>(pin.id())
            .bind::<SqlUuid,_>(Uuid::from_bytes(*principal.as_bytes()))
            .bind::<Timestamptz,_>(pin.available_until())
            .bind::<Jsonb,_>(serde_json::to_value(pin).unwrap())
            .execute(&mut writer).await.unwrap();
    }
    writer.batch_execute("COMMIT").await.unwrap();
    let during = storage
        .run_in_scope(
            permit.execution_scope().clone(),
            storage
                .runtime()
                .with_history_archive_snapshot(permit, async |connection| {
                    let root = validated_capture_on(connection, &first, principal).await?;
                    // Commit on a different connection between the two reads. No sleeps,
                    // test hooks or assumptions about how the two futures are scheduled.
                    begin_owner(&mut writer).await;
                    sql_query(
                        "UPDATE hubuum_control.history_archive_captures
                       SET retrieval_withdrawn=true WHERE id=$1",
                    )
                    .bind::<SqlUuid, _>(ancestor.id())
                    .execute(&mut writer)
                    .await?;
                    writer.batch_execute("COMMIT").await?;
                    let member = validated_capture_on(connection, &second, principal).await?;
                    member.validate_read_root(&root, Utc::now())?;
                    Ok::<_, PostgresStorageError>(())
                }),
        )
        .await;
    let after = storage
        .run_in_scope(
            permit.execution_scope().clone(),
            storage
                .runtime()
                .with_history_archive_snapshot(permit, async |connection| {
                    validated_capture_on(connection, &second, principal)
                        .await
                        .map(|_| ())
                }),
        )
        .await;

    begin_owner(&mut writer).await;
    sql_query(
        "WITH removed AS (
        DELETE FROM hubuum_control.history_archive_captures WHERE id IN ($1,$2) RETURNING bytes)
        UPDATE hubuum_control.history_archive_capture_capacity
        SET captures=captures-(SELECT count(*) FROM removed),
            bytes=bytes-(SELECT sum(bytes) FROM removed) WHERE id=1",
    )
    .bind::<SqlUuid, _>(leaf.id())
    .bind::<SqlUuid, _>(ancestor.id())
    .execute(&mut writer)
    .await
    .unwrap();
    writer.batch_execute("COMMIT").await.unwrap();
    let completed = owner
        .after_drained(std::future::ready(Ok(())), std::future::ready(Ok(())))
        .await
        .unwrap();
    storage
        .settle_history_producer(completed.producer())
        .await
        .unwrap();
    storage
        .settle_history_publication(completed.into_publication())
        .await
        .unwrap();
    storage.unregister_runtime(registration).await.unwrap();
    during.unwrap();
    assert_eq!(
        StorageError::from(after.unwrap_err()).kind(),
        StorageErrorKind::Unavailable
    );
}
