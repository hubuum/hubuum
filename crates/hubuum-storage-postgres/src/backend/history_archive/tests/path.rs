use super::super::path::validated_capture_on;
use super::snapshot::SnapshotReader;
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

#[tokio::test]
async fn path_snapshot_keeps_one_view_during_withdrawal() {
    let reader = SnapshotReader::new().await;
    let storage = &reader.storage;
    let permit = reader.owner.permit();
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
    reader.install([&leaf, &ancestor]).await;
    let during = storage
        .run_in_scope(
            permit.execution_scope().clone(),
            storage
                .runtime()
                .with_history_archive_snapshot(permit, async |connection| {
                    let root = validated_capture_on(connection, &first, principal).await?;
                    // Commit on a different connection between the two reads. No sleeps,
                    // test hooks or assumptions about how the two futures are scheduled.
                    reader
                        .invalidate(ancestor.id(), SnapshotReader::WITHDRAW)
                        .await?;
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

    reader.finish([leaf.id(), ancestor.id()]).await;
    during.unwrap();
    assert_eq!(
        StorageError::from(after.unwrap_err()).kind(),
        StorageErrorKind::Unavailable
    );
}
