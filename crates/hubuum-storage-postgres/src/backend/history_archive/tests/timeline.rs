use super::super::timeline::Evidence;
use super::snapshot::SnapshotReader;
use super::*;

#[rstest]
#[case::withdrawn(SnapshotReader::WITHDRAW)]
#[case::expired(
    "UPDATE hubuum_control.history_archive_captures SET expires_at=clock_timestamp() WHERE id=$1"
)]
#[tokio::test]
async fn timeline_snapshot_rejects_later_pin_changes(#[case] change: &str) {
    let reader = SnapshotReader::new().await;
    let storage = &reader.storage;
    let permit = reader.owner.permit();
    let principal = PrincipalIdentity::generate();
    let catalog = HistoryArchiveCatalog::empty(ResourceIdentity::generate());
    let now = Utc::now();
    let capture = |at| {
        let request = HistoryArchiveCaptureRequest::new(
            principal,
            HistoryArchiveSelection::new(
                StorageBackupHistorySection::CollectionHistory,
                catalog.resource(),
                HistoryArchivePoint::AsOf { at },
            ),
            catalog.generation(),
            now + chrono::Duration::hours(1),
        )
        .for_retained_read();
        HistoryArchiveCapture::capture_for_execution(
            request,
            &catalog,
            permit,
            HistoryArchiveInput::Unavailable,
            now,
            None,
        )
        .unwrap()
    };
    let first = capture(now - chrono::Duration::seconds(2));
    let second = capture(now - chrono::Duration::seconds(1));
    reader.install([&first, &second]).await;
    let check = HistoryArchiveTimelineCheck::new(
        vec![&first, &second],
        &catalog,
        StorageAuthorizationPrincipal::new(PrincipalId::new(1).unwrap(), []),
        None,
        CollectionId::new(1).unwrap(),
        "timeline".into(),
        permit,
    )
    .unwrap();
    let expected = Evidence::new(&check).unwrap();
    let during = storage
        .run_in_scope(
            permit.execution_scope().clone(),
            storage
                .runtime()
                .with_history_archive_snapshot(permit, async |connection| {
                    expected.validate_pins_on(connection).await?;
                    // Only the second pin changes. Neither the captured JSON
                    // nor the original application's clock can reveal this.
                    reader.invalidate(second.id(), change).await?;
                    expected.validate_pins_on(connection).await
                }),
        )
        .await;
    let after = storage
        .run_in_scope(
            permit.execution_scope().clone(),
            storage
                .runtime()
                .with_history_archive_snapshot(permit, async |connection| {
                    expected.validate_pins_on(connection).await
                }),
        )
        .await;
    reader.finish([first.id(), second.id()]).await;
    during.unwrap();
    assert_eq!(after.unwrap_err().kind(), StorageErrorKind::NotFound);
}
