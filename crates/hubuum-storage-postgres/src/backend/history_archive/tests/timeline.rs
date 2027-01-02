use super::super::timeline::Evidence;
use super::snapshot::SnapshotReader;
use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

fn captures(
    permit: &HistoryArchiveExecutionPermit,
    principal: PrincipalIdentity,
    catalog: &HistoryArchiveCatalog,
) -> [HistoryArchiveCapture; 2] {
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
            catalog,
            permit,
            HistoryArchiveInput::Unavailable,
            now,
            None,
        )
        .unwrap()
    };
    [2, 1].map(|offset| capture(now - chrono::Duration::seconds(offset)))
}

fn check<'a>(
    permit: &'a HistoryArchiveExecutionPermit,
    catalog: &'a HistoryArchiveCatalog,
    pins: [&'a HistoryArchiveCapture; 2],
) -> HistoryArchiveTimelineCheck<'a> {
    HistoryArchiveTimelineCheck::new(
        pins.to_vec(),
        catalog,
        StorageAuthorizationPrincipal::new(PrincipalId::new(1).unwrap(), []),
        None,
        CollectionId::new(1).unwrap(),
        "timeline".into(),
        permit,
    )
    .unwrap()
}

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
    let [first, second] = captures(permit, principal, &catalog);
    reader.install([&first, &second]).await;
    let check = check(permit, &catalog, [&first, &second]);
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

#[tokio::test]
async fn timeline_checkpoint_loses_all_access_when_a_later_pin_is_withdrawn() {
    let reader = SnapshotReader::new().await;
    let permit = reader.owner.permit();
    let principal = PrincipalIdentity::generate();
    let catalog = HistoryArchiveCatalog::empty(ResourceIdentity::generate());
    let [first, second] = captures(permit, principal, &catalog);
    reader.install([&first, &second]).await;
    let id = Uuid::new_v4();
    let stage = HistoryArchiveTimelineStage::new(
        check(permit, &catalog, [&first, &second]),
        id,
        b"{}".to_vec(),
        vec![None, None],
    )
    .unwrap();
    // Use the protected pin function directly. This fixture has no application
    // collection or grant and exercises the reader and capture locks in isolation.
    let expected = Evidence::new(stage.check()).unwrap();
    let attempts = AtomicUsize::new(0);
    reader
        .storage
        .run_in_scope(
            permit.execution_scope().clone(),
            reader
                .storage
                .runtime()
                .with_history_archive_checkpoint_transaction(permit, async |connection| {
                    if attempts.fetch_add(1, Ordering::Relaxed) == 0 {
                        // Force a write to the shared capacity row after this
                        // transaction's snapshot, as an unrelated capture would.
                        expected.validate_pins_on(connection).await?;
                        reader
                            .invalidate(
                                first.id(),
                                "UPDATE hubuum_control.history_archive_capture_capacity
                            SET bytes=bytes WHERE id=1 AND EXISTS
                              (SELECT 1 FROM hubuum_control.history_archive_captures WHERE id=$1)",
                            )
                            .await?;
                    }
                    expected.stage_pins_on(connection, &stage).await
                }),
        )
        .await
        .unwrap();
    assert!(attempts.into_inner() >= 2);
    let fresh = SnapshotReader::new().await;
    let replacement = fresh.owner.permit();
    let load = || {
        fresh.storage.run_in_scope(
            replacement.execution_scope().clone(),
            fresh
                .storage
                .load_history_archive_timeline(id, principal, replacement),
        )
    };
    let snapshot = load()
        .await
        .unwrap()
        .expect("checkpoint under a fresh runtime");
    let (sources, _, _) = snapshot.into_parts();
    let resumed = sources
        .check(
            StorageAuthorizationPrincipal::new(PrincipalId::new(1).unwrap(), []),
            None,
            "timeline".into(),
            replacement,
        )
        .unwrap();
    let evidence = Evidence::new(&resumed).unwrap();
    let validate = || {
        fresh.storage.run_in_scope(
            replacement.execution_scope().clone(),
            fresh
                .storage
                .runtime()
                .with_history_archive_snapshot(replacement, async |connection| {
                    evidence.validate_pins_on(connection).await
                }),
        )
    };
    validate().await.unwrap();
    reader
        .invalidate(second.id(), SnapshotReader::WITHDRAW)
        .await
        .unwrap();
    let loaded = load().await.unwrap();
    let checked = validate().await;
    fresh.retire().await;
    reader.finish([first.id(), second.id()]).await;
    assert!(loaded.is_none());
    assert_eq!(checked.unwrap_err().kind(), StorageErrorKind::NotFound);
}
