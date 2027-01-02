//! Timeline scans must not issue another read after cancellation or fetch
//! the same verified boundary twice within a single open.
use super::*;
use crate::services::archive::{HistoryArchiveTimeline, TimelinePredicate};
use crate::services::history::segments::SegmentTimelineBudget;

async fn closed_revision(ctx: &TestContext, bytes: usize) -> HistoryArchiveRow {
    ctx.storage
        .collection_store()
        .update_collection(
            ctx.fixture.collection.id(),
            StorageCollectionUpdate::new(None, Some("x".repeat(bytes))),
            &EventContext::system(),
        )
        .await
        .unwrap()
        .into_value();
    ctx.closed().await
}

#[rstest]
#[case::manifest(ReadGate::Manifest, 0)]
#[case::first_block(ReadGate::Block, 1)]
#[actix_web::test]
async fn cancelled_timeline_joins_the_issued_read_without_dispatching_another(
    #[case] gate: ReadGate,
    #[case] issued: usize,
) {
    with_overflow_backend(async |ctx| {
        // The header and footer occupy different blocks. In particular a
        // cancelled header read must not be followed by a footer read.
        let row = closed_revision(ctx, 128 * 1024).await;
        ctx.publish(ctx.descriptor(&row, false, vec![]).await).await;
        let (store, release) = GatedReadStore::new(ctx.storage.artifact_store(), gate);
        let storage = storage_handle(&ctx.context).with_artifact_test_store(store.clone());
        let context = AppContext::new(storage, allowed_policy(ctx));
        let window = HistoryArchiveCatalogWindow::new(
            ctx.resource,
            row.valid_from(),
            row.valid_to().unwrap(),
        )
        .unwrap();
        let query = HistoryArchiveTimeline::capture(
            &context,
            &ctx.subject,
            None,
            ctx.fixture.collection.id(),
            window,
            TimelinePredicate::All,
            Utc::now() + TimeDelta::hours(1),
        )
        .await
        .unwrap();
        let cancel = query.cancellation();
        let execute = query.execute(&context, &ctx.subject, None);
        tokio::pin!(execute);
        tokio::select! {
            started = timeout(Duration::from_secs(5), store.started.notified()) => {
                started.expect("the issued provider read must reach its gate");
            }
            _ = &mut execute => panic!("read finished before reaching the gate"),
        }
        cancel.cancel();
        release.send(()).unwrap();
        assert!(matches!(execute.await, Err(ApiError::Gone(_))));
        assert!(store.blocking_joined.load(Ordering::SeqCst));
        assert_eq!(store.issued_blocks.load(Ordering::SeqCst), issued);
    })
    .await;
}

#[rstest]
#[case::one_block(128)]
#[case::interior_blocks(80 * 1024)]
#[actix_web::test]
async fn catalog_scan_charges_each_physical_block_once_per_open(#[case] bytes: usize) {
    with_overflow_backend(async |ctx| {
        // With large frames the first ends in an interior block. Replacing
        // the current cache entry must preserve the already verified tail.
        let first = closed_revision(ctx, bytes).await;
        let next = closed_revision(ctx, bytes).await;
        let last = closed_revision(ctx, bytes).await;
        let window = HistoryArchiveCatalogWindow::new(
            ctx.resource,
            first.valid_from(),
            last.valid_to().unwrap(),
        )
        .unwrap();
        let versions = [first.identity(), next.identity(), last.identity()].map(|id| id.version());
        let (reference, _) = publish_shared_segment(ctx, &[last, first, next]).await;
        let store = ctx.storage.artifact_store();
        let reader = ctx
            .with_archive(ArtifactReader::open(store.as_ref(), &reference))
            .await
            .unwrap();
        let manifest = reader.manifest();
        let expected_bytes = manifest.encoded_len() + manifest.byte_size() as usize;
        let catalog = ctx
            .with_archive(
                ctx.storage
                    .history_archive_catalog(ctx.resource, &ctx.archive_permit),
            )
            .await
            .unwrap();
        let plan = window.plan(&catalog).unwrap();
        let mut budget = SegmentTimelineBudget::default();
        for attempt in 1..=2 {
            let verified = ctx
                .with_archive(ctx.context.history_archive_readers().read_catalog_window(
                    &plan,
                    &mut budget,
                    |_| Ok(true),
                ))
                .await
                .unwrap();
            assert!(
                verified
                    .rows()
                    .iter()
                    .map(|row| row.interval().version())
                    .eq(versions)
            );
            assert_eq!(budget.reads().used(), attempt * expected_bytes);
        }
    })
    .await;
}
