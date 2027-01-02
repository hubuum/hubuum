//! Mixed collection timelines on an isolated PostgreSQL database and filesystem.
use super::super::super::{
    allocation::DescriptionProfile,
    read_traffic::{WireTraffic, authorize_reader},
};
use super::*;
use crate::models::search::parse_query_parameter;
use crate::permissions::{AppContext, LocalPermissionBackend};
use crate::services::archive::{
    HistoryArchiveTimeline, PreparedTimeline, TimelineCursor, TimelinePredicate,
};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Instant;

const DESCRIPTION_BYTES: usize = 8 * 1024;

#[actix_web::test]
#[ignore = "Timeline service traffic diagnostic on isolated PostgreSQL and filesystem stores"]
async fn postgres_mixed_timeline_traffic() {
    // A single size per process allows an external monitor to attribute peak RSS.
    let sizes: &[usize] = match std::env::var("TIMELINE_TRAFFIC_ROWS").as_deref() {
        Ok("4") => &[4],
        Ok("32") => &[32],
        Err(std::env::VarError::NotPresent) => &[4, 32],
        _ => panic!("TIMELINE_TRAFFIC_ROWS must be 4 or 32"),
    };
    let (traffic, url, relay) = WireTraffic::start().await;
    for &size in sizes {
        with_isolated_archive_backend(StorageBackendKind::Postgres, url.as_str(), async |ctx| {
            authorize_reader(ctx).await;
            measure(ctx, size, &traffic).await;
        })
        .await;
    }
    relay.abort();
}

async fn closed_revisions(ctx: &TestContext, size: usize) -> Vec<HistoryArchiveRow> {
    let id = ctx.fixture.collection.id();
    for revision in 1..=size {
        let description =
            DescriptionProfile::LowCompression.description(1, revision, DESCRIPTION_BYTES);
        ctx.storage
            .collection_store()
            .update_collection(
                id,
                StorageCollectionUpdate::new(None, Some(description)),
                &EventContext::system(),
            )
            .await
            .unwrap()
            .into_value();
    }
    ctx.close().await;

    // Read the actual closed intervals and identities in one page, without
    // creating point captures or warming the archive reader during setup.
    let options =
        prepare_db_pagination::<CollectionHistory>(&parse_query_parameter("limit=100").unwrap())
            .unwrap();
    let (history, _) = ctx
        .storage
        .list_collection_history(StorageHistoryListQuery::new(
            id.into(),
            options,
            StorageHistoryCollectionScope::All,
        ))
        .await
        .unwrap()
        .into_parts();
    let mut rows = Vec::with_capacity(size);
    for entry in history {
        let (collection, metadata) = entry.into_parts();
        if collection.description().len() != DESCRIPTION_BYTES {
            continue;
        }
        let evidence = metadata.logical_identity().unwrap();
        let identity = evidence
            .subject()
            .and_then(StorageIdentitySubject::record_identity)
            .unwrap();
        assert_eq!(identity.resource(), ctx.resource);
        let payload = json!({
            "id": collection.id().id(), "name": collection.name(),
            "description": collection.description(),
            "created_at": collection.created_at(), "updated_at": collection.updated_at(),
            "parent_collection_id": collection.parent_collection_id().map(CollectionId::id),
            "revision": collection.revision().get(), "logical_identity": evidence,
        });
        rows.push(
            HistoryArchiveRow::new(
                identity,
                metadata.valid_from(),
                metadata.valid_to(),
                payload,
            )
            .unwrap(),
        );
    }
    rows.sort_by_key(HistoryArchiveRow::valid_from);
    assert_eq!(rows.len(), size);
    assert!(
        rows.windows(2)
            .all(|pair| pair[0].valid_to() == Some(pair[1].valid_from()))
    );
    rows
}

async fn catalog(ctx: &TestContext) -> HistoryArchiveCatalog {
    ctx.with_archive(
        ctx.storage
            .history_archive_catalog(ctx.resource, &ctx.archive_permit),
    )
    .await
    .unwrap()
}

async fn measure(ctx: &mut TestContext, size: usize, traffic: &WireTraffic) {
    let rows = closed_revisions(ctx, size).await;
    let empty = catalog(ctx).await;
    assert!(empty.versions().is_empty());
    let empty_bytes = history_archive_encoded_size(&empty, HISTORY_ARCHIVE_CATALOG_BYTES).unwrap();
    let root = ArchiveRoot::create();
    let destination =
        Destination::new(DestinationId::generate(), prefix("timeline-mixed")).unwrap();
    let store = configure(ctx, &root, &destination).await;
    // Archived versions keep their hot twins. The service must verify the
    // assigned segment and return each logical version exactly once.
    let archived: Vec<_> = rows.iter().step_by(2).cloned().collect();
    publish_shared_segment_to(ctx, &archived, &store, &destination).await;
    let before = catalog(ctx).await;
    assert_eq!(before.versions().len(), size / 2);
    let catalog_bytes =
        history_archive_encoded_size(&before, HISTORY_ARCHIVE_CATALOG_BYTES).unwrap();
    let logical_bytes: usize = rows
        .iter()
        .map(|row| history_archive_encoded_size(row.payload(), HISTORY_ARCHIVE_ROW_BYTES).unwrap())
        .sum();
    let window = HistoryArchiveCatalogWindow::new(
        ctx.resource,
        rows[0].valid_from(),
        rows.last().unwrap().valid_to().unwrap(),
    )
    .unwrap();
    let mut reads = Vec::new();
    let mut cases = [
        ("all", TimelinePredicate::All, rows.as_slice()),
        (
            "zero_match",
            TimelinePredicate::NameEquals("no-timeline-match".into()),
            &[],
        ),
    ];
    if std::env::var_os("TIMELINE_TRAFFIC_FILTER_FIRST").is_some() {
        cases.reverse();
    }
    for (position, (label, predicate, expected)) in cases.into_iter().enumerate() {
        let initial = traffic.observed();
        let start = Instant::now();
        let capture = HistoryArchiveTimeline::capture(
            &ctx.context,
            &ctx.subject,
            None,
            ctx.fixture.collection.id(),
            window,
            predicate,
            Utc::now() + TimeDelta::hours(1),
        )
        .await
        .unwrap();
        let captured = Instant::now();
        let after_capture = traffic.observed();
        let prepared = capture
            .execute(&ctx.context, &ctx.subject, None)
            .await
            .unwrap();
        let executed = Instant::now();
        let after_execution = traffic.observed();
        let page = prepared
            .page(
                &ctx.context,
                &ctx.subject,
                None,
                None,
                NonZeroUsize::new(size).unwrap(),
            )
            .await
            .unwrap();
        let finished = Instant::now();
        let end = traffic.observed();

        assert_eq!(page.coverage(), HistoryArchiveCoverageState::Complete);
        assert_eq!(page.examined(), size);
        assert_eq!(page.rows(), expected);
        assert_eq!(
            page.result_bytes(),
            serde_json::to_vec(expected).unwrap().len()
        );
        assert!(page.next_cursor().is_none());
        assert!(page.artifact_read_bytes() > 0);
        assert!(
            page.captured_input_bytes() + page.artifact_read_bytes()
                <= HISTORY_ARCHIVE_READ_BYTES as usize
        );
        assert!(page.retained_frame_bytes() <= HISTORY_ARCHIVE_BATCH_BYTES);
        assert!(page.result_bytes() <= HISTORY_ARCHIVE_BATCH_BYTES);
        reads.push(page.artifact_read_bytes());
        assert_eq!(catalog(ctx).await, before);
        println!(
            "TIMELINE_TRAFFIC {}",
            json!({
                "predicate": label, "position": position, "members": size, "archived_members": archived.len(),
                "examined": page.examined(), "returned": page.rows().len(),
                "description_bytes": size * DESCRIPTION_BYTES, "logical_payload_bytes": logical_bytes,
                "artifact_read_bytes": page.artifact_read_bytes(), "result_bytes": page.result_bytes(),
                "captured_input_bytes": page.captured_input_bytes(),
                "retained_frame_bytes": page.retained_frame_bytes(),
                "generation": before.generation(), "empty_catalog_bytes": empty_bytes,
                "canonical_catalog_bytes": catalog_bytes, "catalog_growth_bytes": catalog_bytes - empty_bytes,
                "postgres_request_bytes": end[0] - initial[0],
                "postgres_reply_bytes": end[1] - initial[1],
                "capture_request_bytes": after_capture[0] - initial[0],
                "execute_request_bytes": after_execution[0] - after_capture[0],
                "page_request_bytes": end[0] - after_execution[0],
                "capture_reply_bytes": after_capture[1] - initial[1],
                "execute_reply_bytes": after_execution[1] - after_capture[1],
                "page_reply_bytes": end[1] - after_execution[1],
                "capture_us": (captured - start).as_micros(), "execute_us": (executed - captured).as_micros(),
                "page_us": (finished - executed).as_micros(), "total_us": (finished - start).as_micros(),
            })
        );
        if std::env::var_os("TIMELINE_TRAFFIC_CHECKPOINT").is_some() {
            measure_checkpoint(ctx, traffic, prepared, expected, label, size).await;
        }
    }
    assert_eq!(reads[0], reads[1]);
}

// Keep this separate from the capture-to-first-page comparison. A new
// runtime knows only the request ID, serialized cursor and reader identity.
async fn measure_checkpoint(
    ctx: &TestContext,
    traffic: &WireTraffic,
    prepared: PreparedTimeline,
    expected: &[HistoryArchiveRow],
    label: &str,
    size: usize,
) {
    let limit = NonZeroUsize::new(size / 2).unwrap();
    let first = prepared
        .page(&ctx.context, &ctx.subject, None, None, limit)
        .await
        .unwrap();
    let offset = limit.get().min(expected.len());
    assert_eq!(first.rows(), &expected[..offset]);
    let id = first.request_id();
    let deadline = first.available_until();
    let cursor = serde_json::to_vec(&first.next_cursor()).unwrap();

    let initial = traffic.observed();
    let start = Instant::now();
    let receipt = prepared
        .checkpoint(&ctx.context, &ctx.subject, None)
        .await
        .unwrap();
    let save_us = start.elapsed().as_micros();
    let saved = traffic.observed();
    assert_eq!(receipt.request_id(), id);
    assert_eq!(receipt.available_until(), deadline);

    let runtime = ctx.storage.register_runtime().await.unwrap();
    let storage = ctx.storage.clone().with_runtime_owner(runtime.owner());
    let fresh = AppContext::new(
        storage.clone(),
        Arc::new(LocalPermissionBackend::new(storage, "admin".into())),
    );
    let subject = ctx
        .storage
        .get_authentication_identity(ctx.user.principal_id)
        .await
        .unwrap()
        .into_parts()
        .0;
    let cursor: Option<TimelineCursor> = serde_json::from_slice(&cursor).unwrap();
    assert_eq!(cursor.is_some(), offset < expected.len());

    let before = traffic.observed();
    let start = Instant::now();
    let restored = PreparedTimeline::reopen(&fresh, &subject, None, id)
        .await
        .unwrap();
    let loaded = Instant::now();
    let after_load = traffic.observed();
    let page = restored
        .page(&fresh, &subject, None, cursor.as_ref(), limit)
        .await
        .unwrap();
    let finished = Instant::now();
    let end = traffic.observed();
    assert_eq!(page.rows(), &expected[offset..]);
    assert_eq!(page.coverage(), HistoryArchiveCoverageState::Complete);
    assert_eq!(page.examined(), size);
    assert!(page.next_cursor().is_none());
    assert_eq!(page.available_until(), deadline);
    assert_eq!(page.request_id(), id);
    println!(
        "TIMELINE_CHECKPOINT {}",
        json!({
            "predicate": label, "members": size, "returned": page.rows().len(),
            "staged_bytes": receipt.staged_bytes(), "save_us": save_us,
            "save_request_bytes": saved[0] - initial[0], "save_reply_bytes": saved[1] - initial[1],
            "load_request_bytes": after_load[0] - before[0], "load_reply_bytes": after_load[1] - before[1],
            "page_request_bytes": end[0] - after_load[0], "page_reply_bytes": end[1] - after_load[1],
            "load_us": (loaded - start).as_micros(), "page_us": (finished - loaded).as_micros(),
            "resume_us": (finished - start).as_micros(),
        })
    );
    restored.finish_in_process().await.unwrap();
    ctx.storage.unregister_runtime(runtime).await.unwrap();
}
