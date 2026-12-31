//! Charge capture through settlement, then resume the original pin after
//! the same stream moves to a different block layout. Publication, relocation
//! and the final durable reservation audit stay outside the samples.
use super::super::with_overflow_backend;
use super::{
    ArchiveLayout, HistoryArchiveCoverageState, HistoryArchivePoint, HistoryArchiveRow,
    HistoryArchiveStorage, PageProbe, Publication, REVISIONS, Revisions, StorageBackendKind,
    TestContext, WireTraffic, authorize_reader, close_revisions, publish_layout, retry,
    with_isolated_archive_backend,
};
use hubuum_storage_core::{HISTORY_ARCHIVE_READ_ATTEMPT_BYTES, HistoryArchiveRetrievalAccess};
use rstest::rstest;
use serde_json::{Value, json};
use uuid::Uuid;

const DEFAULT_FIRST: [ArchiveLayout; 2] = [ArchiveLayout::Default, ArchiveLayout::SingleBlock];
const SINGLE_FIRST: [ArchiveLayout; 2] = [ArchiveLayout::SingleBlock, ArchiveLayout::Default];

struct Probe<'a> {
    pages: &'a PageProbe,
    traffic: &'a WireTraffic,
    warm_retry: bool,
}

struct Selection<'a> {
    original: &'a Publication,
    row: &'a HistoryArchiveRow,
    point: HistoryArchivePoint,
}

struct Sample {
    id: Uuid,
    read_bytes: usize,
    traffic: Value,
}

impl Selection<'_> {
    async fn read(
        &self,
        ctx: &TestContext,
        resume: Option<Uuid>,
        probe: Option<&Probe<'_>>,
    ) -> Sample {
        let before = match probe {
            Some(p) if resume.is_some() && p.warm_retry => Some(p.pages.start_warm().await),
            Some(p) => Some(p.pages.start_cold().await),
            None => None,
        };
        let start = probe.map(|p| p.traffic.observed());
        let (id, discovery, view) = if let Some(id) = resume {
            (id, 0, retry::resume(ctx, id).await.unwrap())
        } else {
            let query = ctx.query(self.point.clone()).await;
            let id = query.id();
            let source = query
                .retrieval_source_for_test(&ctx.context, &ctx.subject)
                .await
                .unwrap();
            assert_eq!(source.reference(), self.original.source.reference());
            retry::enroll(ctx, &query, &source).await;
            let view = query
                .execute(&ctx.context, &ctx.subject, None)
                .await
                .unwrap()
                .access(&ctx.context, &ctx.subject, None)
                .await
                .unwrap();
            (id, source.manifest().encoded_len(), view)
        };
        assert_eq!(view.capture_id(), id);
        assert_eq!(view.scope().point(), &self.point);
        assert_eq!(view.generation(), self.original.generation);
        assert_eq!(view.coverage(), HistoryArchiveCoverageState::Complete);
        assert_eq!(view.row(), Some(self.row));
        let read_bytes = view.charged_read_bytes();
        assert!(read_bytes > 0);
        if matches!(self.original.layout, ArchiveLayout::SingleBlock) {
            assert_eq!(
                read_bytes as u64,
                self.original.source.manifest().stored_bytes()
            );
        }
        view.finish_in_process(&ctx.storage).await.unwrap();
        let traffic = if let (Some(p), Some(start), Some(before)) = (probe, start, before) {
            let end = p.traffic.observed();
            let pages = p.pages.finish(before).await;
            assert_eq!(pages["block_bytes"], 8192);
            json!({
                "provider_bytes": discovery + read_bytes, "discovery_bytes": discovery,
                "request_bytes": end[0] - start[0], "reply_bytes": end[1] - start[1],
                "pages": pages,
            })
        } else {
            Value::Null
        };
        Sample {
            id,
            read_bytes,
            traffic,
        }
    }
}

async fn compare(
    ctx: &TestContext,
    rows: &[HistoryArchiveRow],
    index: usize,
    as_of: bool,
    [layout, replacement]: [ArchiveLayout; 2],
    probe: Option<&Probe<'_>>,
) -> Value {
    let original = publish_layout(ctx, rows, layout).await;
    let row = &rows[index];
    let point = if as_of {
        HistoryArchivePoint::AsOf {
            at: row.valid_from(),
        }
    } else {
        HistoryArchivePoint::Exact {
            version: row.identity().version(),
        }
    };
    let selection = Selection {
        original: &original,
        row,
        point,
    };
    let first = selection.read(ctx, None, probe).await;
    let moved = publish_layout(ctx, rows, replacement).await;
    assert_ne!(original.generation, moved.generation);
    let old = original.source.manifest();
    let new = moved.source.manifest();
    assert_ne!(old.block_count(), new.block_count());
    assert_eq!(old.stream_digest(), new.stream_digest());
    let retry = selection.read(ctx, Some(first.id), probe).await;
    assert_eq!(first.read_bytes, retry.read_bytes);

    let snapshot = ctx
        .with_archive(ctx.storage.resume_history_archive_retrieval(
            first.id,
            ctx.principal,
            HistoryArchiveRetrievalAccess::Inspect,
            &ctx.archive_permit,
        ))
        .await
        .unwrap()
        .unwrap();
    let capture = snapshot.capture();
    assert_eq!(
        capture.archive().unwrap().location(),
        original.source.reference()
    );
    let reserved = capture.reserved_read_bytes();
    assert_eq!(reserved, 2 * HISTORY_ARCHIVE_READ_ATTEMPT_BYTES as u64);

    let payload = serde_json::to_vec(row.payload()).unwrap().len();
    const MIB: usize = 1024 * 1024;
    let allowance = if as_of {
        (payload + 4 * MIB).min(16 * payload + 2 * MIB)
    } else {
        (payload + 2 * MIB).min(8 * payload + MIB)
    };
    let shared = if as_of {
        allowance
    } else {
        (payload + 2 * MIB).min(8 * payload + MIB + MIB / 2)
    };
    json!({
        "layout": layout.label(), "lookup": if as_of { "as_of" } else { "exact" },
        "shape": if index == 0 { "256B" } else { "64KiB" },
        "payload_bytes": payload, "p2_allowance_bytes": allowance,
        "pg_shared_p2_bytes": shared, "reserved_read_bytes": reserved,
        "first": first.traffic, "retry_after_relocation": retry.traffic,
    })
}

#[actix_web::test]
async fn single_block_retry_preserves_original_capture() {
    with_overflow_backend(async |ctx| {
        authorize_reader(ctx).await;
        let rows = close_revisions(ctx, Revisions::Short).await;
        compare(ctx, &rows, 0, true, SINGLE_FIRST, None).await;
    })
    .await;
}

#[rstest]
#[case::default_cold(DEFAULT_FIRST, false)]
#[case::single_cold(SINGLE_FIRST, false)]
#[case::default_warm(DEFAULT_FIRST, true)]
#[case::single_warm(SINGLE_FIRST, true)]
#[actix_web::test]
#[ignore = "P2 short history retries after relocation on isolated PostgreSQL 18"]
async fn postgres_archive_short_retry_traffic(
    #[case] order: [ArchiveLayout; 2],
    #[case] warm_retry: bool,
) {
    let pages = PageProbe::new().await;
    let (traffic, url, relay) = WireTraffic::start().await;
    let probe = Probe {
        pages: &pages,
        traffic: &traffic,
        warm_retry,
    };
    with_isolated_archive_backend(StorageBackendKind::Postgres, url.as_str(), async |ctx| {
        authorize_reader(ctx).await;
        let rows = close_revisions(ctx, Revisions::Short).await;
        // Each enrollment gets a fresh destination and a new retrieval intent.
        for index in [0, REVISIONS - 1] {
            for as_of in [false, true] {
                for (position, pair) in [order, [order[1], order[0]]].into_iter().enumerate() {
                    let mut sample = compare(ctx, &rows, index, as_of, pair, Some(&probe)).await;
                    sample["position"] = json!(position);
                    sample["retry_cache"] = json!(if warm_retry { "warm" } else { "cold" });
                    println!("ARCHIVE_SHORT_RETRY {sample}");
                }
            }
        }
    })
    .await;
    relay.abort();
    assert!(relay.await.unwrap_err().is_cancelled());
}
