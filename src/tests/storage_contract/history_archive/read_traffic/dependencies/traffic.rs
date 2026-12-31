//! Each sample covers admission through settlement. Exclude publication,
//! relocation, cache preparation and the final reservation audit.
use super::super::{
    PageProbe, StorageBackendKind, WireTraffic, archive_test_runtime_database_url,
    with_isolated_archive_backend,
};
use super::{ArchiveLayout, CHAIN, Hierarchy, HistoryArchiveCoverageState, Prepared, TestContext};
use hubuum_storage_core::{
    HistoryArchiveRetrievalAccess, HistoryArchiveStorage, history_archive_encoded_size,
};
use rstest::rstest;
use serde_json::{Value, json};
use uuid::Uuid;

struct Postgres<'a> {
    pages: &'a PageProbe,
    traffic: &'a WireTraffic,
    warm_retry: bool,
}

enum Pass<'a> {
    First { as_of: bool },
    Retry(&'a [Uuid]),
}

async fn measure(
    ctx: &TestContext,
    hierarchy: &Hierarchy,
    pass: Pass<'_>,
    pg: Option<&Postgres<'_>>,
) -> (Vec<Uuid>, Value) {
    let before = match pg {
        Some(probe) if probe.warm_retry && matches!(pass, Pass::Retry(_)) => {
            Some(probe.pages.start_warm().await)
        }
        Some(probe) => Some(probe.pages.start_cold().await),
        None => None,
    };
    let start = pg.map(|probe| probe.traffic.observed());
    let prepared = match pass {
        Pass::First { as_of } => Prepared::read(ctx, hierarchy, as_of).await,
        Pass::Retry(ids) => Prepared::retry(ctx, ids).await,
    };
    let ids = prepared.ids.clone();
    let discovery = prepared.discovery_bytes;
    let result = prepared.access(ctx).await.unwrap();
    assert_eq!(result.coverage(), HistoryArchiveCoverageState::Complete);
    assert_eq!(result.pins().len(), hierarchy.members.len());
    assert_eq!(ids.len(), hierarchy.members.len());
    let mut provider = Vec::new();
    for ((member, &id), pin) in hierarchy.members.iter().zip(&ids).zip(result.pins()) {
        member.verify(id, pin);
        provider.push(pin.charged_read_bytes());
    }
    let rows = result.rows().collect::<Vec<_>>();
    assert_eq!(rows.len(), hierarchy.members.len());
    let encoded = history_archive_encoded_size(&rows, 16 * 1024 * 1024).unwrap();
    result.finish_in_process(&ctx.storage).await.unwrap();
    let postgres = if let (Some(probe), Some(before), Some(start)) = (pg, before, start) {
        let end = probe.traffic.observed();
        let pages = probe.pages.finish(before).await;
        assert_eq!(pages["block_bytes"], 8192);
        Some(json!({
            "request_bytes": end[0] - start[0], "reply_bytes": end[1] - start[1],
            "pages": pages,
        }))
    } else {
        None
    };
    (
        ids,
        json!({
            "row_count": provider.len(), "encoded_rows_bytes": encoded,
            "discovery_bytes": discovery, "pin_read_bytes": provider,
            "provider_bytes": discovery + provider.iter().sum::<usize>(), "postgres": postgres,
        }),
    )
}

async fn run(ctx: &mut TestContext, as_of: bool, pg: Option<Postgres<'_>>) {
    let hierarchy = Hierarchy::linked(ctx, CHAIN).await;
    let (ids, first) = measure(ctx, &hierarchy, Pass::First { as_of }, pg.as_ref()).await;
    hierarchy
        .relocate(ctx, ArchiveLayout::DependencyBatch)
        .await;
    let (reopened, retry) = measure(ctx, &hierarchy, Pass::Retry(&ids), pg.as_ref()).await;
    assert_eq!(ids, reopened);
    assert_eq!(first["pin_read_bytes"], retry["pin_read_bytes"]);
    let mut reserved = Vec::new();
    for &id in &ids {
        let snapshot = ctx
            .with_archive(ctx.storage.resume_history_archive_retrieval(
                id,
                ctx.principal,
                HistoryArchiveRetrievalAccess::Inspect,
                &ctx.archive_permit,
            ))
            .await
            .unwrap()
            .unwrap();
        let pin = snapshot.capture();
        assert_eq!(pin.read_budget_root(), Some(ids[0]));
        reserved.push(pin.reserved_read_bytes());
    }
    const MIB: u64 = 1024 * 1024;
    assert_eq!(reserved, [60 * MIB, 20 * MIB, 20 * MIB]);
    // Compare both passes together to one root payload. The root's durable
    // charge already includes the two members. Replies include provider data.
    let payload = serde_json::to_vec(hierarchy.members[0].row.payload())
        .unwrap()
        .len() as u64;
    let original = if as_of {
        (payload + 4 * MIB).min(16 * payload + 2 * MIB)
    } else {
        (payload + 2 * MIB).min(8 * payload + MIB)
    };
    let shared = pg.as_ref().map(|_| {
        if as_of {
            original
        } else {
            (payload + 2 * MIB).min(8 * payload + MIB + MIB / 2)
        }
    });
    println!(
        "ARCHIVE_DEPENDENCIES {}",
        json!({
            "backend": if pg.is_some() { "postgres" } else { "memory" },
            "lookup": if as_of { "as_of" } else { "exact" },
            "retry_cache": pg.map(|p| if p.warm_retry { "warm" } else { "cold" }),
            "payload_bytes": payload, "p2_allowance_bytes": original, "pg_shared_p2_bytes": shared,
            "reserved_bytes": reserved, "first": first, "retry_after_relocation": retry,
        })
    );
}

#[rstest]
#[case::exact(false)]
#[case::as_of(true)]
#[actix_web::test]
#[ignore = "P2 grouped dependency reads on the memory adapter"]
async fn archive_dependency_traffic_memory(#[case] as_of: bool) {
    let url = archive_test_runtime_database_url();
    with_isolated_archive_backend(StorageBackendKind::Memory, &url, async |ctx| {
        run(ctx, as_of, None).await;
    })
    .await;
}

#[rstest]
#[case::exact_cold(false, false)]
#[case::as_of_cold(true, false)]
#[case::exact_warm(false, true)]
#[case::as_of_warm(true, true)]
#[actix_web::test]
#[ignore = "P2 grouped dependency reads on isolated PostgreSQL 18"]
async fn archive_dependency_traffic_postgres(#[case] as_of: bool, #[case] warm_retry: bool) {
    let pages = PageProbe::new().await;
    let (traffic, url, relay) = WireTraffic::start().await;
    with_isolated_archive_backend(StorageBackendKind::Postgres, url.as_str(), async |ctx| {
        run(
            ctx,
            as_of,
            Some(Postgres {
                pages: &pages,
                traffic: &traffic,
                warm_retry,
            }),
        )
        .await;
    })
    .await;
    relay.abort();
    assert!(relay.await.unwrap_err().is_cancelled());
}
