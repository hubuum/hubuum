//! Local P2 diagnostic for the application service with a PostgreSQL artifact store.
#[cfg(unix)]
mod dependencies;
mod dependency_denial;
#[cfg(unix)]
mod hierarchy;
mod pages;
#[cfg(unix)]
mod retry;
#[cfg(unix)]
mod short_retry;

use self::pages::PageProbe;
use super::{TestContext, allocation::DescriptionProfile, with_isolated_archive_backend};
use crate::errors::ApiError;
use crate::events::EventContext;
use crate::permissions::{AppContext, LocalPermissionBackend};
use crate::services::history::segments::{
    SegmentRecord, SegmentScope, VersionInterval, fixture::ArchiveLayout,
};
use crate::storage::StorageBackendKind;
use crate::test_support::archive_test_runtime_database_url;
use chrono::Utc;
use hubuum_artifacts::{ArtifactIdentity, Destination, DestinationId};
use hubuum_domain::{CollectionId, VersionIdentity};
use hubuum_storage_core::{
    AuthorizationDataStorage, HistoryArchiveCatalogGeneration, HistoryArchiveCoverageState,
    HistoryArchiveDescriptor, HistoryArchivePoint, HistoryArchiveRetrievalSource,
    HistoryArchiveRow, HistoryArchiveStorage, StorageAuthorizationGrantKey,
    StorageAuthorizationGrantMutation, StorageAuthorizationPermission, StorageBackupHistorySection,
    StorageCollectionUpdate,
};
use reqwest::Url;
use rstest::rstest;
use serde_json::json;
use std::io;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;

async fn forward(
    mut from: impl AsyncRead + Unpin,
    mut to: impl AsyncWrite + Unpin,
    bytes: &AtomicU64,
) -> io::Result<()> {
    let mut buffer = [0; 16 * 1024];
    loop {
        let count = from.read(&mut buffer).await?;
        if count == 0 {
            return to.shutdown().await;
        }
        // Increment before forwarding so a completed query includes its final response.
        bytes.fetch_add(count as u64, Ordering::Relaxed);
        to.write_all(&buffer[..count]).await?;
    }
}

#[derive(Default)]
pub(super) struct WireTraffic {
    requests: AtomicU64,
    replies: AtomicU64,
}

impl WireTraffic {
    pub(super) async fn start() -> (Arc<Self>, Url, tokio::task::JoinHandle<()>) {
        let traffic = Arc::new(WireTraffic::default());
        let mut runtime_url = Url::parse(&archive_test_runtime_database_url()).unwrap();
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let local = listener.local_addr().unwrap();
        let relay = tokio::spawn(traffic.clone().relay(
            listener,
            runtime_url.host_str().unwrap().to_owned(),
            runtime_url.port().unwrap_or(5432),
        ));
        runtime_url.set_host(Some("127.0.0.1")).unwrap();
        runtime_url.set_port(Some(local.port())).unwrap();
        (traffic, runtime_url, relay)
    }

    pub(super) fn observed(&self) -> [u64; 2] {
        [
            self.requests.load(Ordering::Relaxed),
            self.replies.load(Ordering::Relaxed),
        ]
    }

    async fn relay(self: Arc<Self>, listener: TcpListener, host: String, port: u16) {
        let mut connections = JoinSet::new();
        loop {
            tokio::select! {
                accepted = listener.accept() => {
                    let (client, _) = accepted.unwrap();
                    let host = host.clone();
                    let traffic = self.clone();
                    connections.spawn(async move {
                        let server = TcpStream::connect((host.as_str(), port)).await?;
                        client.set_nodelay(true)?;
                        server.set_nodelay(true)?;
                        let (client_read, client_write) = client.into_split();
                        let (server_read, server_write) = server.into_split();
                        tokio::try_join!(
                            forward(client_read, server_write, &traffic.requests),
                            forward(server_read, client_write, &traffic.replies),
                        )
                    });
                }
                Some(completed) = connections.join_next(), if !connections.is_empty() => {
                    completed.unwrap().unwrap();
                }
            }
        }
    }
}

const REVISIONS: usize = 100;
// Last small revision before the large descriptions. Earlier small frames
// can share the header block under the default 64 KiB writer.
const INTERIOR: usize = 96;

pub(super) struct Publication {
    layout: ArchiveLayout,
    pub(super) source: HistoryArchiveRetrievalSource,
    pub(super) generation: HistoryArchiveCatalogGeneration,
    index_bytes: usize,
}

#[cfg(unix)]
pub(super) async fn publish_collection_segment(
    ctx: &TestContext,
    low_compression: Option<&str>,
) -> Vec<HistoryArchiveRow> {
    let rows = close_revisions(ctx, Revisions::Mixed(low_compression)).await;
    publish_layout(ctx, &rows, ArchiveLayout::Default).await;
    rows
}

pub(super) enum Revisions<'a> {
    Mixed(Option<&'a str>),
    Short,
}

impl Revisions<'_> {
    fn description(&self, revision: usize) -> String {
        match (self, revision) {
            // Mirror the low-compression catalog case. The final update only
            // closes revision 100, so its description is never archived.
            (Self::Short, _) => {
                let size = if revision == REVISIONS - 1 {
                    64 * 1024
                } else {
                    256
                };
                DescriptionProfile::LowCompression.description(1, revision + 1, size)
            }
            (Self::Mixed(Some(text)), 97) => (*text).to_owned(),
            (Self::Mixed(_), _) => {
                let size = match revision {
                    98 => 64 * 1024,
                    99 => 3 * 1024 * 1024,
                    _ => 256,
                };
                format!("{revision:04}{}", "x".repeat(size - 4))
            }
        }
    }
}

pub(super) async fn close_revisions(
    ctx: &TestContext,
    shape: Revisions<'_>,
) -> Vec<HistoryArchiveRow> {
    let mut rows = Vec::with_capacity(REVISIONS);
    for revision in 0..=REVISIONS {
        let current = ctx
            .capture(HistoryArchivePoint::AsOf { at: Utc::now() })
            .await;
        let version = current.hot().unwrap().identity().version();
        let description = shape.description(revision);
        ctx.storage
            .collection_store()
            .update_collection(
                ctx.fixture.collection.id(),
                StorageCollectionUpdate::new(None, Some(description)),
                &EventContext::system(),
            )
            .await
            .unwrap()
            .into_value();
        if revision > 0 {
            rows.push(
                ctx.capture(HistoryArchivePoint::Exact { version })
                    .await
                    .hot()
                    .unwrap()
                    .clone(),
            );
        }
    }
    rows
}

pub(super) async fn publish_layout(
    ctx: &TestContext,
    rows: &[HistoryArchiveRow],
    layout: ArchiveLayout,
) -> Publication {
    publish_with_dependencies(ctx, rows, layout, &[]).await
}

async fn publish_with_dependencies(
    ctx: &TestContext,
    rows: &[HistoryArchiveRow],
    layout: ArchiveLayout,
    dependencies: &[VersionIdentity],
) -> Publication {
    let resource = rows[0].identity().resource();
    assert!(rows.iter().all(|row| row.identity().resource() == resource));
    ctx.with_archive(async {
        let store = ctx.storage.artifact_store();
        let id = DestinationId::generate();
        let destination = Destination::new(id, format!("p2-{}", String::from(id))).unwrap();
        store.register_destination(&destination).await.unwrap();
        let scope = SegmentScope::new(StorageBackupHistorySection::CollectionHistory, resource);
        let records: Vec<_> = rows
            .iter()
            .map(|row| {
                SegmentRecord::new(
                    scope.clone(),
                    VersionInterval::new(
                        resource,
                        row.identity().version(),
                        row.valid_from(),
                        row.valid_to().unwrap(),
                    )
                    .unwrap(),
                    row.payload().clone(),
                )
                .with_dependencies(dependencies.to_vec())
                .unwrap()
            })
            .collect();
        let id = ArtifactIdentity::new(destination.id());
        let segment = layout.stage(store.as_ref(), id, scope, records).await;
        let location = store.publish(segment.proof()).await.unwrap();
        let descriptors = rows
            .iter()
            .map(|row| {
                HistoryArchiveDescriptor::new(
                    row,
                    dependencies.to_vec(),
                    segment.format_version(),
                    location.clone(),
                )
                .unwrap()
            })
            .collect();
        let catalog = ctx
            .storage
            .history_archive_catalog(resource, &ctx.archive_permit)
            .await
            .unwrap();
        let published = ctx
            .storage
            .publish_history_archive(catalog.generation(), descriptors, &ctx.archive_permit)
            .await
            .unwrap();
        assert_eq!(published.versions().len(), rows.len());
        assert!(
            published
                .versions()
                .iter()
                .all(|descriptor| descriptor.location() == &location)
        );
        Publication {
            layout,
            source: HistoryArchiveRetrievalSource::new(segment.proof().manifest().clone()),
            generation: published.generation(),
            index_bytes: segment.index_bytes(),
        }
    })
    .await
}

pub(super) fn local_grant(ctx: &TestContext) -> StorageAuthorizationGrantMutation {
    grant_on(ctx, ctx.fixture.collection.id())
}

fn grant_on(ctx: &TestContext, collection: CollectionId) -> StorageAuthorizationGrantMutation {
    StorageAuthorizationGrantMutation::new(
        StorageAuthorizationGrantKey::new(
            collection,
            ctx.fixture.owned_group.as_ref().unwrap().id(),
        ),
        [StorageAuthorizationPermission::ReadCollection],
        false,
        EventContext::system(),
    )
}

pub(super) async fn authorize_reader(ctx: &mut TestContext) {
    ctx.storage
        .apply_local_collection_grant(local_grant(ctx))
        .await
        .unwrap()
        .into_value();
    let bound = ctx.context.backend().clone();
    ctx.context = AppContext::new(
        bound.clone(),
        Arc::new(LocalPermissionBackend::new(bound, "admin".into())),
    );
}

#[rstest]
#[case::batch_exact(ArchiveLayout::DependencyBatch, false)]
#[case::batch_as_of(ArchiveLayout::DependencyBatch, true)]
#[case::single_exact(ArchiveLayout::SingleBlock, false)]
#[case::single_as_of(ArchiveLayout::SingleBlock, true)]
#[actix_web::test]
async fn archive_layout_rechecks_the_local_grant_at_access(
    #[case] layout: ArchiveLayout,
    #[case] as_of: bool,
) {
    super::with_overflow_backend(async |ctx| {
        authorize_reader(ctx).await;
        let row = ctx.closed().await;
        let publication = publish_layout(ctx, std::slice::from_ref(&row), layout).await;
        let point = if as_of {
            HistoryArchivePoint::AsOf {
                at: row.valid_from(),
            }
        } else {
            HistoryArchivePoint::Exact {
                version: row.identity().version(),
            }
        };
        let view = ctx
            .query(point.clone())
            .await
            .execute(&ctx.context, &ctx.subject, None)
            .await
            .unwrap()
            .access(&ctx.context, &ctx.subject, None)
            .await
            .unwrap();
        assert_eq!(view.generation(), publication.generation);
        assert_eq!(view.row(), Some(&row));
        assert!(view.charged_read_bytes() > 0);
        #[cfg(unix)]
        view.finish_in_process(&ctx.storage).await.unwrap();
        let result = ctx
            .query(point)
            .await
            .execute(&ctx.context, &ctx.subject, None)
            .await
            .unwrap();
        ctx.storage
            .revoke_local_collection_grant(local_grant(ctx))
            .await
            .unwrap()
            .into_value();
        assert!(matches!(
            result.access(&ctx.context, &ctx.subject, None).await,
            Err(ApiError::Forbidden(_))
        ));
    })
    .await;
}

#[actix_web::test]
#[ignore = "P2 PostgreSQL archive service wire-traffic diagnostic"]
async fn postgres_archive_service_wire_traffic() {
    measure_service_traffic(None, &[ArchiveLayout::Default]).await;
}

#[actix_web::test]
#[ignore = "P2 cold-buffer service diagnostic on an isolated PostgreSQL 18 database"]
async fn postgres_archive_service_cold_page_traffic() {
    measure_service_traffic(Some(PageProbe::new().await), &[ArchiveLayout::Default]).await;
}

// Replace the same catalog locations in both orders. The second pass must
// observe the new generation while the immutable record contents stay fixed.
#[rstest]
#[case::default_first([ArchiveLayout::Default, ArchiveLayout::DependencyBatch])]
#[case::batch_first([ArchiveLayout::DependencyBatch, ArchiveLayout::Default])]
#[actix_web::test]
#[ignore = "paired authorized P2 service traffic on isolated PostgreSQL 18"]
async fn postgres_archive_service_layout_traffic(#[case] layouts: [ArchiveLayout; 2]) {
    measure_service_traffic(Some(PageProbe::new().await), &layouts).await;
}

// Use the same 100 closed versions in both publication positions. The
// bounded writer deliberately rejects the multi-MiB rows in the mixed case.
#[rstest]
#[case::default_first([ArchiveLayout::Default, ArchiveLayout::SingleBlock])]
#[case::single_first([ArchiveLayout::SingleBlock, ArchiveLayout::Default])]
#[actix_web::test]
#[ignore = "paired short history traffic on isolated PostgreSQL 18"]
async fn postgres_archive_short_history_traffic(#[case] layouts: [ArchiveLayout; 2]) {
    measure_service_traffic(Some(PageProbe::new().await), &layouts).await;
}

async fn measure_service_traffic(pages: Option<PageProbe>, layouts: &[ArchiveLayout]) {
    let (traffic, runtime_url, relay) = WireTraffic::start().await;
    with_isolated_archive_backend(
        StorageBackendKind::Postgres,
        runtime_url.as_str(),
        async |ctx| {
            authorize_reader(ctx).await;
            let short = layouts.iter().any(|layout| matches!(layout, ArchiveLayout::SingleBlock));
            let low_compression = match &pages {
                Some(probe) if !short => Some(probe.low_compression_description().await),
                _ => None,
            };
            let recipe = if short { Revisions::Short } else { Revisions::Mixed(low_compression.as_deref()) };
            let rows = close_revisions(ctx, recipe).await;
            let mut shapes = vec![("256B", &rows[0])];
            if short {
                shapes.push(("64KiB", &rows[REVISIONS - 1]));
            } else {
                shapes.extend([("64KiB", &rows[98]), ("3MiB", &rows[99])]);
                if low_compression.is_some() {
                    shapes.push(("3MiB_low_compression", &rows[97]));
                }
            }
            if layouts.len() > 1 {
                shapes.push(("256B_interior", &rows[INTERIOR]));
            }
            let mut original = None;
            for (position, &layout) in layouts.iter().enumerate() {
                let start = traffic.observed();
                let publication = publish_layout(ctx, &rows, layout).await;
                let end = traffic.observed();
                let manifest = publication.source.manifest();
                if let Some((generation, digest)) = original {
                    assert_ne!(publication.generation, generation);
                    if short {
                        // Only the block boundaries and manifest may change.
                        assert_eq!(*manifest.stream_digest(), digest);
                    }
                } else {
                    original = Some((publication.generation, *manifest.stream_digest()));
                }
                println!("ARCHIVE_SERVICE_PUBLICATION {}", json!({
                    "layout": layout.label(), "position": position, "revisions": rows.len(),
                    "block_bytes": manifest.block_bytes(), "block_count": manifest.block_count(),
                    "index_bytes": publication.index_bytes, "manifest_bytes": manifest.encoded_len(),
                    "stored_bytes": manifest.stored_bytes(),
                    "request_bytes": end[0] - start[0], "reply_bytes": end[1] - start[1],
                }));
                measure_lookups(ctx, &traffic, pages.as_ref(), &publication, position, &shapes).await;
                #[cfg(unix)]
                if layouts.len() > 1 {
                    retry::measure(ctx, &rows[INTERIOR], &publication.source, &traffic, layout.label()).await;
                }
            }
        },
    )
    .await;
    relay.abort();
    assert!(relay.await.unwrap_err().is_cancelled());
}

async fn measure_lookups(
    ctx: &TestContext,
    traffic: &WireTraffic,
    pages: Option<&PageProbe>,
    publication: &Publication,
    position: usize,
    shapes: &[(&str, &HistoryArchiveRow)],
) {
    let layout = publication.layout;
    for &(shape, expected) in shapes {
        for (kind, point, factor, slack) in [
            (
                "exact",
                HistoryArchivePoint::Exact {
                    version: expected.identity().version(),
                },
                8,
                1024 * 1024,
            ),
            (
                "as_of",
                HistoryArchivePoint::AsOf {
                    at: expected.valid_from(),
                },
                16,
                2 * 1024 * 1024,
            ),
        ] {
            let pages_before = match pages {
                Some(probe) => Some(probe.start_cold().await),
                None => None,
            };
            let start = traffic.observed();
            let query = ctx.query(point).await;
            let captured = traffic.observed();
            let prepared = query
                .execute(&ctx.context, &ctx.subject, None)
                .await
                .unwrap();
            let executed = traffic.observed();
            let view = prepared
                .access(&ctx.context, &ctx.subject, None)
                .await
                .unwrap();
            let accessed = traffic.observed();
            assert_eq!(view.coverage(), HistoryArchiveCoverageState::Complete);
            assert_eq!(view.generation(), publication.generation);
            assert_eq!(view.row(), Some(expected));
            assert!(view.charged_read_bytes() > 0);
            if matches!(layout, ArchiveLayout::SingleBlock) {
                // The marker, index and requested row must share one verified fetch.
                assert_eq!(
                    view.charged_read_bytes() as u64,
                    publication.source.manifest().stored_bytes()
                );
            }
            let result_bytes = serde_json::to_vec(expected.payload()).unwrap().len() as u64;
            let allowance = (result_bytes * factor + slack).min(result_bytes + 2 * slack);
            if let (Some(probe), Some(before)) = (pages, pages_before) {
                let delta = probe.finish(before).await;
                println!(
                    "ARCHIVE_SERVICE_PAGES {}",
                    json!({"layout":layout.label(), "position":position, "shape":shape, "lookup":kind, "payload_bytes":result_bytes,
                                "p2_allowance_bytes":allowance, "postgres":delta})
                );
            }
            println!(
                "ARCHIVE_SERVICE_WIRE {}",
                json!({
                    "layout": layout.label(), "position": position,
                    "revisions": REVISIONS, "shape": shape, "lookup": kind,
                    "payload_bytes": result_bytes, "p2_allowance_bytes": allowance,
                    "provider_read_bytes": view.charged_read_bytes(),
                    "capture_reply_bytes": captured[1] - start[1],
                    "execute_reply_bytes": executed[1] - captured[1],
                    "access_reply_bytes": accessed[1] - executed[1],
                    "all_reply_bytes": accessed[1] - start[1],
                    "all_request_bytes": accessed[0] - start[0],
                })
            );
            #[cfg(unix)]
            view.finish_in_process(&ctx.storage).await.unwrap();
        }
    }
}
