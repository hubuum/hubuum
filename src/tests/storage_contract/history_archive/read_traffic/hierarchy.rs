//! Compare independent collection reads with grouped path access. Each
//! historical edge must come from the previous verified row.
mod budget;
mod durable;
mod path;

use self::budget::{BudgetLimited, ReadBudget};
use super::super::{prefix, with_overflow_backend};
use super::{
    ApiError, ArchiveLayout, HistoryArchivePoint, HistoryArchiveRow, HistoryArchiveStorage,
    PageProbe, Publication, TestContext, WireTraffic, authorize_reader, local_grant,
    publish_with_dependencies, retry, with_isolated_archive_backend,
};
use crate::events::EventContext;
use crate::services::archive::HistoryArchiveQuery;
use crate::services::archive::HistoryArchiveView;
use crate::storage::StorageBackendKind;
use chrono::Duration;
use hubuum_budget::ByteLimit;
use hubuum_domain::{CollectionId, ResourceIdentity, VersionIdentity};
use hubuum_storage_core::StorageRecordIdentity;
use hubuum_storage_core::{
    AuthorizationDataStorage, HISTORY_ARCHIVE_READ_ATTEMPT_BYTES, HistoryArchiveCoverageState,
    HistoryArchiveRetrievalAccess, LogicalIdentityStorage, StorageCollectionCreate,
    StorageCollectionUpdate, StorageIdentityEvidence, StorageIdentityResourceKind,
    StorageIdentityTarget,
};
use rstest::rstest;
use serde_json::json;
use uuid::Uuid;

async fn record_identity(ctx: &TestContext, id: CollectionId) -> StorageRecordIdentity {
    ctx.storage
        .resolve_logical_identity(StorageIdentityTarget::Resource {
            kind: StorageIdentityResourceKind::Collection,
            id: id.into(),
        })
        .await
        .unwrap()
        .subject()
        .unwrap()
        .record_identity()
        .unwrap()
}

pub(super) struct Member {
    pub(super) row: HistoryArchiveRow,
    dependencies: Vec<VersionIdentity>,
    publication: Publication,
}

impl Member {
    async fn close(ctx: &mut TestContext, id: CollectionId) -> HistoryArchiveRow {
        let identity = record_identity(ctx, id).await;
        if identity.resource() != ctx.resource {
            ctx.related_resources.push(identity.resource());
        }
        ctx.storage
            .collection_store()
            .update_collection(
                id,
                StorageCollectionUpdate::new(None, Some(prefix("successor"))),
                &EventContext::system(),
            )
            .await
            .unwrap()
            .into_value();
        ctx.capture_resource(
            identity.resource(),
            HistoryArchivePoint::Exact {
                version: identity.version(),
            },
            Duration::hours(1),
        )
        .await
        .hot()
        .unwrap()
        .clone()
    }

    // Resolve the manifest from the admitted pin. A fixture's precomputed
    // reference must never substitute for a missing or mismatched capture.
    pub(super) async fn enroll(&self, ctx: &TestContext, query: &HistoryArchiveQuery) -> usize {
        let source = query
            .retrieval_source_for_test(&ctx.context, &ctx.subject)
            .await
            .unwrap();
        assert_eq!(source.reference(), self.publication.source.reference());
        retry::enroll(ctx, query, &source).await;
        source.manifest().encoded_len()
    }

    pub(super) fn verify(&self, id: Uuid, view: &HistoryArchiveView) {
        assert_eq!(view.capture_id(), id);
        assert_eq!(view.generation(), self.publication.generation);
        assert_eq!(view.coverage(), HistoryArchiveCoverageState::Complete);
        assert_eq!(view.row(), Some(&self.row));
        assert!(view.charged_read_bytes() > 0);
    }
}

#[derive(Debug, PartialEq)]
struct ParentLink {
    collection: CollectionId,
    resource: ResourceIdentity,
}

impl ParentLink {
    fn from_row(row: &HistoryArchiveRow) -> Option<Self> {
        let collection = row.collection().parent_collection_id()?;
        let evidence: StorageIdentityEvidence =
            serde_json::from_value(row.payload()["logical_identity"].clone()).unwrap();
        let resource = evidence
            .resource_reference(
                "/parent_collection_id",
                StorageIdentityResourceKind::Collection,
            )
            .expect("the numeric parent must have a captured logical identity");
        Some(Self {
            collection,
            resource,
        })
    }
}

pub(super) struct Hierarchy {
    // Leaf first. The fixture is an oracle. Discovery follows the authorized
    // parent ID and the immutable correspondence, never a current parent row.
    pub(super) members: [Member; 3],
    boundary: ParentLink,
}

impl Hierarchy {
    async fn create(ctx: &mut TestContext, layout: ArchiveLayout) -> Self {
        Self::with_edges(ctx, layout, [&[]; 3]).await
    }

    pub(super) async fn linked(ctx: &mut TestContext, edges: [&[usize]; 3]) -> Self {
        Self::with_edges(ctx, ArchiveLayout::Default, edges).await
    }

    async fn with_edges(
        ctx: &mut TestContext,
        layout: ArchiveLayout,
        edges: [&[usize]; 3],
    ) -> Self {
        authorize_reader(ctx).await;
        let ancestor = ctx.fixture.collection.id();
        let boundary = ctx.fixture.collection.parent_collection_id().unwrap();
        let boundary = ParentLink {
            collection: boundary,
            resource: record_identity(ctx, boundary).await.resource(),
        };
        let mut child = async |parent, size| {
            let id = ctx
                .storage
                .collection_store()
                .create_collection(
                    StorageCollectionCreate::new(
                        prefix("linked"),
                        "x".repeat(size),
                        ctx.fixture.owned_group.as_ref().unwrap().id(),
                        Some(parent),
                    ),
                    &EventContext::system(),
                )
                .await
                .unwrap()
                .into_value()
                .id();
            ctx.related_collections.push(id);
            id
        };
        let parent = child(ancestor, 64 * 1024).await;
        let leaf = child(parent, 256).await;
        // Close all three versions before writing the first frame. This also
        // allows tests to name an as-yet unpublished or cyclic dependency.
        let rows = [
            Member::close(ctx, leaf).await,
            Member::close(ctx, parent).await,
            Member::close(ctx, ancestor).await,
        ];
        let versions = rows.each_ref().map(|row| row.identity().version());
        let publish = async |row: HistoryArchiveRow, targets: &[usize]| {
            let dependencies: Vec<_> = targets.iter().map(|&i| versions[i]).collect();
            let publication =
                publish_with_dependencies(ctx, std::slice::from_ref(&row), layout, &dependencies)
                    .await;
            Member {
                row,
                dependencies,
                publication,
            }
        };
        let [leaf, parent, ancestor] = rows;
        Self {
            boundary,
            members: [
                publish(leaf, edges[0]).await,
                publish(parent, edges[1]).await,
                publish(ancestor, edges[2]).await,
            ],
        }
    }

    async fn read(
        &self,
        ctx: &TestContext,
        root: HistoryArchivePoint,
        budget: &mut ReadBudget,
    ) -> Result<PathRead, BudgetLimited> {
        let leaf = &self.members[0].row;
        let mut instant = match root {
            HistoryArchivePoint::AsOf { at } => Some(at),
            HistoryArchivePoint::Exact { .. } => None,
        };
        let mut point = root;
        let mut link = Some(ParentLink {
            collection: leaf.collection().id(),
            resource: leaf.identity().resource(),
        });
        let mut result = PathRead::default();
        for expected in &self.members {
            let parent = link.take().expect("missing parent link");
            let discovery = budget.manifest()?;
            let query = ctx.collection_query(parent.collection, point).await;
            let id = query.id();
            let bytes = expected.enroll(ctx, &query).await;
            discovery.settle(bytes)?;
            result.discovery_bytes += bytes;
            let attempt = budget.attempt()?;
            let view = query
                .execute(&ctx.context, &ctx.subject, None)
                .await
                .unwrap()
                .access(&ctx.context, &ctx.subject, None)
                .await
                .unwrap();
            expected.verify(id, &view);
            let row = view.row().unwrap();
            assert_eq!(parent.resource, row.identity().resource());
            assert_eq!(parent.collection, row.collection().id());
            // Keep the leaf instant through both as-of hops.
            point = HistoryArchivePoint::AsOf {
                at: *instant.get_or_insert_with(|| row.valid_from()),
            };
            link = ParentLink::from_row(row);
            attempt.settle(result.consume(ctx, view).await)?;
        }
        assert_eq!(
            link.as_ref(),
            Some(&self.boundary),
            "stop at the built-in root"
        );
        Ok(result)
    }

    async fn resume(
        &self,
        ctx: &TestContext,
        first: &PathRead,
        budget: &mut ReadBudget,
    ) -> Result<PathRead, BudgetLimited> {
        let mut result = PathRead::default();
        assert_eq!(first.ids.len(), self.members.len());
        for (member, &id) in self.members.iter().zip(&first.ids) {
            let attempt = budget.attempt()?;
            let view = retry::resume(ctx, id).await.unwrap();
            member.verify(id, &view);
            attempt.settle(result.consume(ctx, view).await)?;
        }
        assert_eq!(first.ids, result.ids);
        assert_eq!(first.provider_bytes, result.provider_bytes);
        Ok(result)
    }

    pub(super) async fn relocate(&self, ctx: &TestContext, layout: ArchiveLayout) {
        for member in &self.members {
            let moved = publish_with_dependencies(
                ctx,
                std::slice::from_ref(&member.row),
                layout,
                &member.dependencies,
            )
            .await;
            assert_ne!(
                member.publication.source.reference(),
                moved.source.reference()
            );
            assert_ne!(member.publication.generation, moved.generation);
        }
    }

    async fn verify_reservations(
        &self,
        ctx: &TestContext,
        read: &PathRead,
        attempts: [u64; 3],
    ) -> u64 {
        let mut total = 0;
        assert_eq!(read.ids.len(), attempts.len());
        for ((member, &id), count) in self.members.iter().zip(&read.ids).zip(attempts) {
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
            assert_eq!(
                pin.archive().unwrap().location(),
                member.publication.source.reference()
            );
            assert_eq!(
                pin.reserved_read_bytes(),
                count * HISTORY_ARCHIVE_READ_ATTEMPT_BYTES as u64
            );
            total += pin.reserved_read_bytes();
        }
        total
    }
}

#[derive(Default)]
struct PathRead {
    ids: Vec<Uuid>,
    provider_bytes: Vec<usize>,
    discovery_bytes: usize,
}

impl PathRead {
    async fn consume(&mut self, ctx: &TestContext, view: HistoryArchiveView) -> usize {
        self.ids.push(view.capture_id());
        let charged = view.charged_read_bytes();
        self.provider_bytes.push(charged);
        view.finish_in_process(&ctx.storage).await.unwrap();
        charged
    }
}

#[actix_web::test]
async fn historical_parent_resume_requires_a_fresh_ancestor_grant() {
    with_overflow_backend(async |ctx| {
        let hierarchy = Hierarchy::create(ctx, ArchiveLayout::Default).await;
        let point = HistoryArchivePoint::Exact {
            version: hierarchy.members[0].row.identity().version(),
        };
        let mut budget = ReadBudget::default();
        let first = hierarchy.read(ctx, point, &mut budget).await.unwrap();
        hierarchy
            .relocate(ctx, ArchiveLayout::DependencyBatch)
            .await;
        hierarchy.resume(ctx, &first, &mut budget).await.unwrap();
        hierarchy.verify_reservations(ctx, &first, [2; 3]).await;
        ctx.storage
            .revoke_local_collection_grant(local_grant(ctx))
            .await
            .unwrap()
            .into_value();
        // Children retain their own direct grants. Only the ancestor fails.
        for &id in &first.ids[..2] {
            retry::resume(ctx, id)
                .await
                .unwrap()
                .finish_in_process(&ctx.storage)
                .await
                .unwrap();
        }
        assert!(matches!(
            retry::resume(ctx, first.ids[2]).await,
            Err(ApiError::Forbidden(_))
        ));
    })
    .await;
}

#[actix_web::test]
async fn hierarchy_retry_exhaustion_stops_before_another_pin() {
    with_overflow_backend(async |ctx| {
        let hierarchy = Hierarchy::create(ctx, ArchiveLayout::Default).await;
        let point = HistoryArchivePoint::Exact {
            version: hierarchy.members[0].row.identity().version(),
        };
        // The first path and two reopens cross 96 KiB after the 64 KiB parent
        // has been read twice. The final attempt no longer fits in full.
        let mut budget = ReadBudget::new(ByteLimit::new(
            HISTORY_ARCHIVE_READ_ATTEMPT_BYTES + 96 * 1024,
        ));
        let first = hierarchy.read(ctx, point, &mut budget).await.unwrap();
        hierarchy
            .relocate(ctx, ArchiveLayout::DependencyBatch)
            .await;
        let spent = budget.charged();
        assert!(matches!(
            hierarchy.resume(ctx, &first, &mut budget).await,
            Err(BudgetLimited)
        ));
        assert_eq!(
            budget.charged(),
            spent + first.provider_bytes[0] + first.provider_bytes[1]
        );
        hierarchy.verify_reservations(ctx, &first, [2, 2, 1]).await;
        assert!(budget.manifest().is_err());
    })
    .await;
}

enum RetryCache {
    Cold,
    Warm,
}

#[rstest]
#[case::exact(false)]
#[case::as_of(true)]
#[actix_web::test]
#[ignore = "PostgreSQL authorized hierarchy read and cold resume after relocation"]
async fn postgres_archive_hierarchy_traffic(#[case] as_of: bool) {
    measure(as_of, RetryCache::Cold).await;
}

#[rstest]
#[case::exact(false)]
#[case::as_of(true)]
#[actix_web::test]
#[ignore = "PostgreSQL authorized hierarchy read and warm resume after relocation"]
async fn postgres_archive_hierarchy_warm_retry(#[case] as_of: bool) {
    measure(as_of, RetryCache::Warm).await;
}

async fn measure(as_of: bool, cache: RetryCache) {
    let pages = PageProbe::new().await;
    let (traffic, url, relay) = WireTraffic::start().await;
    with_isolated_archive_backend(StorageBackendKind::Postgres, url.as_str(), async |ctx| {
        let hierarchy = Hierarchy::create(ctx, ArchiveLayout::Default).await;
        let leaf = &hierarchy.members[0].row;
        let payload = serde_json::to_vec(leaf.payload()).unwrap().len();
        let point = if as_of {
            HistoryArchivePoint::AsOf { at: leaf.valid_from() }
        } else {
            HistoryArchivePoint::Exact { version: leaf.identity().version() }
        };
        let mut budget = ReadBudget::default();
        let before = pages.start_cold().await;
        let start = traffic.observed();
        let first = hierarchy.read(ctx, point, &mut budget).await.unwrap();
        let end = traffic.observed();
        let first_pages = pages.finish(before).await;
        hierarchy.relocate(ctx, ArchiveLayout::DependencyBatch).await;
        let (retry_cache, before) = match cache {
            RetryCache::Cold => ("cold", pages.start_cold().await),
            RetryCache::Warm => ("warm", pages.start_warm().await),
        };
        let retry_start = traffic.observed();
        let second = hierarchy.resume(ctx, &first, &mut budget).await.unwrap();
        let retry_end = traffic.observed();
        let retry_pages = pages.finish(before).await;
        let reserved = hierarchy.verify_reservations(ctx, &second, [2; 3]).await;
        assert_eq!(
            budget.charged(),
            first.discovery_bytes
                + first.provider_bytes.iter().chain(&second.provider_bytes).sum::<usize>()
        );
        println!("ARCHIVE_HIERARCHY {}", json!({
            "retry_cache": retry_cache, "group_budget": budget.report(),
            "lookup": if as_of { "as_of" } else { "exact" },
            "payload_bytes": payload, "captures": first.ids.len(), "reserved_bytes": reserved,
            "manifest_discovery_bytes": first.discovery_bytes,
            "first_provider_bytes": first.provider_bytes, "retry_provider_bytes": second.provider_bytes,
            "first_request_bytes": end[0]-start[0], "first_reply_bytes": end[1]-start[1],
            "retry_request_bytes": retry_end[0]-retry_start[0], "retry_reply_bytes": retry_end[1]-retry_start[1],
            "first_postgres": first_pages, "retry_postgres": retry_pages,
        }));
    }).await;
    relay.abort();
    assert!(relay.await.unwrap_err().is_cancelled());
}
