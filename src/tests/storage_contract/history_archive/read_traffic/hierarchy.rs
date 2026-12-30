//! Compose three independently authorized collection captures. This is not
//! atomic graph coverage. Each edge must come from the previous verified row.
use super::super::{prefix, with_overflow_backend};
use super::{
    ApiError, ArchiveLayout, HistoryArchivePoint, HistoryArchiveRow, HistoryArchiveStorage,
    PageProbe, Publication, TestContext, WireTraffic, authorize_reader, local_grant,
    publish_layout, retry, with_isolated_archive_backend,
};
use crate::events::EventContext;
use crate::services::archive::HistoryArchiveQuery;
use crate::services::archive::HistoryArchiveView;
use crate::storage::StorageBackendKind;
use chrono::Duration;
use hubuum_domain::{CollectionId, ResourceIdentity};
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

struct Member {
    row: HistoryArchiveRow,
    publication: Publication,
}

impl Member {
    async fn close(ctx: &mut TestContext, id: CollectionId, layout: ArchiveLayout) -> Self {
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
        let row = ctx
            .capture_resource(
                identity.resource(),
                HistoryArchivePoint::Exact {
                    version: identity.version(),
                },
                Duration::hours(1),
            )
            .await
            .hot()
            .unwrap()
            .clone();
        let publication = publish_layout(ctx, std::slice::from_ref(&row), layout).await;
        Self { row, publication }
    }

    // Resolve the manifest from the admitted pin. A fixture's precomputed
    // reference must never substitute for a missing or mismatched capture.
    async fn enroll(&self, ctx: &TestContext, query: &HistoryArchiveQuery) -> usize {
        let source = query
            .retrieval_source_for_test(&ctx.context, &ctx.subject)
            .await
            .unwrap();
        assert_eq!(source.reference(), self.publication.source.reference());
        retry::enroll(ctx, query, &source).await;
        source.manifest().encoded_len()
    }

    fn verify(&self, id: Uuid, view: &HistoryArchiveView) {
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

struct Hierarchy {
    // Leaf first. The fixture is an oracle. Discovery follows the authorized
    // parent ID and the immutable correspondence, never a current parent row.
    members: [Member; 3],
    boundary: ParentLink,
}

impl Hierarchy {
    async fn create(ctx: &mut TestContext, layout: ArchiveLayout) -> Self {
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
        Self {
            boundary,
            members: [
                Member::close(ctx, leaf, layout).await,
                Member::close(ctx, parent, layout).await,
                Member::close(ctx, ancestor, layout).await,
            ],
        }
    }

    async fn read(&self, ctx: &TestContext, root: HistoryArchivePoint) -> PathRead {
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
            let query = ctx.collection_query(parent.collection, point).await;
            let id = query.id();
            result.discovery_bytes += expected.enroll(ctx, &query).await;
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
            result.consume(ctx, view).await;
        }
        assert_eq!(
            link.as_ref(),
            Some(&self.boundary),
            "stop at the built-in root"
        );
        result
    }

    async fn resume(&self, ctx: &TestContext, first: &PathRead) -> Result<PathRead, ApiError> {
        let mut result = PathRead::default();
        assert_eq!(first.ids.len(), self.members.len());
        for (member, &id) in self.members.iter().zip(&first.ids) {
            let view = retry::resume(ctx, id).await?;
            member.verify(id, &view);
            result.consume(ctx, view).await;
        }
        assert_eq!(first.ids, result.ids);
        assert_eq!(first.provider_bytes, result.provider_bytes);
        Ok(result)
    }

    async fn relocate(&self, ctx: &TestContext, layout: ArchiveLayout) {
        for member in &self.members {
            let moved = publish_layout(ctx, std::slice::from_ref(&member.row), layout).await;
            assert_ne!(
                member.publication.source.reference(),
                moved.source.reference()
            );
            assert_ne!(member.publication.generation, moved.generation);
        }
    }

    async fn verify_reservations(&self, ctx: &TestContext, read: &PathRead) -> u64 {
        let mut total = 0;
        for (member, &id) in self.members.iter().zip(&read.ids) {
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
                2 * HISTORY_ARCHIVE_READ_ATTEMPT_BYTES as u64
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
    async fn consume(&mut self, ctx: &TestContext, view: HistoryArchiveView) {
        self.ids.push(view.capture_id());
        self.provider_bytes.push(view.charged_read_bytes());
        view.finish_in_process(&ctx.storage).await.unwrap();
    }
}

#[actix_web::test]
async fn historical_parent_resume_requires_a_fresh_ancestor_grant() {
    with_overflow_backend(async |ctx| {
        let hierarchy = Hierarchy::create(ctx, ArchiveLayout::Default).await;
        let point = HistoryArchivePoint::Exact {
            version: hierarchy.members[0].row.identity().version(),
        };
        let first = hierarchy.read(ctx, point).await;
        hierarchy
            .relocate(ctx, ArchiveLayout::DependencyBatch)
            .await;
        hierarchy.resume(ctx, &first).await.unwrap();
        hierarchy.verify_reservations(ctx, &first).await;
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

#[rstest]
#[case::exact(false)]
#[case::as_of(true)]
#[actix_web::test]
#[ignore = "PostgreSQL authorized hierarchy read and cold resume after relocation"]
async fn postgres_archive_hierarchy_traffic(#[case] as_of: bool) {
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
        let before = pages.start_cold().await;
        let start = traffic.observed();
        let first = hierarchy.read(ctx, point).await;
        let end = traffic.observed();
        let first_pages = pages.finish(before).await;
        hierarchy.relocate(ctx, ArchiveLayout::DependencyBatch).await;
        let before = pages.start_cold().await;
        let retry_start = traffic.observed();
        let second = hierarchy.resume(ctx, &first).await.unwrap();
        let retry_end = traffic.observed();
        let retry_pages = pages.finish(before).await;
        let reserved = hierarchy.verify_reservations(ctx, &second).await;
        println!("ARCHIVE_HIERARCHY {}", json!({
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
