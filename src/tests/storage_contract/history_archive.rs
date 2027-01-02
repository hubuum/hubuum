use super::history_fixtures::owner_user;
use super::*;
use crate::permissions::test_support::{MockAllowRule, MockTreetopBackend};
use crate::permissions::{ResourceFields, ResourceKind};
use crate::services::archive::{
    HistoryArchiveAdmission, HistoryArchiveQuery, HistoryArchiveRequest,
};
use crate::services::history::segments::{
    HistorySegment, RetainedHistorySegment, SEGMENT_BYTES, SegmentRecord, SegmentRewriteSelection,
    SegmentScope, VersionInterval,
};
use crate::storage::storage_handle;
use chrono::{Duration as TimeDelta, Utc};
use hubuum_artifacts::{
    ArtifactError, ArtifactIdentity, ArtifactLimits, ArtifactReference, ArtifactWriter,
    Destination, DestinationId,
};
use hubuum_budget::ByteLimit;
use hubuum_domain::{PrincipalIdentity, ResourceIdentity, VersionIdentity};
use hubuum_storage_core::*;
use rstest::rstest;
use serde_json::json;
use std::panic::{AssertUnwindSafe, resume_unwind};
use std::sync::LazyLock;

static ARCHIVE_METRICS: LazyLock<()> =
    LazyLock::new(|| crate::observability::metrics::init().unwrap());

// Deliberately oversized rows must never enter the shared application database:
// unrelated full-backup contracts enforce a smaller per-row limit. These cases
// also retain service publication owners, so use their own disposable database
// rather than the database later used for destructive restore certification.
#[cfg(feature = "integration-test-support")]
async fn with_overflow_backend(test: impl for<'a> AsyncFn(&'a mut TestContext)) {
    let runtime_url = crate::test_support::archive_test_runtime_database_url();
    for kind in [StorageBackendKind::Memory, StorageBackendKind::Postgres] {
        with_isolated_archive_backend(kind, &runtime_url, &test).await;
    }
}

#[cfg(feature = "integration-test-support")]
async fn with_isolated_archive_backend(
    kind: StorageBackendKind,
    runtime_url: &str,
    test: impl for<'a> AsyncFnOnce(&'a mut TestContext),
) {
    let _guard = crate::test_support::RESTORE_TEST_LOCK.lock().await;
    let owner_url = crate::test_support::archive_test_migration_database_url();
    let target = hubuum_storage_postgres::test_support::IsolatedRestoreTarget::new(
        &owner_url,
        &hubuum_storage_postgres::test_support::integration_test_database_url(),
    )
    .unwrap();
    let owner_pool = crate::test_support::postgres_test_pool_with_timeout(
        &owner_url,
        8,
        crate::config::DEFAULT_DB_STATEMENT_TIMEOUT_MS,
    );
    let fixture = crate::test_support::RestoreContractFixture::new(kind, owner_pool.clone())
        .await
        .unwrap();
    let backend = match kind {
        StorageBackendKind::Memory => fixture.storage().clone(),
        StorageBackendKind::Postgres => {
            let pool = crate::test_support::postgres_test_pool_with_timeout(
                runtime_url,
                8,
                crate::config::DEFAULT_DB_STATEMENT_TIMEOUT_MS,
            );
            crate::storage::StorageHandle::postgres(pool)
        }
    };
    let result = AssertUnwindSafe(TestContext::run(backend, async |ctx| {
        // Keep the archive scenario out of the nested restore and cleanup
        // futures so debug builds fit on the default test thread stack.
        let outcome = AssertUnwindSafe(Box::pin(test(ctx))).catch_unwind().await;
        if kind == StorageBackendKind::Postgres {
            for resource in
                std::iter::once(ctx.resource).chain(ctx.related_resources.iter().copied())
            {
                hubuum_storage_postgres::test_support::delete_isolated_history_archive_captures(
                    &owner_pool,
                    &target,
                    ctx.permit.owner().unwrap().id(),
                    resource,
                )
                .await
                .unwrap();
            }
        }
        // Children restrict deletion of the parent, even when a probe panics.
        for id in ctx.related_collections.drain(..).rev() {
            ctx.storage
                .collection_store()
                .delete_collection(id, &EventContext::system())
                .await
                .unwrap()
                .into_value();
        }
        if let Err(panic) = outcome {
            resume_unwind(panic);
        }
    }))
    .catch_unwind()
    .await;
    fixture.restore_original().await.unwrap();
    if let Err(panic) = result {
        resume_unwind(panic);
    }
}

struct TestContext {
    storage: StorageHandle,
    context: AppContext,
    fixture: BackendObjectFixture,
    user: BackendUserFixture,
    subject: StorageAuthenticationPrincipal,
    resource: ResourceIdentity,
    #[cfg(feature = "integration-test-support")]
    related_resources: Vec<ResourceIdentity>,
    #[cfg(feature = "integration-test-support")]
    related_collections: Vec<CollectionId>,
    principal: PrincipalIdentity,
    permit: StorageExecutionPermit,
    archive_permit: HistoryArchiveExecutionPermit,
    archive_work: Option<HistoryArchiveExecutionOwner>,
    registration: Option<RuntimeRegistration>,
}
impl TestContext {
    async fn start(storage: StorageHandle) -> Self {
        Self::start_isolated(storage, None).await
    }

    async fn start_isolated(
        storage: StorageHandle,
        isolation: Option<RuntimeIsolationDomain>,
    ) -> Self {
        // Exercise the finite operation-label contract even in focused runs,
        // independently of whether another test initialized global metrics.
        LazyLock::force(&ARCHIVE_METRICS);
        let fixture =
            create_backend_object_fixture(&storage, &prefix("history_archive"), vec![]).await;
        let user = owner_user(&storage, &fixture).await;
        let subject = storage
            .get_authentication_identity(user.principal_id)
            .await
            .unwrap()
            .into_parts()
            .0;
        let evidence = storage
            .resolve_logical_identity(StorageIdentityTarget::Resource {
                kind: StorageIdentityResourceKind::Collection,
                id: fixture.collection.id().into(),
            })
            .await
            .unwrap();
        let resource = evidence
            .subject()
            .and_then(StorageIdentitySubject::record_identity)
            .unwrap()
            .resource();
        let principal = match storage
            .resolve_logical_identity(StorageIdentityTarget::Principal(user.principal_id))
            .await
            .unwrap()
            .subject()
            .unwrap()
        {
            StorageIdentitySubject::Principal { identity } => identity.known_identity().unwrap(),
            _ => panic!("principal identity"),
        };
        let registration = storage.register_runtime_isolated(isolation).await.unwrap();
        let permit = storage
            .capture_application_execution(Some(registration.owner()))
            .await
            .unwrap();
        let archive_work = storage
            .run_in_scope(
                StorageExecutionScope::default().with_application_access(permit.clone()),
                storage.admit_history_archive_execution(),
            )
            .await
            .unwrap();
        let archive_permit = archive_work.permit().clone();
        let bound = storage.clone().with_runtime_owner(registration.owner());
        let policy = Arc::new(MockTreetopBackend::new());
        policy.add_rule(MockAllowRule {
            group_id: fixture.owned_group.as_ref().unwrap().id().id(),
            action: crate::models::Permissions::ReadCollection,
            resource_kind: ResourceKind::Collection,
            resource_id: None,
            attrs: ResourceFields {
                collection_id: Some(fixture.collection.id().id()),
                ..Default::default()
            },
        });
        let context = AppContext::new(bound, policy);
        Self {
            storage,
            context,
            fixture,
            user,
            subject,
            resource,
            #[cfg(feature = "integration-test-support")]
            related_resources: Vec::new(),
            #[cfg(feature = "integration-test-support")]
            related_collections: Vec::new(),
            principal,
            permit,
            archive_permit,
            archive_work: Some(archive_work),
            registration: Some(registration),
        }
    }

    async fn run(storage: StorageHandle, test: impl for<'a> AsyncFnOnce(&'a mut Self)) {
        let mut context = Self::start(storage).await;
        let result = AssertUnwindSafe(test(&mut context)).catch_unwind().await;
        if result.is_ok() {
            context.settle_direct_work().await;
        }
        // Panic/unknown work retains its own obligation; no registry reset.
        if let Some(registration) = context.registration.take() {
            context
                .storage
                .unregister_runtime(registration)
                .await
                .unwrap();
        }
        delete_backend_user(&context.storage, context.user).await;
        delete_backend_object_fixture(&context.storage, context.fixture).await;
        if let Err(panic) = result {
            resume_unwind(panic);
        }
    }
    async fn settle_direct_work(&mut self) {
        // Only this fixture's direct, fully awaited operations are covered.
        // No HTTP/transport/serialization consumer is issued here. Service
        // query owners are independent and are NOT retired by this cleanup.
        let work = self.archive_work.take().unwrap();
        let completed = work
            .after_drained(std::future::ready(Ok(())), std::future::ready(Ok(())))
            .await
            .unwrap();
        self.storage
            .settle_history_producer(completed.producer())
            .await
            .unwrap();
        self.storage
            .settle_history_publication(completed.into_publication())
            .await
            .unwrap();
    }
    async fn with_archive<F: std::future::Future>(&self, future: F) -> F::Output {
        let scope = self
            .archive_permit
            .reenter_scope(&self.storage.current_execution_scope())
            .expect("original fixture authority");
        self.storage.run_in_scope(scope, future).await
    }
    async fn capture(&self, point: HistoryArchivePoint) -> HistoryArchiveCapture {
        self.capture_with_ttl(point, TimeDelta::hours(1)).await
    }

    async fn capture_with_ttl(
        &self,
        point: HistoryArchivePoint,
        ttl: TimeDelta,
    ) -> HistoryArchiveCapture {
        self.capture_resource(self.resource, point, ttl).await
    }

    async fn capture_resource(
        &self,
        resource: ResourceIdentity,
        point: HistoryArchivePoint,
        ttl: TimeDelta,
    ) -> HistoryArchiveCapture {
        let catalog = self
            .with_archive(
                self.storage
                    .history_archive_catalog(resource, &self.archive_permit),
            )
            .await
            .unwrap();
        self.with_archive(self.storage.capture_history_archive(
            HistoryArchiveCaptureRequest::new(
                self.principal,
                HistoryArchiveSelection::new(
                    StorageBackupHistorySection::CollectionHistory,
                    resource,
                    point,
                ),
                catalog.generation(),
                Utc::now() + ttl,
            ),
            &self.archive_permit,
        ))
        .await
        .unwrap()
    }
    async fn query(&self, point: HistoryArchivePoint) -> HistoryArchiveQuery {
        self.collection_query(self.fixture.collection.id(), point)
            .await
    }
    async fn collection_query(
        &self,
        collection: CollectionId,
        point: HistoryArchivePoint,
    ) -> HistoryArchiveQuery {
        match HistoryArchiveQuery::capture(
            &self.context,
            &self.subject,
            None,
            HistoryArchiveRequest::collection(collection, point, Utc::now() + TimeDelta::hours(1)),
        )
        .await
        .unwrap()
        {
            HistoryArchiveAdmission::Captured(query) => *query,
            HistoryArchiveAdmission::BudgetLimited(_) => panic!("bounded fixture"),
        }
    }
    async fn close(&self) {
        self.storage
            .collection_store()
            .update_collection(
                self.fixture.collection.id(),
                StorageCollectionUpdate::new(None, Some(prefix("updated"))),
                &EventContext::system(),
            )
            .await
            .unwrap()
            .into_value();
    }
    async fn closed(&self) -> HistoryArchiveRow {
        self.closed_with_capture_ttl(TimeDelta::hours(1)).await
    }

    async fn closed_with_capture_ttl(&self, ttl: TimeDelta) -> HistoryArchiveRow {
        let initial = self
            .capture_with_ttl(HistoryArchivePoint::AsOf { at: Utc::now() }, ttl)
            .await
            .hot()
            .unwrap()
            .identity();
        self.close().await;
        self.capture_with_ttl(
            HistoryArchivePoint::Exact {
                version: initial.version(),
            },
            ttl,
        )
        .await
        .hot()
        .unwrap()
        .clone()
    }
    async fn descriptor(
        &self,
        row: &HistoryArchiveRow,
        corrupt: bool,
        dependencies: Vec<VersionIdentity>,
    ) -> HistoryArchiveDescriptor {
        self.with_archive(self.descriptor_in_scope(row, corrupt, dependencies))
            .await
    }
    async fn descriptor_in_scope(
        &self,
        row: &HistoryArchiveRow,
        corrupt: bool,
        dependencies: Vec<VersionIdentity>,
    ) -> HistoryArchiveDescriptor {
        let store = self.storage.artifact_store();
        let destination_id = DestinationId::generate();
        let destination = Destination::new(
            destination_id,
            format!("history-archive-{}", String::from(destination_id)),
        )
        .unwrap();
        store.register_destination(&destination).await.unwrap();
        let scope = SegmentScope::new(
            StorageBackupHistorySection::CollectionHistory,
            self.resource,
        );
        let payload = if corrupt {
            let mut payload = row.payload().clone();
            payload["description"] = json!("substituted");
            payload
        } else {
            row.payload().clone()
        };
        let record = SegmentRecord::new(
            scope.clone(),
            VersionInterval::new(
                self.resource,
                row.identity().version(),
                row.valid_from(),
                row.valid_to().unwrap(),
            )
            .unwrap(),
            payload,
        )
        .with_dependencies(dependencies.clone())
        .unwrap();
        let segment = HistorySegment::stage(
            store.as_ref(),
            ArtifactIdentity::new(destination.id()),
            scope,
            vec![record],
        )
        .await
        .unwrap();
        let reference = store.publish(segment.proof()).await.unwrap();
        HistoryArchiveDescriptor::new(row, dependencies, segment.format_version(), reference)
            .unwrap()
    }
    async fn malformed_descriptor(
        &self,
        row: &HistoryArchiveRow,
        overlap: bool,
    ) -> HistoryArchiveDescriptor {
        self.with_archive(self.malformed_descriptor_in_scope(row, overlap))
            .await
    }
    async fn malformed_descriptor_in_scope(
        &self,
        row: &HistoryArchiveRow,
        overlap: bool,
    ) -> HistoryArchiveDescriptor {
        let store = self.storage.artifact_store();
        let destination_id = DestinationId::generate();
        let destination = Destination::new(
            destination_id,
            format!("malformed-index-{}", String::from(destination_id)),
        )
        .unwrap();
        store.register_destination(&destination).await.unwrap();
        let scope = SegmentScope::new(
            StorageBackupHistorySection::CollectionHistory,
            self.resource,
        );
        let end = row.valid_to().unwrap();
        let records = vec![
            SegmentRecord::new(
                scope.clone(),
                VersionInterval::new(
                    self.resource,
                    row.identity().version(),
                    row.valid_from(),
                    end,
                )
                .unwrap(),
                row.payload().clone(),
            ),
            SegmentRecord::new(
                scope.clone(),
                VersionInterval::new(
                    self.resource,
                    VersionIdentity::generate(),
                    end,
                    end + TimeDelta::seconds(1),
                )
                .unwrap(),
                row.payload().clone(),
            ),
        ];
        let segment = HistorySegment::stage(
            store.as_ref(),
            ArtifactIdentity::new(destination.id()),
            scope,
            records,
        )
        .await
        .unwrap();
        let manifest = segment.proof().manifest();
        // Only this tiny synthetic fixture is materialized, never production data.
        assert!(manifest.byte_size() < 64 * 1024);
        let mut bytes = Vec::new();
        for ordinal in 0..manifest.block_count() {
            bytes.extend_from_slice(
                &store
                    .block(manifest.identity(), ordinal)
                    .await
                    .unwrap()
                    .unwrap(),
            );
        }
        store.abort(manifest.identity()).await.unwrap();
        let footer = bytes.len() - 9;
        let index_length =
            u32::from_le_bytes(bytes[footer..footer + 4].try_into().unwrap()) as usize;
        let index_start = footer - index_length;
        // The v3 index stores each byte position as a column of deltas.
        // A zero delta on row two duplicates the first key or interval start.
        assert_eq!(segment.format_version(), 3);
        let width = usize::from(bytes[index_start]);
        let mut columns =
            zstd::bulk::decompress(&bytes[index_start + 1..footer], 2 * (48 + width)).unwrap();
        let field = if overlap {
            16 + width..28 + width
        } else {
            16..16 + width
        };
        for position in field {
            columns[2 * position + 1] = 0;
        }
        let frame = zstd::bulk::compress(&columns, 3).unwrap();
        let marker = bytes[footer + 4..].to_vec();
        bytes.truncate(index_start + 1);
        bytes.extend_from_slice(&frame);
        bytes.extend_from_slice(&((1 + frame.len()) as u32).to_le_bytes());
        bytes.extend_from_slice(&marker);
        let limits = ArtifactLimits::builder()
            .block_bytes(512 * 1024)
            .artifact_bytes(64 * 1024)
            .build()
            .unwrap();
        let mut writer = ArtifactWriter::new(
            store.as_ref(),
            ArtifactIdentity::new(destination.id()),
            limits,
        )
        .await
        .unwrap();
        writer.write(&bytes).await.unwrap();
        let reference = writer.finish().await.unwrap();
        let malformed = RetainedHistorySegment::open(
            store.as_ref(),
            &reference,
            &mut ByteLimit::new(16 * 1024 * 1024).start(),
        )
        .await;
        let reason = if overlap {
            "Overlapping history validity intervals"
        } else {
            "Duplicate history version identity"
        };
        assert!(matches!(malformed,Err(ArtifactError::Corrupt(message)) if message==reason));
        HistoryArchiveDescriptor::new(row, vec![], segment.format_version(), reference).unwrap()
    }

    async fn publish(&self, descriptor: HistoryArchiveDescriptor) -> HistoryArchiveCatalog {
        let catalog = self
            .with_archive(
                self.storage
                    .history_archive_catalog(self.resource, &self.archive_permit),
            )
            .await
            .unwrap();
        self.with_archive(self.storage.publish_history_archive(
            catalog.generation(),
            vec![descriptor],
            &self.archive_permit,
        ))
        .await
        .unwrap()
    }
}

#[rstest]
#[case::exact(false)]
#[case::as_of(true)]
#[actix_web::test]
async fn catalog_persists_and_service_reads_retained_segment(#[case] as_of: bool) {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        TestContext::run(backend, async |ctx| {
            let row = ctx.closed().await;
            let descriptor = ctx.descriptor(&row, false, vec![]).await;
            let published = ctx.publish(descriptor).await;
            let loaded = ctx
                .with_archive(
                    ctx.storage
                        .history_archive_catalog(ctx.resource, &ctx.archive_permit),
                )
                .await
                .unwrap();
            assert_eq!(loaded, published);
            let point = if as_of {
                HistoryArchivePoint::AsOf {
                    at: row.valid_from(),
                }
            } else {
                HistoryArchivePoint::Exact {
                    version: row.identity().version(),
                }
            };
            let query = ctx.query(point).await;
            let result = query
                .execute(&ctx.context, &ctx.subject, None)
                .await
                .unwrap();
            let view = result
                .access(&ctx.context, &ctx.subject, None)
                .await
                .unwrap();
            assert_eq!(view.row(), Some(&row));
            assert!(view.charged_read_bytes() > 0);
        })
        .await;
    }
}

#[cfg(feature = "integration-test-support")]
#[rstest]
#[case::with_primary_commitment(true)]
#[case::legacy_full_primary(false)]
#[actix_web::test]
async fn retained_read_reconstructs_the_original_large_escaped_description(
    #[case] has_commitment: bool,
) {
    with_overflow_backend(async |ctx| {
        let description = "δ\n\"\\x".repeat(200_000);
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
        let row = ctx.closed().await;
        let descriptor = ctx.descriptor(&row, false, Vec::new()).await;
        let descriptor = if has_commitment {
            descriptor
        } else {
            let mut legacy = serde_json::to_value(descriptor).unwrap();
            legacy
                .as_object_mut()
                .unwrap()
                .remove("primary_commitment_v1")
                .unwrap();
            serde_json::from_value(legacy).unwrap()
        };
        ctx.publish(descriptor).await;
        let query = ctx
            .query(HistoryArchivePoint::Exact {
                version: row.identity().version(),
            })
            .await;
        let result = query
            .execute(&ctx.context, &ctx.subject, None)
            .await
            .unwrap();
        let view = result
            .access(&ctx.context, &ctx.subject, None)
            .await
            .unwrap();
        assert_eq!(view.row(), Some(&row));
    })
    .await;
}

#[actix_web::test]
async fn captured_open_version_is_unchanged_by_later_closure() {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        TestContext::run(backend, async |ctx| {
            let expected = ctx
                .capture(HistoryArchivePoint::AsOf { at: Utc::now() })
                .await
                .hot()
                .unwrap()
                .clone();
            let query = ctx
                .query(HistoryArchivePoint::AsOf { at: Utc::now() })
                .await;
            ctx.close().await;
            let result = query
                .execute(&ctx.context, &ctx.subject, None)
                .await
                .unwrap();
            let view = result
                .access(&ctx.context, &ctx.subject, None)
                .await
                .unwrap();
            assert_eq!(view.row(), Some(&expected));
        })
        .await;
    }
}

#[actix_web::test]
async fn catalog_replacement_keeps_admitted_location_and_generation() {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        TestContext::run(backend, async |ctx| {
            let row = ctx.closed().await;
            let first = ctx.publish(ctx.descriptor(&row, false, vec![]).await).await;
            let query = ctx
                .query(HistoryArchivePoint::Exact {
                    version: row.identity().version(),
                })
                .await;
            let missing = ArtifactReference::from_catalog(
                ArtifactIdentity::new(DestinationId::generate()),
                [1; 32],
            );
            ctx.publish(HistoryArchiveDescriptor::new(&row, vec![], 1, missing).unwrap())
                .await;
            let result = query
                .execute(&ctx.context, &ctx.subject, None)
                .await
                .unwrap();
            let view = result
                .access(&ctx.context, &ctx.subject, None)
                .await
                .unwrap();
            assert_eq!(view.generation(), first.generation());
            assert_eq!(view.row(), Some(&row));
        })
        .await;
    }
}

#[cfg(feature = "integration-test-support")]
async fn rewrite_review(
    operator: &StorageHandle,
    fence: ApplicationFence,
    members: impl IntoIterator<Item = StorageRecordIdentity>,
) -> ArchiveRewriteFingerprint {
    let targets = HistoryArchiveRewriteTargets::try_new(members).unwrap();
    operator
        .history_archive_rewrite_inventory(&targets, fence)
        .await
        .unwrap()
        .fingerprint()
}

#[cfg(feature = "integration-test-support")]
fn pin_operator(ctx: &TestContext) -> StorageHandle {
    match ctx.storage.descriptor().kind() {
        StorageBackendKind::Memory => ctx.storage.clone(),
        StorageBackendKind::Postgres => {
            StorageHandle::postgres(crate::test_support::postgres_test_pool(
                &crate::test_support::archive_test_migration_database_url(),
                2,
            ))
        }
    }
}

#[cfg(feature = "integration-test-support")]
#[actix_web::test]
async fn postgres_rewrite_inventory_keeps_one_snapshot_when_a_later_target_moves() {
    use hubuum_storage_postgres::{PostgresFaultController, PostgresFaultPoint};
    use std::time::Duration;

    let runtime_url = crate::test_support::archive_test_runtime_database_url();
    with_isolated_archive_backend(StorageBackendKind::Postgres, &runtime_url, async |ctx| {
        let mut rows = [ctx.closed().await, ctx.closed().await];
        rows.sort_by_key(|row| row.identity().version());
        let targets =
            HistoryArchiveRewriteTargets::try_new(rows.iter().map(HistoryArchiveRow::identity))
                .unwrap();
        let original = ctx.descriptor(&rows[1], false, vec![]).await;
        let replacement = ctx.descriptor(&rows[1], false, vec![]).await;
        let original_generation = ctx.publish(original.clone()).await.generation();
        let fence = ctx.permit.fence();
        let operator = pin_operator(ctx);
        let pause =
            PostgresFaultController::pausing(PostgresFaultPoint::ArchiveInventoryAfterFirstTarget);
        let read = pause.run(operator.history_archive_rewrite_inventory(&targets, fence));
        let relocate = async {
            tokio::time::timeout(Duration::from_secs(10), pause.wait_until_reached())
                .await
                .unwrap();
            let catalog = ctx.publish(replacement.clone()).await;
            pause.resume();
            catalog.generation()
        };
        let (before, new_generation) = tokio::join!(read, relocate);
        let before = before
            .unwrap()
            .into_settled_observations(&targets, fence)
            .unwrap();
        let after = operator
            .history_archive_rewrite_inventory(&targets, fence)
            .await
            .unwrap()
            .into_settled_observations(&targets, fence)
            .unwrap();
        assert!(
            before
                .iter()
                .all(|observation| observation.catalog_generation() == original_generation)
        );
        assert_eq!(
            before[1].locations(),
            std::slice::from_ref(original.location())
        );
        assert_eq!(after[1].catalog_generation(), new_generation);
        assert_eq!(after[1].current_location(), Some(replacement.location()));
        assert!(after[1].locations().contains(original.location()));
    })
    .await;
}

#[cfg(all(unix, feature = "integration-test-support"))]
#[rstest]
#[case::no_catalog_member(0)]
#[case::current_member(1)]
#[case::displaced_member(2)]
#[actix_web::test]
async fn operator_archive_copy_review_exposes_only_the_selected_version_inventory(
    #[case] publications: usize,
) {
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};

    use crate::services::deletion_recovery::{ArchiveCopyReview, status, tests::Fixture};

    with_overflow_backend(async |ctx| {
        let row = ctx.closed().await;
        let target = row.identity();
        let repository = Fixture::with_storage(pin_operator(ctx)).await;
        let review = async || {
            let report = status(
                &repository.storage,
                &repository.directory,
                &repository.key,
                Some(ArchiveCopyReview::Single(target)),
            )
            .await
            .unwrap();
            serde_json::to_value(report).unwrap()["archive_copy_inventory"].clone()
        };
        let mut prior = review().await;
        let mut destinations = serde_json::Map::new();
        for index in 0..publications {
            let descriptor = ctx.descriptor(&row, false, vec![]).await;
            let destination = descriptor.location().identity().destination();
            let current = index + 1 == publications;
            destinations.insert(
                String::from(destination),
                json!({
                    "authoritative": current,
                    "recorded_locations": 1,
                    "catalogued_locations": usize::from(current),
                    "retained_segment_readers": 0,
                    "retained_provider_attempts": 0,
                }),
            );
            ctx.publish(descriptor).await;
            let next = review().await;
            assert_ne!(
                prior["inventory_fingerprint"],
                next["inventory_fingerprint"]
            );
            prior = next;
        }
        let fingerprint = prior["inventory_fingerprint"].as_str().unwrap();
        assert_eq!(URL_SAFE_NO_PAD.decode(fingerprint).unwrap().len(), 32);
        assert_eq!(
            review().await,
            json!({
                "target": target,
                "catalog_generation": publications,
                "currently_catalogued": publications > 0,
                "recorded_locations": publications,
                "destinations": destinations,
                "pending_publications": 0,
                // closed() captured the same version before and after closure.
                "retained_source_captures": 2,
                "retained_segment_readers": 0,
                "other_catalogued_versions": 0,
                "retained_result_copies": 0,
                "retained_provider_attempts": 0,
                "inventory_fingerprint": fingerprint,
            })
        );
    })
    .await;
}

#[cfg(all(unix, feature = "integration-test-support"))]
#[actix_web::test]
async fn operator_batch_review_matches_single_target_fingerprints_in_uuid_order() {
    use crate::services::deletion_recovery::{ArchiveCopyReview, status, tests::Fixture};

    with_overflow_backend(async |ctx| {
        let row = ctx.closed().await;
        let empty = ctx.closed().await.identity();
        ctx.publish(ctx.descriptor(&row, false, vec![]).await).await;
        let repository = Fixture::with_storage(pin_operator(ctx)).await;
        let review = async |targets| {
            let report = status(
                &repository.storage,
                &repository.directory,
                &repository.key,
                ArchiveCopyReview::from_targets(targets).unwrap(),
            )
            .await
            .unwrap();
            serde_json::to_value(report).unwrap()
        };
        let mut targets = [row.identity(), empty];
        targets.sort_by_key(|target| (target.resource(), target.version()));
        let [first, second] = targets;
        let batch = review(vec![second, first]).await;
        assert!(batch.get("archive_copy_inventory").is_none());
        let expected = [
            review(vec![first]).await["archive_copy_inventory"].clone(),
            review(vec![second]).await["archive_copy_inventory"].clone(),
        ];
        assert_eq!(batch["archive_copy_inventories"], json!(expected));
    })
    .await;
}

#[cfg(all(unix, feature = "integration-test-support"))]
#[derive(Clone, Copy)]
enum ArchiveReviewChange {
    SingleUnchanged,
    Reorder,
    DropHotOnlyVersion,
    ReplaceHotOnlyVersion,
    AddReader,
    UseHotCopyFingerprint,
}

#[cfg(all(unix, feature = "integration-test-support"))]
#[rstest]
#[case::single_unchanged(ArchiveReviewChange::SingleUnchanged)]
#[case::reordered_selection(ArchiveReviewChange::Reorder)]
#[case::dropped_hot_only_version(ArchiveReviewChange::DropHotOnlyVersion)]
#[case::different_hot_only_version(ArchiveReviewChange::ReplaceHotOnlyVersion)]
#[case::new_reader(ArchiveReviewChange::AddReader)]
#[case::single_copy_fingerprint(ArchiveReviewChange::UseHotCopyFingerprint)]
#[actix_web::test]
async fn operator_rewrite_review_matches_planning_before_provider_reads(
    #[case] change: ArchiveReviewChange,
) {
    use crate::services::deletion_recovery::{ArchiveCopyReview, status, tests::Fixture};

    with_overflow_backend(async |ctx| {
        let row = ctx.closed().await;
        let second = ctx.closed().await.identity();
        let third = ctx.closed().await.identity();
        ctx.publish(ctx.descriptor(&row, false, vec![]).await).await;
        let repository = Fixture::with_storage(pin_operator(ctx)).await;
        let review = async |targets| {
            status(&repository.storage, &repository.directory, &repository.key,
                ArchiveCopyReview::from_targets(targets).unwrap()).await.unwrap()
        };
        let original = if matches!(change, ArchiveReviewChange::UseHotCopyFingerprint | ArchiveReviewChange::SingleUnchanged) {
            vec![row.identity()]
        } else {
            vec![row.identity(), second]
        };
        let document = serde_json::to_value(review(original.clone()).await).unwrap();
        let token = if matches!(change, ArchiveReviewChange::UseHotCopyFingerprint) {
            &document["archive_copy_inventory"]["inventory_fingerprint"]
        } else {
            &document["archive_rewrite_fingerprint"]
        };
        let expected: ArchiveRewriteFingerprint = serde_json::from_value(token.clone()).unwrap();
        let selected = match change {
            ArchiveReviewChange::Reorder => vec![second, row.identity()],
            ArchiveReviewChange::DropHotOnlyVersion => vec![row.identity()],
            ArchiveReviewChange::ReplaceHotOnlyVersion => vec![row.identity(), third],
            ArchiveReviewChange::AddReader => {
                ctx.capture(HistoryArchivePoint::Exact { version: row.identity().version() }).await;
                original
            }
            ArchiveReviewChange::UseHotCopyFingerprint | ArchiveReviewChange::SingleUnchanged => original,
        };
        let confirmation = review(selected.clone()).await.confirm_archive_rewrite(&expected);
        let mut budget = ByteLimit::new(SEGMENT_BYTES).start();
        let plan = SegmentRewriteSelection::new(selected).unwrap()
            .admit_observed_archive_copies(&repository.storage, ctx.context.history_archive_readers(),
                ctx.permit.fence(), &expected, &mut budget).await;
        if matches!(change, ArchiveReviewChange::Reorder | ArchiveReviewChange::SingleUnchanged) {
            confirmation.unwrap();
            assert_eq!(plan.unwrap().locations().len(), 1);
            assert!(budget.used() > 0);
        } else {
            assert!(matches!(confirmation, Err(crate::errors::ApiError::Conflict(_))));
            assert!(matches!(plan, Err(crate::errors::ApiError::Conflict(message)) if message.contains("selected archive inventory changed")));
            assert_eq!(budget.used(), 0);
        }
    }).await;
}

#[cfg(all(unix, feature = "integration-test-support"))]
#[rstest]
#[case::whole_segment(2, false, SEGMENT_BYTES)]
#[case::mixed_segment(1, false, SEGMENT_BYTES)]
#[case::hot_only(1, true, 1)]
#[case::budget_exhausted(1, false, 1)]
#[actix_web::test]
async fn operator_verifies_recorded_archive_segments(
    #[case] selected: usize,
    #[case] hot_only: bool,
    #[case] budget: usize,
) {
    use crate::services::deletion_recovery::{
        ArchiveCopyReview, ArchiveErasureSelection, status, tests::Fixture,
    };

    with_overflow_backend(async |ctx| {
        let rows = [ctx.closed().await, ctx.closed().await];
        if !hot_only {
            publish_shared_segment(ctx, &rows).await;
        }
        let targets: Vec<_> = rows[..selected]
            .iter()
            .map(HistoryArchiveRow::identity)
            .collect();
        let repository = Fixture::with_storage(pin_operator(ctx)).await;
        let review = async |selection| {
            status(
                &repository.storage,
                &repository.directory,
                &repository.key,
                selection,
            )
            .await
        };
        let prior = review(ArchiveCopyReview::from_targets(targets.clone()).unwrap())
            .await
            .unwrap();
        let previous = serde_json::to_value(prior).unwrap();
        let verification = review(Some(ArchiveCopyReview::VerifySegments {
            declared_copies: Default::default(),
            selection: ArchiveErasureSelection::Exact(
                HistoryArchiveRewriteTargets::try_new(targets).unwrap(),
            ),
            expected: serde_json::from_value(previous["archive_rewrite_fingerprint"].clone())
                .unwrap(),
            max_read_bytes: budget.try_into().unwrap(),
            filesystems: Default::default(),
        }))
        .await;
        if !hot_only && budget == 1 {
            assert!(matches!(
                verification,
                Err(crate::errors::ApiError::PayloadTooLarge(_))
            ));
            return;
        }
        let current = serde_json::to_value(verification.unwrap()).unwrap();
        let mut observation = current.as_object().unwrap().clone();
        let counts = observation.remove("verified_archive_segments").unwrap();
        assert_eq!(serde_json::Value::Object(observation), previous);
        let stored = usize::from(!hot_only);
        assert_eq!(
            counts["whole_segments"],
            stored * usize::from(selected == 2)
        );
        assert_eq!(
            counts["mixed_segments"],
            stored * usize::from(selected == 1)
        );
        assert_eq!(counts["selected_frames"], stored * selected);
        assert_eq!(counts["surviving_frames"], stored * (rows.len() - selected));
        let bytes = counts["read_bytes"].as_u64().unwrap();
        assert!(bytes <= budget as u64);
        assert_eq!(bytes == 0, hot_only);
    })
    .await;
}

#[cfg(feature = "integration-test-support")]
#[actix_web::test]
async fn pin_observation_finds_prior_locations_across_principals() {
    with_overflow_backend(async |ctx| {
        let row = ctx.closed().await;
        let point = HistoryArchivePoint::Exact {
            version: row.identity().version(),
        };
        let first = ctx.descriptor(&row, false, vec![]).await;
        ctx.publish(first.clone()).await;
        ctx.capture(point.clone()).await;
        let second = ctx.descriptor(&row, false, vec![]).await;
        let catalog = ctx.publish(second.clone()).await;
        for _ in 0..2 {
            ctx.with_archive(ctx.storage.capture_history_archive(
                HistoryArchiveCaptureRequest::new(
                    PrincipalIdentity::generate(),
                    HistoryArchiveSelection::new(
                        StorageBackupHistorySection::CollectionHistory,
                        ctx.resource,
                        point.clone(),
                    ),
                    catalog.generation(),
                    Utc::now() + TimeDelta::hours(1),
                ),
                &ctx.archive_permit,
            ))
            .await
            .unwrap();
        }
        let current = ctx.descriptor(&row, false, vec![]).await;
        let catalog = ctx.publish(current.clone()).await;
        let pins = pin_operator(ctx)
            .history_archive_copy_history(row.identity(), ctx.permit.fence())
            .await
            .unwrap();
        assert_eq!(pins.target(), row.identity());
        assert_eq!(pins.fence(), ctx.permit.fence());
        assert_eq!(pins.catalog_generation(), catalog.generation());
        assert_eq!(pins.current_location(), Some(current.location()));
        assert_eq!(pins.locations().len(), 3);
        assert!(pins.locations().contains(current.location()));
        assert!(pins.locations().contains(first.location()));
        assert!(pins.locations().contains(second.location()));
    })
    .await;
}

#[cfg(feature = "integration-test-support")]
#[rstest]
#[case::different_physical_copy(true)]
#[case::same_physical_copy(false)]
#[actix_web::test]
async fn copy_history_accounts_for_an_uncaptured_catalog_replacement(#[case] relocate: bool) {
    with_overflow_backend(async |ctx| {
        let row = ctx.closed().await;
        let original = ctx.descriptor(&row, false, vec![]).await;
        ctx.publish(original.clone()).await;
        let replacement = if relocate {
            ctx.descriptor(&row, false, vec![]).await
        } else {
            original.clone()
        };
        let catalog = ctx.publish(replacement.clone()).await;
        let history = pin_operator(ctx)
            .history_archive_copy_history(row.identity(), ctx.permit.fence())
            .await
            .unwrap();
        assert_eq!(history.catalog_generation(), catalog.generation());
        assert_eq!(history.current_location(), Some(replacement.location()));
        assert!(history.locations().contains(original.location()));
        assert!(history.locations().contains(replacement.location()));
        assert_eq!(history.locations().len(), if relocate { 2 } else { 1 });
    })
    .await;
}

#[cfg(feature = "integration-test-support")]
#[actix_web::test]
async fn observed_archive_copy_set_matches_its_catalog_generation_during_publication() {
    with_overflow_backend(async |ctx| {
        let row = ctx.closed().await;
        let mut descriptors = Vec::new();
        for _ in 0..4 {
            descriptors.push(ctx.descriptor(&row, false, vec![]).await);
        }
        let operator = pin_operator(ctx);
        let observe = async || {
            let observed = operator
                .history_archive_copy_history(row.identity(), ctx.permit.fence())
                .await
                .unwrap();
            let generation = usize::try_from(observed.catalog_generation().value()).unwrap();
            let committed = &descriptors[..generation];
            assert_eq!(
                observed.current_location(),
                committed.last().map(HistoryArchiveDescriptor::location)
            );
            assert_eq!(observed.locations().len(), committed.len());
            for descriptor in committed {
                assert!(observed.locations().contains(descriptor.location()));
            }
            generation
        };
        assert_eq!(observe().await, 0);
        let publish = async {
            for descriptor in &descriptors {
                ctx.publish(descriptor.clone()).await;
            }
        };
        let read = async {
            for _ in 0..descriptors.len() * 2 {
                observe().await;
                tokio::task::yield_now().await;
            }
        };
        tokio::join!(publish, read);
        assert_eq!(observe().await, descriptors.len());
    })
    .await;
}

#[cfg(feature = "integration-test-support")]
#[rstest]
#[case::full_row(false)]
#[case::authorization_only(true)]
#[actix_web::test]
async fn erasure_review_tracks_uncatalogued_source_data_until_physical_reclamation(
    #[case] overflow: bool,
) {
    with_overflow_backend(async |ctx| {
        if overflow {
            ctx.storage
                .collection_store()
                .update_collection(
                    ctx.fixture.collection.id(),
                    StorageCollectionUpdate::new(
                        None,
                        Some("\n".repeat(HISTORY_ARCHIVE_ROW_BYTES / 2)),
                    ),
                    &EventContext::system(),
                )
                .await
                .unwrap()
                .into_value();
        }
        let now = Utc::now();
        let expiry = now + TimeDelta::seconds(2);
        let original = ctx
            .with_archive(ctx.storage.capture_history_archive(
                HistoryArchiveCaptureRequest::new(
                    ctx.principal,
                    HistoryArchiveSelection::new(
                        StorageBackupHistorySection::CollectionHistory,
                        ctx.resource,
                        HistoryArchivePoint::AsOf { at: now },
                    ),
                    HistoryArchiveCatalogGeneration::default(),
                    expiry,
                ),
                &ctx.archive_permit,
            ))
            .await
            .unwrap();
        assert_eq!(original.hot().is_none(), overflow);
        let target = original.authorization().unwrap().identity();
        let operator = pin_operator(ctx);
        let review = || operator.history_archive_copy_history(target, ctx.permit.fence());
        ctx.close().await;
        if let Ok(remaining) = (expiry - Utc::now()).to_std() {
            tokio::time::sleep(remaining).await;
        }
        let expired = review().await.unwrap();
        assert!(expired.locations().is_empty());
        assert_eq!(expired.retained_source_captures(), 1);
        // A new admission reclaims the expired input. Its own copy belongs to
        // the later version of the same collection.
        let next = ctx
            .capture(HistoryArchivePoint::AsOf { at: Utc::now() })
            .await;
        assert_ne!(next.hot().unwrap().identity(), target);
        let after = review().await.unwrap();
        assert_eq!(after.retained_source_captures(), 0);
        assert_ne!(
            after.inventory_fingerprint(),
            expired.inventory_fingerprint()
        );
        assert!(
            ctx.with_archive(ctx.storage.history_archive_capture(
                original.id(),
                ctx.principal,
                &ctx.archive_permit
            ))
            .await
            .unwrap()
            .is_none()
        );
    })
    .await;
}

#[cfg(feature = "integration-test-support")]
#[actix_web::test]
async fn expired_archive_pin_remains_visible_until_capture_storage_reclaims_it() {
    with_overflow_backend(async |ctx| {
        let row = ctx.closed().await;
        let descriptor = ctx.descriptor(&row, false, vec![]).await;
        let catalog = ctx.publish(descriptor.clone()).await;
        let expiry = Utc::now() + TimeDelta::seconds(2);
        let capture = ctx
            .with_archive(ctx.storage.capture_history_archive(
                HistoryArchiveCaptureRequest::new(
                    ctx.principal,
                    HistoryArchiveSelection::new(
                        StorageBackupHistorySection::CollectionHistory,
                        ctx.resource,
                        HistoryArchivePoint::Exact {
                            version: row.identity().version(),
                        },
                    ),
                    catalog.generation(),
                    expiry,
                ),
                &ctx.archive_permit,
            ))
            .await
            .unwrap();
        if let Ok(remaining) = (expiry - Utc::now()).to_std() {
            tokio::time::sleep(remaining).await;
        }
        assert_eq!(
            capture.coverage(Utc::now()),
            HistoryArchiveCoverageState::Expired
        );
        let pins = pin_operator(ctx)
            .history_archive_copy_history(row.identity(), ctx.permit.fence())
            .await
            .unwrap();
        assert_eq!(
            pins.locations(),
            std::slice::from_ref(descriptor.location())
        );
    })
    .await;
}

#[cfg(feature = "integration-test-support")]
#[actix_web::test]
async fn erasure_lookup_retains_relocated_copy_after_last_query_capture_is_reclaimed() {
    with_overflow_backend(async |ctx| {
        let row = ctx.closed().await;
        let point = HistoryArchivePoint::Exact {
            version: row.identity().version(),
        };
        let old = ctx.descriptor(&row, false, vec![]).await;
        let original = ctx.publish(old.clone()).await;
        let expiry = Utc::now() + TimeDelta::seconds(2);
        let query = ctx
            .with_archive(ctx.storage.capture_history_archive(
                HistoryArchiveCaptureRequest::new(
                    ctx.principal,
                    HistoryArchiveSelection::new(
                        StorageBackupHistorySection::CollectionHistory,
                        ctx.resource,
                        point.clone(),
                    ),
                    original.generation(),
                    expiry,
                ),
                &ctx.archive_permit,
            ))
            .await
            .unwrap();
        let replacement = ctx.descriptor(&row, false, vec![]).await;
        ctx.publish(replacement.clone()).await;
        if let Ok(remaining) = (expiry - Utc::now()).to_std() {
            tokio::time::sleep(remaining).await;
        }
        ctx.capture(point).await;
        let reclaimed = ctx
            .with_archive(ctx.storage.history_archive_capture(
                query.id(),
                ctx.principal,
                &ctx.archive_permit,
            ))
            .await
            .unwrap();
        assert!(
            reclaimed.is_none(),
            "the original query capture was not reclaimed"
        );
        let observation = pin_operator(ctx)
            .history_archive_copy_history(row.identity(), ctx.permit.fence())
            .await
            .unwrap();
        assert_eq!(observation.locations().len(), 2);
        assert!(observation.locations().contains(old.location()));
        assert!(observation.locations().contains(replacement.location()));
    })
    .await;
}

#[cfg(feature = "integration-test-support")]
#[actix_web::test]
async fn application_role_cannot_read_private_archive_pin_locations() {
    if !hubuum_storage_postgres::test_support::database_role_tests_enabled() {
        return;
    }
    let _guard = crate::test_support::RESTORE_TEST_LOCK.lock().await;
    let pool = crate::test_support::postgres_test_pool(
        &crate::test_support::archive_test_runtime_database_url(),
        2,
    );
    let runtime = StorageHandle::postgres(pool);
    let fence = runtime.read_application_control().await.unwrap().fence();
    let target =
        StorageRecordIdentity::new(ResourceIdentity::generate(), VersionIdentity::generate());
    assert!(
        runtime
            .history_archive_copy_history(target, fence)
            .await
            .is_err()
    );
}

#[cfg(feature = "integration-test-support")]
#[rstest]
#[case::another_resource(true)]
#[case::another_version(false)]
#[actix_web::test]
async fn archive_pin_observation_matches_both_identities(#[case] another_resource: bool) {
    with_overflow_backend(async |ctx| {
        let row = ctx.closed().await;
        let catalog = ctx.publish(ctx.descriptor(&row, false, vec![]).await).await;
        ctx.capture(HistoryArchivePoint::Exact {
            version: row.identity().version(),
        })
        .await;
        let target = if another_resource {
            StorageRecordIdentity::new(ResourceIdentity::generate(), row.identity().version())
        } else {
            row.identity().next_version()
        };
        let pins = pin_operator(ctx)
            .history_archive_copy_history(target, ctx.permit.fence())
            .await
            .unwrap();
        let generation = if another_resource {
            HistoryArchiveCatalogGeneration::default()
        } else {
            catalog.generation()
        };
        assert_eq!(pins.catalog_generation(), generation);
        assert!(pins.current_location().is_none());
        assert!(pins.locations().is_empty());
    })
    .await;
}

#[cfg(feature = "integration-test-support")]
#[rstest]
#[case::incarnation(true)]
#[case::revision(false)]
#[actix_web::test]
async fn stale_archive_pin_observation_fails_even_for_an_empty_result(#[case] changed_image: bool) {
    with_overflow_backend(async |ctx| {
        let current = ctx.permit.fence();
        let stale = if changed_image {
            ApplicationFence::new(uuid::Uuid::new_v4(), current.revision())
        } else {
            ApplicationFence::new(current.incarnation(), current.revision() + 1)
        }
        .unwrap();
        let target = StorageRecordIdentity::new(ctx.resource, VersionIdentity::generate());
        let error = pin_operator(ctx)
            .history_archive_copy_history(target, stale)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), StorageErrorKind::Conflict);
    })
    .await;
}

#[actix_web::test]
async fn rewrite_verifies_the_pinned_copy_and_the_relocated_catalog_copy() {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        TestContext::run(backend, async |ctx| {
            let row = ctx.closed().await;
            ctx.publish(ctx.descriptor(&row, false, vec![]).await).await;
            let pin = ctx
                .capture(HistoryArchivePoint::Exact {
                    version: row.identity().version(),
                })
                .await;
            let current = ctx.publish(ctx.descriptor(&row, false, vec![]).await).await;
            ctx.with_archive(async {
                let pin = ctx
                    .storage
                    .history_archive_capture(pin.id(), ctx.principal, &ctx.archive_permit)
                    .await
                    .unwrap()
                    .expect("original query pin");
                let prior = pin.archive().unwrap().location();
                let active = current.versions()[0].location();
                assert_ne!(prior, active);
                let store = ctx.storage.artifact_store();
                let mut budget = ByteLimit::new(SEGMENT_BYTES).start();
                let old = RetainedHistorySegment::open(store.as_ref(), prior, &mut budget)
                    .await
                    .unwrap();
                let new = RetainedHistorySegment::open(store.as_ref(), active, &mut budget)
                    .await
                    .unwrap();
                let selected = [row.identity()];
                let batch = SegmentRewriteSelection::new(selected).unwrap();
                let admitted = batch
                    .start_admission()
                    .include(&old, selected)
                    .unwrap()
                    .include(&new, selected)
                    .unwrap()
                    .finish()
                    .unwrap();
                for (segment, expected) in [(&old, prior), (&new, active)] {
                    let evidence = segment
                        .verify_fully_selected(
                            store.as_ref(),
                            admitted.for_source(segment).unwrap(),
                            &mut budget,
                        )
                        .await
                        .unwrap();
                    assert_eq!(evidence.source(), expected);
                }
            })
            .await;
        })
        .await;
    }
}

#[cfg(feature = "integration-test-support")]
#[rstest]
#[case::uncaptured(false)]
#[case::previously_captured(true)]
#[actix_web::test]
async fn rewrite_verifies_displaced_and_current_copies_without_a_query_id(
    #[case] capture_before_relocation: bool,
) {
    with_overflow_backend(async |ctx| {
        let row = ctx.closed().await;
        let selected = [row.identity()];
        let original = ctx.descriptor(&row, false, vec![]).await;
        ctx.publish(original.clone()).await;
        if capture_before_relocation {
            ctx.capture(HistoryArchivePoint::Exact {
                version: row.identity().version(),
            })
            .await;
        }
        let replacement = ctx.descriptor(&row, false, vec![]).await;
        let published = ctx.publish(replacement.clone()).await;

        let store = ctx.storage.artifact_store();
        let mut budget = ByteLimit::new(SEGMENT_BYTES).start();
        let batch = SegmentRewriteSelection::new(selected).unwrap();
        let plan = batch
            .admit_observed_archive_copies(
                &pin_operator(ctx),
                ctx.context.history_archive_readers(),
                ctx.permit.fence(),
                &rewrite_review(&pin_operator(ctx), ctx.permit.fence(), selected).await,
                &mut budget,
            )
            .await
            .unwrap();
        assert_eq!(plan.fence(), ctx.permit.fence());
        assert_eq!(
            plan.catalogs().get(&ctx.resource),
            Some(&published.generation())
        );
        assert_eq!(plan.locations().len(), 2);
        assert!(
            plan.locations().contains(original.location())
                && plan.locations().contains(replacement.location())
        );
        for location in plan.locations() {
            let segment = RetainedHistorySegment::open(store.as_ref(), location, &mut budget)
                .await
                .unwrap();
            let evidence = segment
                .verify_fully_selected(
                    store.as_ref(),
                    plan.for_source(&segment).unwrap(),
                    &mut budget,
                )
                .await
                .unwrap();
            assert_eq!(evidence.source(), location);
        }
    })
    .await;
}

#[cfg(feature = "integration-test-support")]
async fn publish_shared_segment(
    ctx: &TestContext,
    rows: &[HistoryArchiveRow],
) -> (ArtifactReference, HistoryArchiveCatalogGeneration) {
    let store = ctx.storage.artifact_store();
    let destination =
        Destination::new(DestinationId::generate(), prefix("shared_rewrite")).unwrap();
    publish_shared_segment_to(ctx, rows, store.as_ref(), &destination).await
}

#[cfg(feature = "integration-test-support")]
async fn publish_shared_segment_to(
    ctx: &TestContext,
    rows: &[HistoryArchiveRow],
    store: &dyn hubuum_artifacts::ArtifactStore,
    destination: &Destination,
) -> (ArtifactReference, HistoryArchiveCatalogGeneration) {
    let scope = SegmentScope::new(StorageBackupHistorySection::CollectionHistory, ctx.resource);
    let records: Vec<_> = rows
        .iter()
        .map(|row| {
            SegmentRecord::new(
                scope.clone(),
                VersionInterval::new(
                    ctx.resource,
                    row.identity().version(),
                    row.valid_from(),
                    row.valid_to().unwrap(),
                )
                .unwrap(),
                row.payload().clone(),
            )
        })
        .collect();
    ctx.with_archive(async {
        store.register_destination(destination).await.unwrap();
        let segment = HistorySegment::stage(
            store,
            ArtifactIdentity::new(destination.id()),
            scope,
            records,
        )
        .await
        .unwrap();
        let reference = store.publish(segment.proof()).await.unwrap();
        let mut generation = ctx
            .storage
            .history_archive_catalog(ctx.resource, &ctx.archive_permit)
            .await
            .unwrap()
            .generation();
        let mut batch = Vec::new();
        let mut budget = hubuum_storage_core::HistoryArchivePublicationBudget::default();
        for row in rows {
            let descriptor = HistoryArchiveDescriptor::new(
                row,
                vec![],
                segment.format_version(),
                reference.clone(),
            )
            .unwrap();
            if !budget.try_include(&descriptor, row).unwrap() {
                generation = ctx
                    .storage
                    .publish_history_archive(
                        generation,
                        std::mem::take(&mut batch),
                        &ctx.archive_permit,
                    )
                    .await
                    .unwrap()
                    .generation();
                budget = hubuum_storage_core::HistoryArchivePublicationBudget::default();
                assert!(budget.try_include(&descriptor, row).unwrap());
            }
            batch.push(descriptor);
        }
        generation = ctx
            .storage
            .publish_history_archive(generation, batch, &ctx.archive_permit)
            .await
            .unwrap()
            .generation();
        (reference, generation)
    })
    .await
}

#[cfg(feature = "integration-test-support")]
#[rstest]
#[case::current_source(false, false)]
#[case::displaced_source(true, false)]
#[case::unrelated_reader(false, true)]
#[actix_web::test]
async fn erasure_review_accounts_for_other_versions_reading_a_shared_segment(
    #[case] relocate_target: bool,
    #[case] relocate_reader: bool,
) {
    with_overflow_backend(async |ctx| {
        let rows = [ctx.closed().await, ctx.closed().await];
        let (_, mut generation) = publish_shared_segment(ctx, &rows).await;
        if relocate_target || relocate_reader {
            let row = if relocate_reader { &rows[1] } else { &rows[0] };
            generation = ctx
                .publish(ctx.descriptor(row, false, vec![]).await)
                .await
                .generation();
        }
        let target = rows[0].identity();
        let operator = pin_operator(ctx);
        let review = || operator.history_archive_copy_history(target, ctx.permit.fence());
        let before = review().await.unwrap();
        assert_eq!(before.retained_segment_readers(), 0);
        let expiry = Utc::now() + TimeDelta::seconds(2);
        let capture = ctx
            .with_archive(ctx.storage.capture_history_archive(
                HistoryArchiveCaptureRequest::new(
                    ctx.principal,
                    HistoryArchiveSelection::new(
                        StorageBackupHistorySection::CollectionHistory,
                        ctx.resource,
                        HistoryArchivePoint::Exact {
                            version: rows[1].identity().version(),
                        },
                    ),
                    generation,
                    expiry,
                ),
                &ctx.archive_permit,
            ))
            .await
            .unwrap();
        assert_eq!(capture.archive().unwrap().identity(), rows[1].identity());
        if let Ok(wait) = (expiry - Utc::now()).to_std() {
            tokio::time::sleep(wait).await;
        }
        let retained = review().await.unwrap();
        assert_eq!(
            retained.retained_source_captures(),
            before.retained_source_captures()
        );
        assert_eq!(
            retained.retained_segment_readers(),
            usize::from(!relocate_reader)
        );
        assert_eq!(
            before.inventory_fingerprint() == retained.inventory_fingerprint(),
            relocate_reader
        );
        ctx.capture(HistoryArchivePoint::AsOf { at: Utc::now() })
            .await;
        assert_eq!(
            review().await.unwrap().inventory_fingerprint(),
            before.inventory_fingerprint()
        );
    })
    .await;
}

#[cfg(feature = "integration-test-support")]
#[rstest]
#[case::shared_segment(false)]
#[case::shared_segment_and_hot_only_version(true)]
#[actix_web::test]
async fn observed_rewrite_admits_shared_segments_once(#[case] include_hot_only: bool) {
    with_overflow_backend(async |ctx| {
        let rows = [ctx.closed().await, ctx.closed().await];
        let mut selected: Vec<_> = rows.iter().map(HistoryArchiveRow::identity).collect();
        if include_hot_only {
            selected.push(ctx.closed().await.identity());
        }
        let (reference, generation) = publish_shared_segment(ctx, &rows).await;
        let store = ctx.storage.artifact_store();
        let mut budget = ByteLimit::new(SEGMENT_BYTES).start();
        let plan = SegmentRewriteSelection::new(selected.iter().copied())
            .unwrap()
            .admit_observed_archive_copies(
                &pin_operator(ctx),
                ctx.context.history_archive_readers(),
                ctx.permit.fence(),
                &rewrite_review(&pin_operator(ctx), ctx.permit.fence(), selected).await,
                &mut budget,
            )
            .await
            .unwrap();
        assert_eq!(plan.locations(), std::slice::from_ref(&reference));
        assert_eq!(plan.catalogs().get(&ctx.resource), Some(&generation));
        let segment = RetainedHistorySegment::open(store.as_ref(), &reference, &mut budget)
            .await
            .unwrap();
        let verified = segment
            .verify_fully_selected(
                store.as_ref(),
                plan.for_source(&segment).unwrap(),
                &mut budget,
            )
            .await
            .unwrap();
        assert_eq!(verified.source(), &reference);
    })
    .await;
}

#[rstest]
#[case::missing(0, HistoryArchiveCoverageState::Unavailable)]
#[case::corrupt(1, HistoryArchiveCoverageState::Corrupt)]
#[case::dependencies(2, HistoryArchiveCoverageState::DependencyIncomplete)]
#[case::unknown_format(3, HistoryArchiveCoverageState::Unsupported)]
#[case::mislabeled_format(4, HistoryArchiveCoverageState::Corrupt)]
#[actix_web::test]
async fn incomplete_archives_never_claim_complete(
    #[case] kind: u8,
    #[case] expected: HistoryArchiveCoverageState,
) {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        TestContext::run(backend, async |ctx| {
            let row = ctx.closed().await;
            let descriptor = match kind {
                0 => HistoryArchiveDescriptor::new(
                    &row,
                    vec![],
                    1,
                    ArtifactReference::from_catalog(
                        ArtifactIdentity::new(DestinationId::generate()),
                        [1; 32],
                    ),
                )
                .unwrap(),
                1 => ctx.descriptor(&row, true, vec![]).await,
                2 => {
                    ctx.descriptor(&row, false, vec![VersionIdentity::generate()])
                        .await
                }
                _ => {
                    let descriptor = ctx.descriptor(&row, false, vec![]).await;
                    HistoryArchiveDescriptor::new(
                        &row,
                        vec![],
                        if kind == 3 { u16::MAX } else { 1 },
                        descriptor.location().clone(),
                    )
                    .unwrap()
                }
            };
            ctx.publish(descriptor).await;
            let query = ctx
                .query(HistoryArchivePoint::Exact {
                    version: row.identity().version(),
                })
                .await;
            let result = query
                .execute(&ctx.context, &ctx.subject, None)
                .await
                .unwrap();
            let view = result
                .access(&ctx.context, &ctx.subject, None)
                .await
                .unwrap();
            assert_eq!(view.coverage(), expected);
            assert!(view.row().is_none());
        })
        .await;
    }
}

#[rstest]
#[case::complete_empty(true, HistoryArchiveCoverageState::Complete)]
#[case::unknown_version(false, HistoryArchiveCoverageState::Unavailable)]
#[actix_web::test]
async fn empty_coverage_is_distinct_from_missing_history(
    #[case] before: bool,
    #[case] expected: HistoryArchiveCoverageState,
) {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        TestContext::run(backend, async |ctx| {
            let point = if before {
                HistoryArchivePoint::AsOf {
                    at: ctx.fixture.collection.created_at() - TimeDelta::seconds(1),
                }
            } else {
                HistoryArchivePoint::Exact {
                    version: VersionIdentity::generate(),
                }
            };
            let query = ctx.query(point).await;
            let result = query
                .execute(&ctx.context, &ctx.subject, None)
                .await
                .unwrap();
            let view = result
                .access(&ctx.context, &ctx.subject, None)
                .await
                .unwrap();
            assert_eq!(view.coverage(), expected);
            assert!(view.row().is_none());
        })
        .await;
    }
}

#[rstest]
#[case::first_publication(false)]
#[case::replacement(true)]
#[actix_web::test]
async fn conflicting_destinations_leave_the_archive_catalog_unchanged(#[case] existing: bool) {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        TestContext::run(backend, async |ctx| {
            let row = ctx.closed().await;
            let first = ctx.descriptor(&row, false, vec![]).await;
            let second = ctx.descriptor(&row, false, vec![]).await;
            let before = if existing {
                ctx.publish(first.clone()).await
            } else {
                HistoryArchiveCatalog::empty(ctx.resource)
            };
            let error = ctx
                .with_archive(ctx.storage.publish_history_archive(
                    before.generation(),
                    vec![second, first],
                    &ctx.archive_permit,
                ))
                .await
                .unwrap_err();
            assert_eq!(error.kind(), StorageErrorKind::InvalidInput);
            let after = ctx
                .with_archive(
                    ctx.storage
                        .history_archive_catalog(ctx.resource, &ctx.archive_permit),
                )
                .await
                .unwrap();
            assert_eq!(after, before);
        })
        .await;
    }
}

#[actix_web::test]
async fn generation_race_has_one_catalog_winner() {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        TestContext::run(backend, async |ctx| {
            let row = ctx.closed().await;
            let descriptor = ctx.descriptor(&row, false, vec![]).await;
            let expected = HistoryArchiveCatalogGeneration::default();
            let (a, b) = tokio::join!(
                ctx.with_archive(ctx.storage.publish_history_archive(
                    expected,
                    vec![descriptor.clone()],
                    &ctx.archive_permit
                )),
                ctx.with_archive(ctx.storage.publish_history_archive(
                    expected,
                    vec![descriptor],
                    &ctx.archive_permit
                ))
            );
            assert_eq!(usize::from(a.is_ok()) + usize::from(b.is_ok()), 1);
        })
        .await;
    }
}

#[actix_web::test]
async fn changed_generation_rejects_capture_instead_of_refreshing() {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        TestContext::run(backend, async |ctx| {
            let row = ctx.closed().await;
            ctx.publish(ctx.descriptor(&row, false, vec![]).await).await;
            let result = ctx
                .with_archive(ctx.storage.capture_history_archive(
                    HistoryArchiveCaptureRequest::new(
                        ctx.principal,
                        HistoryArchiveSelection::new(
                            StorageBackupHistorySection::CollectionHistory,
                            ctx.resource,
                            HistoryArchivePoint::Exact {
                                version: row.identity().version(),
                            },
                        ),
                        HistoryArchiveCatalogGeneration::default(),
                        Utc::now() + TimeDelta::hours(1),
                    ),
                    &ctx.archive_permit,
                ))
                .await;
            assert_eq!(result.unwrap_err().kind(), StorageErrorKind::Conflict);
        })
        .await;
    }
}

#[rstest]
#[case::execution(false)]
#[case::result(true)]
#[actix_web::test]
async fn authorization_is_rechecked_without_exposing_payload(#[case] result_access: bool) {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        TestContext::run(backend, async |ctx| {
            let query = ctx
                .query(HistoryArchivePoint::AsOf { at: Utc::now() })
                .await;
            let denied_context = AppContext::new(
                storage_handle(&ctx.context),
                Arc::new(MockTreetopBackend::new()),
            );
            let denied = if result_access {
                let result = query
                    .execute(&ctx.context, &ctx.subject, None)
                    .await
                    .unwrap();
                result
                    .access(&denied_context, &ctx.subject, None)
                    .await
                    .is_err()
            } else {
                query
                    .execute(&denied_context, &ctx.subject, None)
                    .await
                    .is_err()
            };
            assert!(denied);
        })
        .await;
    }
}

#[actix_web::test]
async fn retiring_runtime_invalidates_an_existing_result() {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        TestContext::run(backend, async |ctx| {
            let query = ctx
                .query(HistoryArchivePoint::AsOf { at: Utc::now() })
                .await;
            let result = query
                .execute(&ctx.context, &ctx.subject, None)
                .await
                .unwrap();
            ctx.storage
                .unregister_runtime(ctx.registration.take().unwrap())
                .await
                .unwrap();
            assert!(
                result
                    .access(&ctx.context, &ctx.subject, None)
                    .await
                    .is_err()
            );
        })
        .await;
    }
}

#[actix_web::test]
async fn cumulative_read_reservations_do_not_reset_between_attempts() {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        TestContext::run(backend, async |ctx| {
            let capture = ctx
                .capture(HistoryArchivePoint::AsOf { at: Utc::now() })
                .await;
            ctx.with_archive(ctx.storage.reserve_history_archive_read(
                capture.id(),
                ctx.principal,
                HISTORY_ARCHIVE_READ_BYTES,
                &ctx.archive_permit,
            ))
            .await
            .unwrap();
            let rejected = ctx
                .with_archive(ctx.storage.reserve_history_archive_read(
                    capture.id(),
                    ctx.principal,
                    1,
                    &ctx.archive_permit,
                ))
                .await;
            assert_eq!(
                rejected.unwrap_err().kind(),
                StorageErrorKind::InputTooLarge
            );
        })
        .await;
    }
}

#[derive(Clone, Copy)]
enum ArchiveAccessStage {
    Admission,
    Execution,
    Result,
}

#[rstest]
#[case::admission(ArchiveAccessStage::Admission, 2)]
#[case::execution(ArchiveAccessStage::Execution, 3)]
#[case::result(ArchiveAccessStage::Result, 1)]
#[actix_web::test]
async fn runtime_retirement_during_authorization_rejects_archive_access(
    #[case] stage: ArchiveAccessStage,
    #[case] authorization_calls_to_skip: usize,
) {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        TestContext::run(backend, async |ctx| {
            let point = HistoryArchivePoint::AsOf { at: Utc::now() };
            let mut query = match stage {
                ArchiveAccessStage::Admission => None,
                _ => Some(ctx.query(point.clone()).await),
            };
            let result = match stage {
                ArchiveAccessStage::Result => Some(
                    query
                        .take()
                        .unwrap()
                        .execute(&ctx.context, &ctx.subject, None)
                        .await
                        .unwrap(),
                ),
                _ => None,
            };
            let policy = Arc::new(MockTreetopBackend::new());
            policy.add_rule(MockAllowRule {
                group_id: ctx.fixture.owned_group.as_ref().unwrap().id().id(),
                action: crate::models::Permissions::ReadCollection,
                resource_kind: ResourceKind::Collection,
                resource_id: None,
                attrs: ResourceFields {
                    collection_id: Some(ctx.fixture.collection.id().id()),
                    ..Default::default()
                },
            });
            let storage = ctx.storage.clone();
            let registration = ctx.registration.take().unwrap();
            let retired = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let observed = retired.clone();
            policy.set_authorization_hook_after_calls(
                authorization_calls_to_skip,
                move || async move {
                    storage.unregister_runtime(registration).await.unwrap();
                    observed.store(true, Ordering::SeqCst);
                },
            );
            let context = AppContext::new(storage_handle(&ctx.context), policy);
            let rejected = match stage {
                ArchiveAccessStage::Admission => HistoryArchiveQuery::capture(
                    &context,
                    &ctx.subject,
                    None,
                    HistoryArchiveRequest::collection(
                        ctx.fixture.collection.id(),
                        point,
                        Utc::now() + TimeDelta::hours(1),
                    ),
                )
                .await
                .is_err(),
                ArchiveAccessStage::Execution => query
                    .unwrap()
                    .execute(&context, &ctx.subject, None)
                    .await
                    .is_err(),
                ArchiveAccessStage::Result => result
                    .unwrap()
                    .access(&context, &ctx.subject, None)
                    .await
                    .is_err(),
            };
            assert!(
                retired.load(Ordering::SeqCst),
                "The final policy call must retire the runtime"
            );
            assert!(
                rejected,
                "Archive access must recheck its original runtime after policy work"
            );
        })
        .await;
    }
}

#[rstest]
#[case::no_owner(false)]
#[case::different_owner(true)]
#[actix_web::test]
async fn empty_catalog_and_pins_require_the_original_runtime(#[case] different: bool) {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        TestContext::run(backend, async |ctx| {
            let capture = ctx
                .capture(HistoryArchivePoint::AsOf { at: Utc::now() })
                .await;
            let registration = if different {
                Some(ctx.storage.register_runtime().await.unwrap())
            } else {
                None
            };
            let permit = StorageExecutionPermit::new(
                registration.as_ref().map(RuntimeRegistration::owner),
                ctx.permit.fence(),
            );
            let scope = ctx
                .archive_permit
                .execution_scope()
                .clone()
                .with_application_access(permit);
            let rejected = ctx
                .storage
                .run_in_scope(scope, async {
                    if different {
                        ctx.storage
                            .history_archive_capture(
                                capture.id(),
                                ctx.principal,
                                &ctx.archive_permit,
                            )
                            .await
                            .is_err()
                    } else {
                        ctx.storage
                            .history_archive_catalog(ctx.resource, &ctx.archive_permit)
                            .await
                            .is_err()
                    }
                })
                .await;
            if let Some(registration) = registration {
                ctx.storage.unregister_runtime(registration).await.unwrap();
            }
            assert!(rejected);
        })
        .await;
    }
}

#[actix_web::test]
async fn unsupported_family_is_not_complete_empty() {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        TestContext::run(backend, async |ctx| {
            let admitted = HistoryArchiveQuery::capture(
                &ctx.context,
                &ctx.subject,
                None,
                HistoryArchiveRequest::collection(
                    ctx.fixture.collection.id(),
                    HistoryArchivePoint::AsOf { at: Utc::now() },
                    Utc::now() + TimeDelta::hours(1),
                )
                .with_family(StorageBackupHistorySection::ObjectHistory),
            )
            .await
            .unwrap();
            let HistoryArchiveAdmission::Captured(query) = admitted else {
                panic!("bounded request")
            };
            let result = query
                .execute(&ctx.context, &ctx.subject, None)
                .await
                .unwrap();
            let view = result
                .access(&ctx.context, &ctx.subject, None)
                .await
                .unwrap();
            assert_eq!(view.coverage(), HistoryArchiveCoverageState::Unsupported);
            assert!(view.row().is_none());
        })
        .await;
    }
}

#[cfg(all(unix, feature = "integration-test-support"))]
#[rstest]
#[case::admission(1024, 1025, "API Request Admission")]
#[case::archive_route(8192, 4097, "Payload Too Large")]
#[actix_web::test]
async fn chunked_archive_query_reports_the_limit_that_stopped_input(
    #[case] input_limit: u64,
    #[case] body_size: usize,
    #[case] expected_error: &str,
) {
    use reqwest::{Client, StatusCode, header};

    let storage = StorageHandle::from_registered_backend(MemoryStorage::new());
    let current = storage.api_request_policy().await.unwrap();
    storage
        .replace_api_request_policy(StorageApiRequestPolicyUpdate::new(
            current.revision(),
            current
                .policy()
                .clone()
                .with_input_bytes(TaskByteLimit::new(input_limit).unwrap()),
        ))
        .await
        .unwrap();
    TestContext::run(storage, async |ctx| {
        let query = HistoryArchiveTaskQuery::new(
            ctx.fixture.collection.id(),
            HistoryArchivePoint::AsOf { at: Utc::now() },
        );
        let mut body = serde_json::to_vec(&query).unwrap();
        body.resize(body_size, b' ');
        let (origin, server) = http::listen(ctx.context.clone());
        let handle = server.handle();
        let server = actix_web::rt::spawn(server);
        let client = Client::builder()
            .no_proxy()
            .http1_only()
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap();
        // With a declared length, admission could reject before the JSON extractor runs.
        let request = client
            .post(format!("{origin}/api/v1/archive-queries"))
            .bearer_auth(&ctx.user.raw_token)
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::TRANSFER_ENCODING, "chunked")
            .body(body)
            .build()
            .unwrap();
        assert!(!request.headers().contains_key(header::CONTENT_LENGTH));
        let response = client.execute(request).await.unwrap();
        let status = response.status();
        let body: serde_json::Value = response.json().await.unwrap();
        handle.stop(true).await;
        server.await.unwrap().unwrap();
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{body}");
        assert_eq!(body["error"], expected_error);
        if expected_error == "API Request Admission" {
            assert_eq!(body["reason"], "api_capacity_input_bytes");
            assert_eq!(body["retryable"], false);
        } else {
            assert_eq!(body["message"], "Archive query exceeds 4096 bytes");
        }
    })
    .await;
}

#[cfg(feature = "integration-test-support")]
#[actix_web::test]
async fn capture_overflow_has_a_typed_bounded_admission_outcome() {
    with_overflow_backend(async |ctx| {
        ctx.storage
            .collection_store()
            .update_collection(
                ctx.fixture.collection.id(),
                StorageCollectionUpdate::new(
                    None,
                    Some("\n".repeat(HISTORY_ARCHIVE_ROW_BYTES / 2)),
                ),
                &EventContext::system(),
            )
            .await
            .unwrap()
            .into_value();
        let result = HistoryArchiveQuery::capture(
            &ctx.context,
            &ctx.subject,
            None,
            HistoryArchiveRequest::collection(
                ctx.fixture.collection.id(),
                HistoryArchivePoint::AsOf { at: Utc::now() },
                Utc::now() + TimeDelta::hours(1),
            ),
        )
        .await
        .unwrap();
        let HistoryArchiveAdmission::Captured(query) = result else {
            panic!("bounded metadata capture")
        };
        let result = query
            .execute(&ctx.context, &ctx.subject, None)
            .await
            .unwrap();
        let view = result
            .access(&ctx.context, &ctx.subject, None)
            .await
            .unwrap();
        assert_eq!(view.coverage(), HistoryArchiveCoverageState::BudgetLimited);
        assert!(view.row().is_none());
    })
    .await;
}

#[cfg(feature = "integration-test-support")]
#[actix_web::test]
async fn overflow_coverage_requires_historical_snapshot_authorization() {
    with_overflow_backend(async |ctx| {
        ctx.storage
            .collection_store()
            .update_collection(
                ctx.fixture.collection.id(),
                StorageCollectionUpdate::new(
                    None,
                    Some("\n".repeat(HISTORY_ARCHIVE_ROW_BYTES / 2)),
                ),
                &EventContext::system(),
            )
            .await
            .unwrap()
            .into_value();
        let identity = ctx
            .storage
            .resolve_logical_identity(StorageIdentityTarget::Resource {
                kind: StorageIdentityResourceKind::Collection,
                id: ctx.fixture.collection.id().into(),
            })
            .await
            .unwrap()
            .subject()
            .and_then(StorageIdentitySubject::record_identity)
            .unwrap();
        let name = prefix("visible_current_name");
        ctx.storage
            .collection_store()
            .update_collection(
                ctx.fixture.collection.id(),
                StorageCollectionUpdate::new(
                    Some(name.clone()),
                    Some("small current payload".into()),
                ),
                &EventContext::system(),
            )
            .await
            .unwrap()
            .into_value();
        let policy = Arc::new(MockTreetopBackend::new());
        policy.add_rule(MockAllowRule {
            group_id: ctx.fixture.owned_group.as_ref().unwrap().id().id(),
            action: crate::models::Permissions::ReadCollection,
            resource_kind: ResourceKind::Collection,
            resource_id: None,
            attrs: ResourceFields {
                collection_id: Some(ctx.fixture.collection.id().id()),
                name: Some(name),
                ..Default::default()
            },
        });
        let context = AppContext::new(storage_handle(&ctx.context), policy);
        let result = HistoryArchiveQuery::capture(
            &context,
            &ctx.subject,
            None,
            HistoryArchiveRequest::collection(
                ctx.fixture.collection.id(),
                HistoryArchivePoint::Exact {
                    version: identity.version(),
                },
                Utc::now() + TimeDelta::hours(1),
            ),
        )
        .await;
        assert!(result.is_err());
    })
    .await;
}

#[rstest]
#[case::duplicate_version(false)]
#[case::overlapping_intervals(true)]
#[actix_web::test]
async fn published_malformed_indexes_have_corrupt_coverage(#[case] overlap: bool) {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        TestContext::run(backend, async |ctx| {
            let row = ctx.closed().await;
            ctx.publish(ctx.malformed_descriptor(&row, overlap).await)
                .await;
            let query = ctx
                .query(HistoryArchivePoint::Exact {
                    version: row.identity().version(),
                })
                .await;
            let result = query
                .execute(&ctx.context, &ctx.subject, None)
                .await
                .unwrap();
            let view = result
                .access(&ctx.context, &ctx.subject, None)
                .await
                .unwrap();
            assert_eq!(view.coverage(), HistoryArchiveCoverageState::Corrupt);
            assert!(view.row().is_none());
        })
        .await;
    }
}

#[cfg(feature = "integration-test-support")]
#[rstest]
#[case::authorized(0)]
#[case::historical_denied(1)]
#[case::revoked_policy(2)]
#[case::retired_owner(3)]
#[case::timeline_authorized(4)]
#[case::timeline_historical_denied(5)]
#[case::timeline_lost_membership(6)]
#[case::timeline_renamed(7)]
#[actix_web::test]
async fn staging_exhaustion_requires_original_historical_authority(#[case] scenario: u8) {
    with_overflow_backend(async |ctx| {
        let identity = ctx
            .storage
            .resolve_logical_identity(StorageIdentityTarget::Resource {
                kind: StorageIdentityResourceKind::Collection,
                id: ctx.fixture.collection.id().into(),
            })
            .await
            .unwrap()
            .subject()
            .and_then(StorageIdentitySubject::record_identity)
            .unwrap();
        let start = Utc::now();
        let current_name = prefix("exhaustion_current");
        ctx.storage
            .collection_store()
            .update_collection(
                ctx.fixture.collection.id(),
                StorageCollectionUpdate::new(Some(current_name.clone()), None),
                &EventContext::system(),
            )
            .await
            .unwrap()
            .into_value();
        let selection = HistoryArchiveSelection::new(
            StorageBackupHistorySection::CollectionHistory,
            ctx.resource,
            HistoryArchivePoint::Exact {
                version: identity.version(),
            },
        );
        let available_until = Utc::now() + TimeDelta::hours(1);
        let request = HistoryArchiveCaptureRequest::new(
            ctx.principal,
            selection.clone(),
            HistoryArchiveCatalogGeneration::default(),
            available_until,
        );
        // Exhaust the actual fixed count budget, without a test-only lower limit.
        for _ in 0..HISTORY_ARCHIVE_MAX_CAPTURES {
            ctx.with_archive(
                ctx.storage
                    .capture_history_archive(request.clone(), &ctx.archive_permit),
            )
            .await
            .unwrap();
        }
        let error = ctx
            .with_archive(
                ctx.storage
                    .capture_history_archive(request.clone(), &ctx.archive_permit),
            )
            .await
            .unwrap_err();
        assert_eq!(error.kind(), StorageErrorKind::InputTooLarge);
        error
            .history_archive_budget_evidence()
            .expect("post-preparation evidence")
            .validate_request(&request, &ctx.permit, Utc::now())
            .unwrap();
        error
            .history_archive_budget_evidence()
            .unwrap()
            .validate_execution(&ctx.archive_permit)
            .unwrap();
        assert!(!format!("{error:?}").contains(ctx.fixture.collection.name()));

        let policy = Arc::new(MockTreetopBackend::new());
        policy.add_rule(MockAllowRule {
            group_id: ctx.fixture.owned_group.as_ref().unwrap().id().id(),
            action: crate::models::Permissions::ReadCollection,
            resource_kind: ResourceKind::Collection,
            resource_id: None,
            attrs: ResourceFields {
                collection_id: Some(ctx.fixture.collection.id().id()),
                name: matches!(scenario, 1 | 5).then_some(current_name),
                ..Default::default()
            },
        });
        let hook_ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
        if scenario == 2 {
            let changed = policy.clone();
            let observed = hook_ran.clone();
            policy.set_authorization_hook_after_calls(1, move || async move {
                changed.revoke_all_rules();
                observed.store(true, std::sync::atomic::Ordering::SeqCst);
            });
        } else if scenario == 3 {
            let storage = ctx.storage.clone();
            let registration = ctx.registration.take().unwrap();
            let observed = hook_ran.clone();
            policy.set_authorization_hook_after_calls(2, move || async move {
                storage.unregister_runtime(registration).await.unwrap();
                observed.store(true, std::sync::atomic::Ordering::SeqCst);
            });
        } else if matches!(scenario, 6 | 7) {
            let storage = ctx.storage.clone();
            let group = ctx.fixture.owned_group.as_ref().unwrap().id();
            let principal = ctx.user.principal_id;
            let collection = ctx.fixture.collection.id();
            let observed = hook_ran.clone();
            policy.set_authorization_hook_after_calls(2, move || async move {
                if scenario == 6 {
                    storage
                        .remove_group_member(principal, group, &EventContext::system())
                        .await
                        .unwrap()
                        .into_value();
                } else {
                    storage
                        .collection_store()
                        .update_collection(
                            collection,
                            StorageCollectionUpdate::new(
                                Some(prefix("changed_during_refusal")),
                                None,
                            ),
                            &EventContext::system(),
                        )
                        .await
                        .unwrap()
                        .into_value();
                }
                observed.store(true, std::sync::atomic::Ordering::SeqCst);
            });
        }
        let context = AppContext::new(storage_handle(&ctx.context), policy);
        if matches!(scenario, 4..=7) {
            use crate::services::archive::{HistoryArchiveTimeline, TimelinePredicate};
            let outcome = HistoryArchiveTimeline::capture(
                &context,
                &ctx.subject,
                None,
                ctx.fixture.collection.id(),
                HistoryArchiveCatalogWindow::new(ctx.resource, start, Utc::now()).unwrap(),
                TimelinePredicate::All,
                available_until,
            )
            .await;
            match scenario {
                4 => assert!(matches!(outcome, Err(ApiError::PayloadTooLarge(_)))),
                5 => assert!(matches!(outcome, Err(ApiError::Forbidden(_)))),
                _ => {
                    assert!(hook_ran.load(std::sync::atomic::Ordering::SeqCst));
                    assert!(matches!(outcome, Err(ApiError::NotFound(_))));
                }
            }
            return;
        }
        let outcome = HistoryArchiveQuery::capture(
            &context,
            &ctx.subject,
            None,
            HistoryArchiveRequest::collection(
                ctx.fixture.collection.id(),
                selection.point().clone(),
                available_until,
            ),
        )
        .await;
        match scenario {
            0 => assert!(matches!(
                outcome,
                Ok(HistoryArchiveAdmission::BudgetLimited(_))
            )),
            1 | 2 => assert!(matches!(outcome, Err(ApiError::Forbidden(_)))),
            3 => assert!(outcome.is_err()),
            _ => unreachable!(),
        }
        if scenario >= 2 {
            assert!(hook_ran.load(std::sync::atomic::Ordering::SeqCst));
        }
    })
    .await;
}

mod supervision;

#[cfg(feature = "integration-test-support")]
mod allocation;

#[cfg(all(unix, feature = "integration-test-support"))]
mod claim_crash;

#[cfg(all(unix, feature = "integration-test-support"))]
mod memory;

#[cfg(all(unix, feature = "integration-test-support"))]
mod http;

#[cfg(feature = "integration-test-support")]
mod preview_sink;
#[cfg(feature = "integration-test-support")]
mod retrieval;
#[cfg(feature = "integration-test-support")]
mod task;

#[cfg(feature = "integration-test-support")]
mod read_traffic;

#[cfg(unix)]
mod filesystem;

#[cfg(all(unix, feature = "integration-test-support"))]
mod catalog_erasure;
