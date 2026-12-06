use super::*;
use crate::services::archive::ClaimedFilesystemHistory;
use hubuum_artifacts::{ArtifactStore, FilesystemArtifactStore};
use std::{fs, os::unix::fs::DirBuilderExt, path::PathBuf};

#[cfg(feature = "integration-test-support")]
mod timeline;
#[cfg(feature = "integration-test-support")]
mod warm_migration;

pub(super) struct ArchiveRoot(pub(super) PathBuf);

impl ArchiveRoot {
    pub(super) fn create() -> Self {
        let path = std::env::temp_dir()
            .canonicalize()
            .unwrap()
            .join(prefix("archive-reader"));
        fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
        Self(path)
    }
}
impl Drop for ArchiveRoot {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn binding(
    destination: &Destination,
    root: &ArchiveRoot,
) -> crate::config::artifacts::HistoryArchiveFilesystem {
    format!("{}={}", String::from(destination.id()), root.0.display())
        .parse()
        .unwrap()
}

async fn configure(
    ctx: &mut TestContext,
    root: &ArchiveRoot,
    destination: &Destination,
) -> FilesystemArtifactStore {
    let store = FilesystemArtifactStore::open(&root.0).await.unwrap();
    store.register_destination(destination).await.unwrap();
    let config = binding(destination, root);
    ctx.context = ctx
        .context
        .clone()
        .with_history_archive_filesystems(Some(&config), &[])
        .await
        .unwrap();
    store
}

#[cfg(feature = "integration-test-support")]
#[rstest::rstest]
#[case::original_source("source", reqwest::StatusCode::OK)]
#[case::unregistered_source("missing", reqwest::StatusCode::NOT_FOUND)]
#[case::inactive_replacement("inactive", reqwest::StatusCode::CONFLICT)]
#[case::identical_destinations("equal", reqwest::StatusCode::BAD_REQUEST)]
#[case::unprivileged("denied", reqwest::StatusCode::FORBIDDEN)]
#[actix_web::test]
async fn warm_migration_review_uses_the_current_replica_assignment(
    #[case] scenario: &str,
    #[case] expected: reqwest::StatusCode,
) {
    with_overflow_backend(async |ctx| {
        let source = Destination::new(DestinationId::generate(), "private-draining-fs").unwrap();
        let replacement =
            Destination::new(DestinationId::generate(), "private-writable-fs").unwrap();
        let source_root = ArchiveRoot::create();
        let replacement_root = ArchiveRoot::create();
        let store = configure(ctx, &source_root, &source).await;
        let row = ctx.closed().await;
        let (_, generation) =
            publish_shared_segment_to(ctx, std::slice::from_ref(&row), &store, &source).await;
        let writable = FilesystemArtifactStore::open(&replacement_root.0)
            .await
            .unwrap();
        writable.register_destination(&replacement).await.unwrap();
        let policy = Arc::new(MockTreetopBackend::new());
        if scenario != "denied" {
            policy.add_admin_rule(ctx.fixture.owned_group.as_ref().unwrap().id().id());
        }
        let context = AppContext::new(storage_handle(&ctx.context), policy)
            .with_history_archive_filesystems(
                Some(&binding(&replacement, &replacement_root)),
                &[binding(&source, &source_root)],
            )
            .await
            .unwrap();
        let (origin, server) = super::http::listen(context);
        let handle = server.handle();
        let server = actix_web::rt::spawn(server);
        let (from, to) = match scenario {
            "missing" => (DestinationId::generate(), replacement.id()),
            "inactive" => (replacement.id(), source.id()),
            "equal" => (source.id(), source.id()),
            _ => (source.id(), replacement.id()),
        };
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(std::time::Duration::from_secs(20))
            .build()
            .unwrap();
        let from_time = row.valid_from() - TimeDelta::seconds(1);
        let until_time = row.valid_to().unwrap() + TimeDelta::seconds(1);
        let window = json!({
            "resource": ctx.resource,
            "from": from_time,
            "until": until_time
        });
        let response = client
            .post(format!(
                "{origin}/api/v1/admin/history-lifecycle/warm-migration-preview"
            ))
            .bearer_auth(&ctx.user.raw_token)
            .json(&json!({"source": from, "replacement": to, "window": window}))
            .send()
            .await
            .unwrap();
        let status = response.status();
        let body: serde_json::Value = response.json().await.unwrap();
        handle.stop(true).await;
        server.await.unwrap().unwrap();
        assert_eq!(status, expected, "{body}");
        if status.is_success() {
            assert_eq!(body["catalog_generation"], json!(generation));
            let member = json!({
                "identity": row.identity(),
                "valid_from": row.valid_from(),
                "valid_to": row.valid_to().unwrap(),
                "location": "source"
            });
            assert_eq!(body["members"], json!([member]));
            assert_eq!(
                body["catalog_intervals"],
                json!({"state":"non_overlapping","gaps":[
                    {"from":from_time,"until":row.valid_from()},
                    {"from":row.valid_to().unwrap(),"until":until_time}
                ]})
            );
            let wire = body.to_string();
            assert!(!wire.contains("private-draining-fs"));
            assert!(!wire.contains(source_root.0.to_str().unwrap()));
        }
    })
    .await;
}

#[actix_web::test]
async fn migration_workers_rotate_through_registered_sources() {
    let backend = StorageHandle::memory();
    let context = AppContext::new(backend, Arc::new(MockTreetopBackend::new()));
    let mut roots = Vec::new();
    let mut registrations = Vec::new();
    let ids = [1, 2, 3].map(|n| DestinationId::from_bytes([n; 16]).unwrap());
    for id in ids {
        let root = ArchiveRoot::create();
        let destination = Destination::new(id, "migration-worker").unwrap();
        let store = FilesystemArtifactStore::open(&root.0).await.unwrap();
        store.register_destination(&destination).await.unwrap();
        registrations.push(binding(&destination, &root));
        roots.push(root);
    }
    let context = context
        .with_history_archive_filesystems(
            Some(&registrations[1]),
            &[registrations[2].clone(), registrations[0].clone()],
        )
        .await
        .unwrap();
    let second_worker = context.clone();
    let polls = [&context, &second_worker, &context, &second_worker]
        .map(|worker| worker.history_archive_readers().next_migration_source());
    assert_eq!(
        polls,
        [Some(ids[0]), Some(ids[2]), Some(ids[0]), Some(ids[2])]
    );
}

#[actix_web::test]
async fn warm_filesystem_discovery_pages_only_registered_ids_and_roles() {
    use crate::permissions::LocalPermissionBackend;
    use actix_web::{App, http, test, web};

    let backend = StorageHandle::memory();
    let user = create_backend_user(&backend, &prefix("filesystem_discovery_admin")).await;
    let _ = backend
        .add_group_member(user.principal_id, group_id(1), &EventContext::system())
        .await
        .unwrap();
    let context = AppContext::new(
        backend.clone(),
        Arc::new(LocalPermissionBackend::new(backend, "admin".to_owned())),
    );
    let roots = [ArchiveRoot::create(), ArchiveRoot::create()];
    let ids = [
        DestinationId::from_bytes([1; 16]).unwrap(),
        DestinationId::from_bytes([2; 16]).unwrap(),
    ];
    let mut bindings = Vec::new();
    for (id, root) in ids.into_iter().zip(&roots) {
        let store = FilesystemArtifactStore::open(&root.0).await.unwrap();
        store
            .register_destination(&Destination::new(id, "private-provider-label").unwrap())
            .await
            .unwrap();
        bindings.push(
            format!("{}={}", String::from(id), root.0.display())
                .parse()
                .unwrap(),
        );
    }
    let context = context
        .with_history_archive_filesystems(Some(&bindings[1]), &bindings[..1])
        .await
        .unwrap();
    let app = test::init_service(
        App::new()
            .app_data(web::Data::new(context))
            .configure(crate::api::config),
    )
    .await;
    let lookup = async |query: &str| {
        let response = test::TestRequest::get()
            .uri(&format!(
                "/api/v1/admin/history-lifecycle/warm-filesystems?{query}"
            ))
            .insert_header((
                http::header::AUTHORIZATION,
                format!("Bearer {}", user.raw_token),
            ))
            .send_request(&app)
            .await;
        assert_eq!(response.status(), http::StatusCode::OK);
        assert_eq!(
            response.headers().get(http::header::CACHE_CONTROL).unwrap(),
            "no-store"
        );
        test::read_body_json::<serde_json::Value, _>(response).await
    };
    let first = lookup("limit=1").await;
    assert_eq!(
        first,
        serde_json::json!({"destinations":[{"destination":ids[0],"role":"read_only"}],"next_after":ids[0]})
    );
    let after = first["next_after"].as_str().unwrap();
    assert_eq!(
        lookup(&format!("limit=1&after={after}")).await,
        serde_json::json!({"destinations":[{"destination":ids[1],"role":"active"}]})
    );
}

#[cfg(feature = "integration-test-support")]
#[rstest]
#[case::active(false)]
#[case::draining(true)]
#[actix_web::test]
async fn operator_verifies_recorded_archive_segments_on_registered_filesystem(
    #[case] draining: bool,
) {
    use crate::config::artifacts::HistoryArchiveFilesystems;
    use crate::services::deletion_recovery::{
        ArchiveCopyReview, ArchiveErasureSelection, status, tests::Fixture,
    };

    with_overflow_backend(async |ctx| {
        let rows = [ctx.closed().await, ctx.closed().await];
        let root = ArchiveRoot::create();
        let destination =
            Destination::new(DestinationId::generate(), prefix("physical-review")).unwrap();
        let store = configure(ctx, &root, &destination).await;
        publish_shared_segment_to(ctx, &rows, &store, &destination).await;
        let repository = Fixture::with_storage(pin_operator(ctx)).await;
        let review = async |selection| {
            status(
                &repository.storage,
                &repository.directory,
                &repository.key,
                Some(selection),
            )
            .await
        };
        let config = format!("{}={}", String::from(destination.id()), root.0.display()).parse().unwrap();
        let physical = review(ArchiveCopyReview::Destination {
            destination: destination.id(),
            filesystems: if draining {
                HistoryArchiveFilesystems { active: None, readers: vec![config] }
            } else {
                HistoryArchiveFilesystems { active: Some(config), readers: vec![] }
            }
        }).await.unwrap();
        let physical = serde_json::to_value(physical).unwrap();
        assert_eq!(physical["archive_destination_filesystem"], json!({
            "state":"examined", "active_writer_here":!draining,
            "entries":{"staging":0,"sealed":0,"published":1,"pending_cleanup":0,"tombstones":0,"attempt_indexes":1,"version_indexes":1}
        }));
        let prior = review(ArchiveCopyReview::Single(rows[0].identity()))
            .await
            .unwrap();
        let expected = serde_json::to_value(prior).unwrap()["archive_rewrite_fingerprint"].clone();
        let config = format!("{}={}", String::from(destination.id()), root.0.display())
            .parse()
            .unwrap();
        let report = review(ArchiveCopyReview::VerifySegments {
            declared_copies: Default::default(),
            selection: ArchiveErasureSelection::Exact(
                HistoryArchiveRewriteTargets::try_new([rows[0].identity()]).unwrap(),
            ),
            expected: serde_json::from_value(expected).unwrap(),
            max_read_bytes: SEGMENT_BYTES.try_into().unwrap(),
            filesystems: if draining {
                HistoryArchiveFilesystems {
                    active: None,
                    readers: vec![config],
                }
            } else {
                HistoryArchiveFilesystems {
                    active: Some(config),
                    readers: vec![],
                }
            },
        })
        .await
        .unwrap();
        let value = serde_json::to_value(report).unwrap();
        assert_eq!(value["verified_archive_segments"]["mixed_segments"], 1);
        assert_eq!(value["verified_archive_segments"]["surviving_frames"], 1);
    })
    .await;
}

async fn stage(
    store: &dyn ArtifactStore,
    identity: ArtifactIdentity,
    row: &HistoryArchiveRow,
    resource: ResourceIdentity,
) -> HistorySegment {
    let scope = SegmentScope::new(StorageBackupHistorySection::CollectionHistory, resource);
    let interval = VersionInterval::new(
        resource,
        row.identity().version(),
        row.valid_from(),
        row.valid_to().unwrap(),
    )
    .unwrap();
    let record = SegmentRecord::new(scope.clone(), interval, row.payload().clone());
    HistorySegment::stage(store, identity, scope, vec![record])
        .await
        .unwrap()
}

#[rstest]
#[case::exact(false)]
#[case::as_of(true)]
#[actix_web::test]
async fn filesystem_archive_reads_published_history(
    #[case] as_of: bool,
    #[values(false, true)] cutover: bool,
) {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        TestContext::run(backend, async |ctx| {
            let row = ctx.closed().await;
            let root = ArchiveRoot::create();
            let destination = Destination::new(DestinationId::generate(), prefix("warm")).unwrap();
            let store = configure(ctx, &root, &destination).await;
            let segment = stage(
                &store,
                ArtifactIdentity::new(destination.id()),
                &row,
                ctx.resource,
            )
            .await;
            let reference = store.publish(segment.proof()).await.unwrap();
            ctx.publish(
                HistoryArchiveDescriptor::new(&row, vec![], segment.format_version(), reference)
                    .unwrap(),
            )
            .await;
            let point = if as_of {
                HistoryArchivePoint::AsOf {
                    at: row.valid_from(),
                }
            } else {
                HistoryArchivePoint::Exact {
                    version: row.identity().version(),
                }
            };
            let captured = ctx.query(point).await;
            let replacement_root = ArchiveRoot::create();
            if cutover {
                let replacement =
                    Destination::new(DestinationId::generate(), prefix("replacement")).unwrap();
                let store = FilesystemArtifactStore::open(&replacement_root.0)
                    .await
                    .unwrap();
                store.register_destination(&replacement).await.unwrap();
                let active = format!(
                    "{}={}",
                    String::from(replacement.id()),
                    replacement_root.0.display()
                )
                .parse()
                .unwrap();
                let original = format!("{}={}", String::from(destination.id()), root.0.display())
                    .parse()
                    .unwrap();
                ctx.context = ctx
                    .context
                    .clone()
                    .with_history_archive_filesystems(Some(&active), &[original])
                    .await
                    .unwrap();
                assert_eq!(
                    ctx.context
                        .history_archive_readers()
                        .filesystem_destination(),
                    Some(replacement.id())
                );
            }
            let result = captured
                .execute(&ctx.context, &ctx.subject, None)
                .await
                .unwrap();
            let view = result
                .access(&ctx.context, &ctx.subject, None)
                .await
                .unwrap();
            assert_eq!(view.coverage(), HistoryArchiveCoverageState::Complete);
            assert_eq!(view.row(), Some(&row));
            assert!(view.charged_read_bytes() > 0);
        })
        .await;
    }
}

async fn sealed_with_primary_twin(
    ctx: &TestContext,
    destination: &Destination,
    store: &FilesystemArtifactStore,
    row: &HistoryArchiveRow,
) -> HistoryArchiveDescriptor {
    let identity = ArtifactIdentity::new(destination.id());
    let sealed = stage(store, identity.clone(), row, ctx.resource).await;
    let reference = ctx
        .with_archive(async {
            let primary = ctx.storage.artifact_store();
            primary.register_destination(destination).await.unwrap();
            let copy = stage(primary.as_ref(), identity, row, ctx.resource).await;
            primary.publish(copy.proof()).await.unwrap()
        })
        .await;
    assert_eq!(
        *reference.manifest_digest(),
        sealed.proof().manifest().manifest_digest()
    );
    HistoryArchiveDescriptor::new(row, vec![], sealed.format_version(), reference).unwrap()
}

#[actix_web::test]
async fn filesystem_archive_sealed_history_is_unavailable_even_with_a_published_primary_copy() {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        TestContext::run(backend, async |ctx| {
            let row = ctx.closed().await;
            let root = ArchiveRoot::create();
            let destination =
                Destination::new(DestinationId::generate(), prefix("sealed")).unwrap();
            let store = configure(ctx, &root, &destination).await;
            let sealed = sealed_with_primary_twin(ctx, &destination, &store, &row).await;
            ctx.publish(sealed).await;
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
            assert_eq!(view.coverage(), HistoryArchiveCoverageState::Unavailable);
            assert!(view.row().is_none());
            assert!(view.charged_read_bytes() > 0);
        })
        .await;
    }
}

#[rstest]
#[case::exact(false)]
#[case::as_of(true)]
#[actix_web::test]
async fn checkpointed_copy_keeps_the_hot_version_readable(#[case] as_of: bool) {
    // This request deliberately leaves an independently owned physical claim.
    // Its private backend has the same lifetime as the filesystem fixture.
    TestContext::run(StorageHandle::memory(), async |ctx| {
        let row = ctx.closed().await;
        let root = ArchiveRoot::create();
        let destination = Destination::new(DestinationId::generate(), prefix("warm")).unwrap();
        let store = configure(ctx, &root, &destination).await;
        let owner = ctx
            .storage
            .run_in_scope(
                StorageExecutionScope::default().with_application_access(ctx.permit.clone()),
                ctx.storage.admit_history_archive_execution(),
            )
            .await
            .unwrap();
        let permit = owner.permit();
        let exact = HistoryArchivePoint::Exact {
            version: row.identity().version(),
        };
        let request = HistoryArchiveCaptureRequest::new(
            ctx.principal,
            HistoryArchiveSelection::new(
                StorageBackupHistorySection::CollectionHistory,
                ctx.resource,
                exact.clone(),
            ),
            HistoryArchiveCatalogGeneration::default(),
            Utc::now() + TimeDelta::hours(1),
        );
        let capture = ctx
            .storage
            .run_in_scope(
                permit.execution_scope().clone(),
                ctx.storage.capture_history_archive(request, permit),
            )
            .await
            .unwrap();
        let claim = ClaimedFilesystemHistory::reserve(
            &ctx.storage,
            &store,
            &capture,
            permit,
            ArtifactIdentity::new(destination.id()),
        )
        .await
        .unwrap();
        claim.seal(&store).await.unwrap();
        drop(claim);
        drop(store);
        let point = if as_of {
            HistoryArchivePoint::AsOf {
                at: row.valid_from(),
            }
        } else {
            exact
        };
        let view = ctx
            .query(point)
            .await
            .execute(&ctx.context, &ctx.subject, None)
            .await
            .unwrap()
            .access(&ctx.context, &ctx.subject, None)
            .await
            .unwrap();
        assert_eq!(view.coverage(), HistoryArchiveCoverageState::Complete);
        assert_eq!(view.row(), Some(&row));
        assert_eq!(view.charged_read_bytes(), 0);
    })
    .await;
}

#[actix_web::test]
async fn filesystem_archive_preserves_reads_from_other_destinations() {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        TestContext::run(backend, async |ctx| {
            let row = ctx.closed().await;
            let root = ArchiveRoot::create();
            let destination = Destination::new(DestinationId::generate(), prefix("other")).unwrap();
            configure(ctx, &root, &destination).await;
            let primary = ctx.descriptor(&row, false, vec![]).await;
            ctx.publish(primary).await;
            let result = ctx
                .query(HistoryArchivePoint::Exact {
                    version: row.identity().version(),
                })
                .await
                .execute(&ctx.context, &ctx.subject, None)
                .await
                .unwrap();
            assert_eq!(
                result
                    .access(&ctx.context, &ctx.subject, None)
                    .await
                    .unwrap()
                    .row(),
                Some(&row)
            );
        })
        .await;
    }
}

#[cfg(feature = "integration-test-support")]
#[rstest]
#[case::filesystem_replaces_primary(false)]
#[case::primary_replaces_filesystem(true)]
#[actix_web::test]
async fn erasure_checks_displaced_and_current_copies_on_their_own_stores(#[case] warm_first: bool) {
    with_overflow_backend(async |ctx| {
        let row = ctx.closed().await;
        let root = ArchiveRoot::create();
        let destination = Destination::new(DestinationId::generate(), prefix("rewrite")).unwrap();
        let warm = configure(ctx, &root, &destination).await;
        let segment = stage(
            &warm,
            ArtifactIdentity::new(destination.id()),
            &row,
            ctx.resource,
        )
        .await;
        let reference = warm.publish(segment.proof()).await.unwrap();
        let warm = HistoryArchiveDescriptor::new(&row, vec![], segment.format_version(), reference)
            .unwrap();
        let primary = ctx.descriptor(&row, false, vec![]).await;
        let (first, latest) = if warm_first {
            (warm, primary)
        } else {
            (primary, warm)
        };
        ctx.publish(first.clone()).await;
        let catalog = ctx.publish(latest.clone()).await;

        let readers = ctx.context.history_archive_readers();
        let mut budget = ByteLimit::new(SEGMENT_BYTES).start();
        let plan = SegmentRewriteSelection::new([row.identity()])
            .unwrap()
            .admit_observed_archive_copies(
                &pin_operator(ctx),
                readers,
                ctx.permit.fence(),
                &rewrite_review(&pin_operator(ctx), ctx.permit.fence(), [row.identity()]).await,
                &mut budget,
            )
            .await
            .unwrap();
        assert_eq!(
            plan.catalogs().get(&ctx.resource),
            Some(&catalog.generation())
        );
        assert_eq!(plan.locations().len(), 2);
        for reference in [first.location(), latest.location()] {
            assert!(plan.locations().contains(reference));
            let store = readers.for_reference(reference);
            let source = RetainedHistorySegment::open(store.as_ref(), reference, &mut budget)
                .await
                .unwrap();
            let verified = source
                .verify_fully_selected(
                    store.as_ref(),
                    plan.for_source(&source).unwrap(),
                    &mut budget,
                )
                .await
                .unwrap();
            assert_eq!(verified.source(), reference);
        }
    })
    .await;
}

#[cfg(feature = "integration-test-support")]
#[actix_web::test]
async fn erasure_checks_displaced_sealed_copy_even_when_primary_has_identical_published_bytes() {
    with_overflow_backend(async |ctx| {
        let row = ctx.closed().await;
        let root = ArchiveRoot::create();
        let destination = Destination::new(DestinationId::generate(), prefix("displaced")).unwrap();
        let warm = configure(ctx, &root, &destination).await;
        let sealed = sealed_with_primary_twin(ctx, &destination, &warm, &row).await;
        ctx.publish(sealed).await;
        ctx.publish(ctx.descriptor(&row, false, vec![]).await).await;
        let mut budget = ByteLimit::new(SEGMENT_BYTES).start();
        let plan = SegmentRewriteSelection::new([row.identity()])
            .unwrap()
            .admit_observed_archive_copies(
                &pin_operator(ctx),
                ctx.context.history_archive_readers(),
                ctx.permit.fence(),
                &rewrite_review(&pin_operator(ctx), ctx.permit.fence(), [row.identity()]).await,
                &mut budget,
            )
            .await;
        assert!(matches!(plan, Err(crate::errors::ApiError::Conflict(_))));
    })
    .await;
}

#[cfg(feature = "integration-test-support")]
#[derive(Clone, Copy, PartialEq)]
enum SurvivorHandoffCase {
    Published,
    Sealed,
    CatalogChanged,
    DifferentSelection,
    PreviouslyDisplaced,
    Interrupted,
    BatchBytes,
}

#[cfg(feature = "integration-test-support")]
#[rstest]
#[case::published(SurvivorHandoffCase::Published)]
#[case::sealed(SurvivorHandoffCase::Sealed)]
#[case::catalog_changed(SurvivorHandoffCase::CatalogChanged)]
#[case::different_selection(SurvivorHandoffCase::DifferentSelection)]
#[case::previously_displaced(SurvivorHandoffCase::PreviouslyDisplaced)]
#[case::interrupted(SurvivorHandoffCase::Interrupted)]
#[case::batch_bytes(SurvivorHandoffCase::BatchBytes)]
#[actix_web::test]
async fn mixed_segment_survivor_handoff(#[case] scenario: SurvivorHandoffCase) {
    use hubuum_artifacts::{ArtifactCreationIntent, OwnedArtifactAdmission, OwnedArtifactStore};
    use std::num::NonZeroUsize;
    use uuid::Uuid;
    with_overflow_backend(async |ctx| {
        let mut rows = vec![ctx.closed().await];
        if scenario == SurvivorHandoffCase::BatchBytes {
            for _ in 0..5 {
                ctx.storage
                    .collection_store()
                    .update_collection(
                        ctx.fixture.collection.id(),
                        StorageCollectionUpdate::new(None, Some("a".repeat(3_500_000))),
                        &EventContext::system(),
                    )
                    .await
                    .unwrap()
                    .into_value();
                rows.push(ctx.closed().await);
            }
        } else {
            rows.push(ctx.closed().await);
            rows.push(ctx.closed().await);
        }
        let root = ArchiveRoot::create();
        let destination = Destination::new(DestinationId::generate(), prefix("rewrite")).unwrap();
        let store = configure(ctx, &root, &destination).await;
        let (original, _) = publish_shared_segment_to(ctx, &rows, &store, &destination).await;
        if scenario == SurvivorHandoffCase::PreviouslyDisplaced {
            ctx.publish(ctx.descriptor(&rows[2], false, vec![]).await)
                .await;
        }
        let pinned = ctx
            .capture(HistoryArchivePoint::Exact {
                version: rows[1].identity().version(),
            })
            .await;
        let mut budget = ByteLimit::new(SEGMENT_BYTES * 8).start();
        let selection = SegmentRewriteSelection::new([rows[0].identity()]).unwrap();
        let operator = pin_operator(ctx);
        let review = operator
            .history_archive_copy_history(rows[0].identity(), ctx.permit.fence())
            .await
            .unwrap();
        assert_eq!(
            review.other_catalogued_versions(),
            rows.len() - 1 - usize::from(scenario == SurvivorHandoffCase::PreviouslyDisplaced)
        );
        let plan = selection
            .admit_observed_archive_copies(
                &operator,
                ctx.context.history_archive_readers(),
                ctx.permit.fence(),
                &rewrite_review(&operator, ctx.permit.fence(), [rows[0].identity()]).await,
                &mut budget,
            )
            .await
            .unwrap();
        let source = RetainedHistorySegment::open(&store, &original, &mut budget)
            .await
            .unwrap();
        let other = SegmentRewriteSelection::new([rows[2].identity()]).unwrap();
        let subset = if scenario == SurvivorHandoffCase::DifferentSelection {
            &other
        } else {
            plan.for_source(&source).unwrap()
        };
        let intent = ArtifactCreationIntent::new(
            ArtifactIdentity::new(destination.id()),
            HistorySegment::write_limits().unwrap(),
            *Uuid::new_v4().as_bytes(),
            *Uuid::new_v4().as_bytes(),
            source.rewrite_commitment(subset),
        )
        .unwrap();
        let intent = store.bind_intent(intent).await.unwrap();
        let OwnedArtifactAdmission::Created(owner) = store.create_owned(&intent).await.unwrap()
        else {
            panic!("new rewrite must have a fresh owner");
        };
        let sealed = source
            .prepare_owned_subset_rewrite(&store, &store, &owner, subset, &mut budget)
            .await
            .unwrap();
        let proof = if scenario == SurvivorHandoffCase::Sealed {
            sealed
        } else {
            store
                .publish_owned(&owner, sealed.segment().proof())
                .await
                .unwrap();
            source
                .prepare_owned_subset_rewrite(&store, &store, &owner, subset, &mut budget)
                .await
                .unwrap()
        };
        if scenario == SurvivorHandoffCase::CatalogChanged {
            ctx.publish(ctx.descriptor(&rows[2], false, vec![]).await)
                .await;
        }
        let current = || {
            ctx.with_archive(
                ctx.storage
                    .history_archive_catalog(ctx.resource, &ctx.archive_permit),
            )
        };
        let before = current().await.unwrap();
        let limit = NonZeroUsize::new(if scenario == SurvivorHandoffCase::Interrupted {
            1
        } else {
            1000
        })
        .unwrap();
        let result = ctx
            .with_archive(plan.handoff_published_survivors_step(
                &ctx.context,
                &ctx.archive_permit,
                &source,
                &proof,
                limit,
                &mut budget,
            ))
            .await;
        if matches!(
            scenario,
            SurvivorHandoffCase::Sealed
                | SurvivorHandoffCase::CatalogChanged
                | SurvivorHandoffCase::DifferentSelection
        ) {
            assert!(matches!(result, Err(crate::errors::ApiError::Conflict(_))));
            assert_eq!(current().await.unwrap(), before);
            return;
        }
        let mut progress = result.unwrap();
        let moved = proof.published_reference().unwrap();
        let interrupted = matches!(
            scenario,
            SurvivorHandoffCase::Interrupted | SurvivorHandoffCase::BatchBytes
        );
        if interrupted {
            assert_eq!(progress.remaining_survivors(), 1);
            assert_eq!(
                progress
                    .catalog()
                    .versions()
                    .iter()
                    .filter(|d| d.location() == moved)
                    .count(),
                rows.len() - 2
            );
            let stale = ctx
                .with_archive(plan.handoff_published_survivors_step(
                    &ctx.context,
                    &ctx.archive_permit,
                    &source,
                    &proof,
                    limit,
                    &mut budget,
                ))
                .await;
            assert!(matches!(stale, Err(crate::errors::ApiError::Conflict(_))));
            let resumed = selection
                .admit_observed_archive_copies(
                    &operator,
                    ctx.context.history_archive_readers(),
                    ctx.permit.fence(),
                    &rewrite_review(&operator, ctx.permit.fence(), [rows[0].identity()]).await,
                    &mut budget,
                )
                .await
                .unwrap();
            progress = ctx
                .with_archive(resumed.handoff_published_survivors_step(
                    &ctx.context,
                    &ctx.archive_permit,
                    &source,
                    &proof,
                    limit,
                    &mut budget,
                ))
                .await
                .unwrap();
        }
        assert_eq!(progress.remaining_survivors(), 0);
        let catalog = progress.catalog();
        assert_eq!(catalog.versions().len(), before.versions().len());
        assert_eq!(
            catalog.generation().value(),
            before.generation().value() + if interrupted { 2 } else { 1 }
        );
        for (old, new) in before.versions().iter().zip(catalog.versions()) {
            let expected = if old.location() == &original && old.identity() != rows[0].identity() {
                moved
            } else {
                old.location()
            };
            assert_eq!(new.location(), expected);
        }
        assert_eq!(pinned.archive().unwrap().location(), &original);
        let current_reader = ctx
            .capture(HistoryArchivePoint::Exact {
                version: rows[1].identity().version(),
            })
            .await;
        assert_eq!(current_reader.archive().unwrap().location(), moved);
        let review = operator
            .history_archive_copy_history(rows[0].identity(), ctx.permit.fence())
            .await
            .unwrap();
        assert_eq!(review.other_catalogued_versions(), 0);
        assert_eq!(review.retained_segment_readers(), 1);
        // A resumed caller re-observes after a lost response. No surviving
        // descriptor still points to the source, so its generation stays put.
        let retry = selection
            .admit_observed_archive_copies(
                &operator,
                ctx.context.history_archive_readers(),
                ctx.permit.fence(),
                &rewrite_review(&operator, ctx.permit.fence(), [rows[0].identity()]).await,
                &mut budget,
            )
            .await
            .unwrap();
        let replay = ctx
            .with_archive(retry.handoff_published_survivors_step(
                &ctx.context,
                &ctx.archive_permit,
                &source,
                &proof,
                limit,
                &mut budget,
            ))
            .await
            .unwrap();
        assert_eq!(replay.remaining_survivors(), 0);
        assert_eq!(replay.catalog(), catalog);
    })
    .await;
}
