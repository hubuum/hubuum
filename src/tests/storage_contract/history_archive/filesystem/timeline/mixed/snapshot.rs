use super::*;
use crate::observability::tracing::test_support::TraceCapture;
use hubuum_storage_postgres::capture_queries;
use opentelemetry::KeyValue;
use tracing::instrument::WithSubscriber;
use uuid::Uuid;

fn allow_name(ctx: &TestContext, name: &str) -> MockAllowRule {
    MockAllowRule {
        group_id: ctx.fixture.owned_group.as_ref().unwrap().id().id(),
        action: crate::models::Permissions::ReadCollection,
        resource_kind: ResourceKind::Collection,
        resource_id: None,
        attrs: ResourceFields {
            collection_id: Some(ctx.fixture.collection.id().id()),
            name: Some(name.to_owned()),
            ..Default::default()
        },
    }
}

#[rstest]
#[case::before_pinning(false)]
#[case::after_pinning(true)]
#[actix_web::test]
async fn denied_timeline_settles_its_reader(#[case] after_pinning: bool) {
    with_overflow_backend(async |ctx| {
        let MixedVersions { rows, window } = mixed_versions(ctx).await;
        let policy = Arc::new(MockTreetopBackend::new());
        if after_pinning {
            // Allow the current name but deny the older name in the window.
            policy.add_rule(allow_name(ctx, rows[2].collection().name()));
        }
        let context = AppContext::new(storage_handle(&ctx.context), policy);
        let trace = TraceCapture::new("debug");
        let outcome = HistoryArchiveTimeline::capture(
            &context,
            &ctx.subject,
            None,
            ctx.fixture.collection.id(),
            window,
            TimelinePredicate::All,
            Utc::now() + TimeDelta::hours(1),
        )
        .with_subscriber(trace.dispatch())
        .await;
        assert!(matches!(outcome, Err(ApiError::Forbidden(_))));
        assert_eq!(
            operation_count(&trace, "admit_history_archive_execution"),
            1
        );
        assert_eq!(
            operation_count(&trace, "capture_history_archive_timeline_batch") > 0,
            after_pinning
        );
        assert_eq!(operation_count(&trace, "settle_history_producer"), 1);
        assert_eq!(operation_count(&trace, "settle_history_publication"), 1);
    })
    .await;
}

#[rstest]
#[case::incompatible_policies(false)]
#[case::all_names_allowed(true)]
#[actix_web::test]
async fn staging_refusal_needs_one_decision_for_the_prefix_and_refused_name(
    #[case] all_allowed: bool,
) {
    with_overflow_backend(async |ctx| {
        let start = Utc::now();
        let middle = prefix("refused");
        let current = prefix("live");
        for name in [&middle, &current] {
            ctx.storage
                .collection_store()
                .update_collection(
                    ctx.fixture.collection.id(),
                    StorageCollectionUpdate::new(Some(name.clone()), None),
                    &EventContext::system(),
                )
                .await
                .unwrap()
                .into_value();
        }
        let window = HistoryArchiveCatalogWindow::new(ctx.resource, start, Utc::now()).unwrap();
        // Admit the original name as the only pin. The next lookup sees
        // the middle name, which differs from both the prefix and live name.
        let until = Utc::now() + TimeDelta::hours(1);
        let request = HistoryArchiveCaptureRequest::new(
            ctx.principal,
            HistoryArchiveSelection::new(
                StorageBackupHistorySection::CollectionHistory,
                ctx.resource,
                HistoryArchivePoint::Exact {
                    version: VersionIdentity::generate(),
                },
            ),
            HistoryArchiveCatalogGeneration::default(),
            until,
        );
        for _ in 1..HISTORY_ARCHIVE_MAX_CAPTURES {
            ctx.with_archive(
                ctx.storage
                    .capture_history_archive(request.clone(), &ctx.archive_permit),
            )
            .await
            .unwrap();
        }

        let policy = Arc::new(MockTreetopBackend::new());
        let live = allow_name(ctx, &current);
        let original = allow_name(ctx, ctx.fixture.collection.name());
        policy.add_rule(live.clone());
        policy.add_rule(allow_name(ctx, &middle));
        if all_allowed {
            policy.add_rule(original);
        } else {
            // If the service splits the decision, switch permissions before
            // it checks the prefix. Neither policy permits both versions.
            let changed = Arc::downgrade(&policy);
            policy.set_authorization_hook_after_calls(3, move || async move {
                let changed = changed.upgrade().unwrap();
                changed.revoke_all_rules();
                changed.add_rule(live);
                changed.add_rule(original);
            });
        }
        let context = AppContext::new(storage_handle(&ctx.context), policy.clone());
        let result = HistoryArchiveTimeline::capture(
            &context,
            &ctx.subject,
            None,
            ctx.fixture.collection.id(),
            window,
            TimelinePredicate::All,
            until,
        )
        .await;
        if all_allowed {
            assert!(matches!(result, Err(ApiError::PayloadTooLarge(_))));
        } else {
            assert!(matches!(result, Err(ApiError::Forbidden(_))));
        }
        assert_eq!(policy.authorization_batch_sizes(), [1, 3]);
    })
    .await;
}

#[actix_web::test]
async fn archive_refusal_requires_the_original_local_grant() {
    with_overflow_backend(async |ctx| {
        authorize_reader(ctx).await;
        let permit = &ctx.archive_permit;
        let principal = ctx.user.principal_id;
        let capture = ctx
            .capture(HistoryArchivePoint::AsOf { at: Utc::now() })
            .await;
        let request = HistoryArchiveCaptureRequest::new(
            ctx.principal,
            capture.selection().clone(),
            capture.generation(),
            capture.available_until(),
        );
        let error = capture.staging_budget_error();
        let check = HistoryArchiveRefusalCheck::new(
            error.history_archive_budget_evidence().unwrap(),
            &request,
            permit,
            ctx.storage
                .get_authorization_principal(principal)
                .await
                .unwrap(),
            ctx.context
                .permission_snapshot()
                .local_admin_membership(principal)
                .unwrap(),
            ctx.fixture.collection.id(),
            ctx.fixture.collection.name().to_owned(),
        )
        .unwrap();
        let validate = || ctx.with_archive(ctx.storage.validate_history_archive_refusal(&check));
        validate().await.unwrap();
        ctx.storage
            .revoke_local_collection_grant(local_grant(ctx))
            .await
            .unwrap()
            .into_value();
        assert_eq!(
            validate().await.unwrap_err().kind(),
            StorageErrorKind::PermissionDenied
        );
    })
    .await;
}

#[actix_web::test]
async fn timeline_batch_keeps_only_the_prefix_before_a_staging_refusal() {
    with_overflow_backend(async |ctx| {
        // The last hot row exceeds the payload limit and even its fallback
        // authorization facts exceed 4 KiB. Preparation of this later row
        // must not mask a capacity refusal on the preceding point.
        ctx.storage
            .collection_store()
            .update_collection(
                ctx.fixture.collection.id(),
                StorageCollectionUpdate::new(
                    Some("x".repeat(4096)),
                    Some("\n".repeat(HISTORY_ARCHIVE_ROW_BYTES / 2)),
                ),
                &EventContext::system(),
            )
            .await
            .unwrap()
            .into_value();
        let now = Utc::now();
        let request = |point| {
            HistoryArchiveCaptureRequest::new(
                ctx.principal,
                HistoryArchiveSelection::new(
                    StorageBackupHistorySection::CollectionHistory,
                    ctx.resource,
                    point,
                ),
                HistoryArchiveCatalogGeneration::default(),
                now + TimeDelta::hours(1),
            )
            .for_retained_read()
        };
        let exact = || {
            request(HistoryArchivePoint::Exact {
                version: VersionIdentity::generate(),
            })
        };
        let permit = &ctx.archive_permit;
        let oversized = request(HistoryArchivePoint::AsOf { at: now });
        let error = ctx
            .with_archive(
                ctx.storage
                    .capture_history_archive(oversized.clone(), permit),
            )
            .await
            .unwrap_err();
        assert!(error.history_archive_budget_evidence().is_none());
        for _ in 1..HISTORY_ARCHIVE_MAX_CAPTURES {
            ctx.with_archive(ctx.storage.capture_history_archive(exact(), permit))
                .await
                .unwrap();
        }
        // Make the refused middle point distinct from both its neighbors.
        let points = [exact(), exact(), oversized];
        let batch = HistoryArchiveTimelineBatch::new(&points, permit).unwrap();
        let (pins, refused) = ctx
            .with_archive(ctx.storage.capture_history_archive_timeline_batch(batch))
            .await
            .unwrap()
            .into_parts();
        let [first] = pins.as_slice() else {
            panic!("expected exactly one persisted point")
        };
        assert_eq!(first.selection(), points[0].selection());
        let saved = ctx
            .with_archive(
                ctx.storage
                    .history_archive_capture(first.id(), ctx.principal, permit),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first, &saved);
        let refusal = refused.expect("second point must be refused");
        refusal
            .validate_request(&points[1], permit.application(), Utc::now())
            .unwrap();
        refusal.validate_execution(permit).unwrap();
    })
    .await;
}

#[rstest]
#[case::single_gap(3, &[0, 2], 2)]
#[case::two_hot_rows_in_a_gap(7, &[0, 1, 2, 3, 6], 4)]
#[case::all_archived(7, &[0, 1, 2, 3, 4, 5, 6], 3)]
#[actix_web::test]
async fn admission_batches_through_the_first_unresolved_hot_boundary(
    #[case] count: usize,
    #[case] archived: &[usize],
    #[case] batches: usize,
) {
    with_overflow_backend(async |ctx| {
        let mut rows = Vec::with_capacity(count);
        for _ in 0..count {
            rows.push(ctx.closed().await);
        }
        for &index in archived {
            ctx.publish(ctx.descriptor(&rows[index], false, vec![]).await)
                .await;
        }
        let window = HistoryArchiveCatalogWindow::new(
            ctx.resource,
            rows[0].valid_from(),
            rows[count - 1].valid_to().unwrap(),
        )
        .unwrap();
        let trace = TraceCapture::new("debug");
        let (query, queries) = capture_queries(
            capture(ctx, window, TimelinePredicate::All).with_subscriber(trace.dispatch()),
        )
        .await;
        // An exact run may include the start of a gap. Each subsequent
        // hot boundary depends on the preceding captured interval.
        assert_eq!(
            operation_count(&trace, "capture_history_archive_timeline_batch"),
            batches
        );
        if ctx.storage.descriptor().kind() == StorageBackendKind::Postgres {
            // The initial plan and final joint validation each read the
            // catalog once in addition to the reads during admission.
            assert_eq!(
                queries.queries_matching("hubuum_history_archive_catalog_fetch"),
                batches + 2
            );
        }
        let ready = query
            .execute(&ctx.context, &ctx.subject, None)
            .await
            .unwrap();
        assert_eq!(page(ctx, &ready, None, count).await.unwrap().rows(), &rows);
    })
    .await;
}

pub(super) fn operation_count(trace: &TraceCapture, operation: &'static str) -> usize {
    let attribute = KeyValue::new("operation", operation);
    trace
        .spans()
        .into_iter()
        .filter(|span| span.name == "storage_operation" && span.attributes.contains(&attribute))
        .count()
}

fn assert_joint_check(trace: &TraceCapture, reservations: usize) {
    assert_eq!(
        operation_count(trace, "validate_history_archive_timeline"),
        1
    );
    assert_eq!(operation_count(trace, "history_archive_capture"), 0);
    assert_eq!(operation_count(trace, "history_archive_catalog"), 0);
    assert_eq!(
        operation_count(trace, "reserve_history_archive_read"),
        reservations
    );
}

#[actix_web::test]
async fn mixed_timeline_checks_all_pins_once_per_execution_and_page() {
    with_overflow_backend(async |ctx| {
        let MixedVersions { rows, window } = mixed_versions(ctx).await;
        let query = capture(ctx, window, TimelinePredicate::All).await;
        let execution = TraceCapture::new("debug");
        let prepared = query
            .execute(&ctx.context, &ctx.subject, None)
            .with_subscriber(execution.dispatch())
            .await
            .unwrap();
        assert_joint_check(&execution, 2);

        let first_page = TraceCapture::new("debug");
        let first = page(ctx, &prepared, None, 1)
            .with_subscriber(first_page.dispatch())
            .await
            .unwrap();
        assert_joint_check(&first_page, 0);
        let cursor = first.next_cursor().expect("two versions remain");
        let next_page = TraceCapture::new("debug");
        let next = page(ctx, &prepared, Some(cursor), 2)
            .with_subscriber(next_page.dispatch())
            .await
            .unwrap();
        assert_eq!(next.rows(), &rows[1..]);
        assert_joint_check(&next_page, 0);
    })
    .await;
}

async fn check<'a>(
    ctx: &'a TestContext,
    id: PrincipalId,
    catalog: &'a HistoryArchiveCatalog,
    pins: Vec<&'a HistoryArchiveCapture>,
) -> HistoryArchiveTimelineCheck<'a> {
    HistoryArchiveTimelineCheck::new(
        pins,
        catalog,
        ctx.storage.get_authorization_principal(id).await.unwrap(),
        ctx.context
            .permission_snapshot()
            .local_admin_membership(id)
            .unwrap(),
        ctx.fixture.collection.id(),
        ctx.fixture.collection.name().to_owned(),
        &ctx.archive_permit,
    )
    .unwrap()
}

#[actix_web::test]
async fn timeline_check_binds_the_capture_owner_even_with_identical_groups() {
    with_overflow_backend(async |ctx| {
        let other = owner_user(&ctx.storage, &ctx.fixture).await;
        let catalog = HistoryArchiveCatalog::empty(ctx.resource);
        let pin = ctx
            .capture(HistoryArchivePoint::AsOf { at: Utc::now() })
            .await;
        let original = check(ctx, ctx.user.principal_id, &catalog, vec![&pin]).await;
        let substitute = check(ctx, other.principal_id, &catalog, vec![&pin]).await;
        assert_eq!(
            original.principal().group_ids(),
            substitute.principal().group_ids()
        );
        ctx.with_archive(ctx.storage.validate_history_archive_timeline(&original))
            .await
            .unwrap();
        let result = ctx
            .with_archive(ctx.storage.validate_history_archive_timeline(&substitute))
            .await;
        delete_backend_user(&ctx.storage, other).await;
        assert_eq!(result.unwrap_err().kind(), StorageErrorKind::NotFound);
    })
    .await;
}

#[derive(Clone, Copy)]
enum AuthorityChange {
    LocalGrant,
    Membership,
    Name,
}

#[rstest]
#[case::revoked_grant(AuthorityChange::LocalGrant, StorageErrorKind::PermissionDenied)]
#[case::lost_membership(AuthorityChange::Membership, StorageErrorKind::NotFound)]
#[case::renamed_collection(AuthorityChange::Name, StorageErrorKind::NotFound)]
#[actix_web::test]
async fn timeline_check_rejects_superseded_authority(
    #[case] change: AuthorityChange,
    #[case] expected: StorageErrorKind,
) {
    with_overflow_backend(async |ctx| {
        if matches!(change, AuthorityChange::LocalGrant) {
            authorize_reader(ctx).await;
        }
        let catalog = HistoryArchiveCatalog::empty(ctx.resource);
        let pin = ctx
            .capture(HistoryArchivePoint::AsOf { at: Utc::now() })
            .await;
        let evidence = check(ctx, ctx.user.principal_id, &catalog, vec![&pin]).await;
        // Keep the already-authorized facts unchanged across the mutation.
        // Even external policy decisions depend on current groups and names.
        let validate =
            || ctx.with_archive(ctx.storage.validate_history_archive_timeline(&evidence));
        validate().await.unwrap();
        match change {
            AuthorityChange::LocalGrant => {
                ctx.storage
                    .revoke_local_collection_grant(local_grant(ctx))
                    .await
                    .unwrap()
                    .into_value();
            }
            AuthorityChange::Membership => {
                ctx.storage
                    .remove_group_member(
                        ctx.user.principal_id,
                        ctx.fixture.owned_group.as_ref().unwrap().id(),
                        &EventContext::system(),
                    )
                    .await
                    .unwrap()
                    .into_value();
            }
            AuthorityChange::Name => {
                ctx.storage
                    .collection_store()
                    .update_collection(
                        ctx.fixture.collection.id(),
                        StorageCollectionUpdate::new(Some(prefix("renamed")), None),
                        &EventContext::system(),
                    )
                    .await
                    .unwrap()
                    .into_value();
            }
        }
        assert_eq!(validate().await.unwrap_err().kind(), expected);
    })
    .await;
}

#[derive(Clone, Copy)]
enum PinChange {
    Reservation,
    Description,
    Missing,
}

#[rstest]
#[case::concurrent_reservation(PinChange::Reservation, StorageErrorKind::Conflict)]
#[case::same_length_hot_description(PinChange::Description, StorageErrorKind::Conflict)]
#[case::absent_capture(PinChange::Missing, StorageErrorKind::NotFound)]
#[actix_web::test]
async fn timeline_check_rejects_a_changed_last_pin(
    #[case] change: PinChange,
    #[case] expected: StorageErrorKind,
) {
    with_overflow_backend(async |ctx| {
        let catalog = HistoryArchiveCatalog::empty(ctx.resource);
        let row = ctx.closed().await;
        let first = ctx
            .capture(HistoryArchivePoint::AsOf {
                at: row.valid_from(),
            })
            .await;
        let last = ctx
            .capture(HistoryArchivePoint::AsOf {
                at: row.valid_to().unwrap(),
            })
            .await;
        let id = ctx.user.principal_id;
        let original = check(ctx, id, &catalog, vec![&first, &last]).await;
        ctx.with_archive(ctx.storage.validate_history_archive_timeline(&original))
            .await
            .unwrap();

        // These are well-formed captures from the same execution. Only a
        // comparison with the stored second pin can reject the substitution.
        let changed = match change {
            PinChange::Reservation => {
                ctx.with_archive(ctx.storage.reserve_history_archive_read(
                    last.id(),
                    ctx.principal,
                    1,
                    &ctx.archive_permit,
                ))
                .await
                .unwrap();
                last
            }
            PinChange::Description => {
                let description = last.hot().unwrap().collection().description();
                let replacement = "x".repeat(description.len());
                assert_ne!(replacement, description);
                let mut material = serde_json::to_value(&last).unwrap();
                material["hot"]["payload"]["description"] = json!(replacement);
                serde_json::from_value(material).unwrap()
            }
            PinChange::Missing => {
                let mut material = serde_json::to_value(&last).unwrap();
                material["id"] = json!(Uuid::new_v4());
                serde_json::from_value(material).unwrap()
            }
        };
        let evidence = check(ctx, id, &catalog, vec![&first, &changed]).await;
        let error = ctx
            .with_archive(ctx.storage.validate_history_archive_timeline(&evidence))
            .await
            .unwrap_err();
        assert_eq!(error.kind(), expected);
    })
    .await;
}
