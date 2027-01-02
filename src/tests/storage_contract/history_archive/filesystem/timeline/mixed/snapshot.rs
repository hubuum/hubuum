use super::*;
use crate::observability::tracing::test_support::TraceCapture;
use opentelemetry::KeyValue;
use tracing::instrument::WithSubscriber;
use uuid::Uuid;

fn assert_joint_check(trace: &TraceCapture, reservations: usize) {
    let spans = trace.spans();
    let count = |operation: &'static str| {
        let attribute = KeyValue::new("operation", operation);
        spans
            .iter()
            .filter(|span| span.name == "storage_operation" && span.attributes.contains(&attribute))
            .count()
    };
    assert_eq!(count("validate_history_archive_timeline"), 1);
    assert_eq!(count("history_archive_capture"), 0);
    assert_eq!(count("history_archive_catalog"), 0);
    assert_eq!(count("reserve_history_archive_read"), reservations);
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
