mod checkpoint;
mod snapshot;

use super::super::super::read_traffic::{authorize_reader, local_grant};
use super::*;
use crate::services::archive::{
    HistoryArchiveTimeline, PreparedTimeline, TimelineCursor, TimelinePage, TimelinePredicate,
};
use hubuum_storage_core::HistoryArchiveCoverageState as Coverage;
use std::num::NonZeroUsize;

struct MixedVersions {
    rows: [HistoryArchiveRow; 3],
    window: HistoryArchiveCatalogWindow,
}

async fn mixed_versions(ctx: &TestContext) -> MixedVersions {
    let first = ctx.closed().await;
    // A rename closes the hot middle version. Filtering by the original
    // name must find both it and the first archived version.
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
    let middle = ctx
        .capture(HistoryArchivePoint::AsOf {
            at: first.valid_to().unwrap(),
        })
        .await;
    let last = ctx.closed().await;
    // Publish out of order, retaining both primary twins. Only the middle
    // interval needs a hot row to fill the gap between catalog assignments.
    for row in [&last, &first] {
        ctx.publish(ctx.descriptor(row, false, vec![]).await).await;
    }
    let window = HistoryArchiveCatalogWindow::new(
        ctx.resource,
        first.valid_from(),
        last.valid_to().unwrap(),
    )
    .unwrap();
    MixedVersions {
        rows: [first, middle.hot().unwrap().clone(), last],
        window,
    }
}

async fn capture(
    ctx: &TestContext,
    window: HistoryArchiveCatalogWindow,
    predicate: TimelinePredicate,
) -> HistoryArchiveTimeline {
    HistoryArchiveTimeline::capture(
        &ctx.context,
        &ctx.subject,
        None,
        ctx.fixture.collection.id(),
        window,
        predicate,
        Utc::now() + TimeDelta::hours(1),
    )
    .await
    .unwrap()
}

async fn prepare(
    ctx: &TestContext,
    window: HistoryArchiveCatalogWindow,
    predicate: TimelinePredicate,
) -> PreparedTimeline {
    capture(ctx, window, predicate)
        .await
        .execute(&ctx.context, &ctx.subject, None)
        .await
        .unwrap()
}

async fn page<'a>(
    ctx: &'a TestContext,
    prepared: &'a PreparedTimeline,
    cursor: Option<&'a TimelineCursor>,
    limit: usize,
) -> Result<TimelinePage<'a>, ApiError> {
    prepared
        .page(
            &ctx.context,
            &ctx.subject,
            None,
            cursor,
            NonZeroUsize::new(limit).unwrap(),
        )
        .await
}

#[rstest]
#[case::fully_covered(false, Coverage::Complete)]
#[case::uncovered_prefix(true, Coverage::Unavailable)]
#[actix_web::test]
async fn filtered_empty_timeline_preserves_uncovered_intervals(
    #[case] include_gap: bool,
    #[case] expected: Coverage,
) {
    with_overflow_backend(async |ctx| {
        let interval = mixed_versions(ctx).await.window.interval();
        let first = interval.start;
        let from = if include_gap {
            first - TimeDelta::seconds(1)
        } else {
            first
        };
        let window = HistoryArchiveCatalogWindow::new(ctx.resource, from, interval.end).unwrap();
        let predicate = TimelinePredicate::NameEquals(prefix("absent"));
        let prepared = prepare(ctx, window, predicate).await;
        let result = page(ctx, &prepared, None, 1).await.unwrap();
        assert!(result.rows().is_empty());
        assert!(result.next_cursor().is_none());
        assert_eq!(result.coverage(), expected);
        if include_gap {
            let [gap] = result.omissions() else {
                panic!("only the prefix lacks a source");
            };
            assert_eq!(gap.interval(), from..first);
            assert_eq!(gap.reason(), Coverage::Unavailable);
        } else {
            assert!(result.omissions().is_empty());
        }
    })
    .await;
}

#[actix_web::test]
async fn mixed_timeline_pages_cover_each_intersecting_version_once() {
    with_overflow_backend(async |ctx| {
        // Adjacent versions on both sides must stay outside the window.
        ctx.close().await;
        let MixedVersions { rows, window } = mixed_versions(ctx).await;
        let prepared = prepare(ctx, window, TimelinePredicate::All).await;
        let first = page(ctx, &prepared, None, 2).await.unwrap();
        assert_eq!(first.coverage(), Coverage::Complete);
        assert_eq!(first.rows(), &rows[..2]);
        let cursor = first.next_cursor().expect("third version remains");
        let last = page(ctx, &prepared, Some(cursor), 2).await.unwrap();
        assert_eq!(last.coverage(), Coverage::Complete);
        assert_eq!(last.rows(), &rows[2..]);
        assert!(last.next_cursor().is_none());
    })
    .await;
}

#[actix_web::test]
async fn mixed_timeline_matches_the_name_at_each_version() {
    with_overflow_backend(async |ctx| {
        let MixedVersions { rows, window } = mixed_versions(ctx).await;
        let predicate = TimelinePredicate::NameEquals(rows[0].collection().name().to_owned());
        let prepared = prepare(ctx, window, predicate).await;
        let result = page(ctx, &prepared, None, 2).await.unwrap();
        assert_eq!(result.coverage(), Coverage::Complete);
        assert_eq!(result.rows(), &rows[..2]);
        assert!(result.next_cursor().is_none());
    })
    .await;
}

#[rstest]
#[case::unresolved_dependency(false, Coverage::DependencyIncomplete)]
#[case::corruption(true, Coverage::Corrupt)]
#[actix_web::test]
async fn filtered_timeline_verifies_archives_before_rejecting_rows(
    #[case] corrupt: bool,
    #[case] expected: Coverage,
) {
    with_overflow_backend(async |ctx| {
        let row = ctx.closed().await;
        let dependencies = if corrupt {
            vec![]
        } else {
            vec![VersionIdentity::generate()]
        };
        ctx.publish(ctx.descriptor(&row, corrupt, dependencies).await)
            .await;
        let window = HistoryArchiveCatalogWindow::new(
            ctx.resource,
            row.valid_from(),
            row.valid_to().unwrap(),
        )
        .unwrap();
        let predicate = TimelinePredicate::NameEquals(prefix("absent"));
        let prepared = prepare(ctx, window, predicate).await;
        let result = page(ctx, &prepared, None, 1).await.unwrap();
        assert_eq!(result.coverage(), expected);
        assert!(result.rows().is_empty());
        let [omission] = result.omissions() else {
            panic!("the filtered archive still lacks verified coverage");
        };
        assert_eq!(omission.interval(), window.interval());
        assert_eq!(omission.reason(), expected);
    })
    .await;
}

#[rstest]
#[case::catalog_replaced(true)]
#[case::same_generation_other_capture(false)]
#[actix_web::test]
async fn mixed_timeline_cursor_requires_the_original_capture_and_generation(#[case] replace: bool) {
    with_overflow_backend(async |ctx| {
        let MixedVersions { rows, window } = mixed_versions(ctx).await;
        let prepared = prepare(ctx, window, TimelinePredicate::All).await;
        let first = page(ctx, &prepared, None, 1).await.unwrap();
        let cursor = first.next_cursor().expect("more versions remain");
        let other;
        let target = if replace {
            ctx.publish(ctx.descriptor(&rows[2], false, vec![]).await)
                .await;
            &prepared
        } else {
            other = prepare(ctx, window, TimelinePredicate::All).await;
            &other
        };
        assert!(matches!(
            page(ctx, target, Some(cursor), 1).await,
            Err(ApiError::Conflict(_))
        ));
    })
    .await;
}

#[rstest]
#[case::before_execution(false)]
#[case::between_pages(true)]
#[actix_web::test]
async fn mixed_timeline_rechecks_local_grant(#[case] after_prepare: bool) {
    with_overflow_backend(async |ctx| {
        authorize_reader(ctx).await;
        let window = mixed_versions(ctx).await.window;
        let query = capture(ctx, window, TimelinePredicate::All).await;
        let revoke = async || {
            ctx.storage
                .revoke_local_collection_grant(local_grant(ctx))
                .await
                .unwrap()
                .into_value();
        };
        if after_prepare {
            let prepared = query
                .execute(&ctx.context, &ctx.subject, None)
                .await
                .unwrap();
            let first = page(ctx, &prepared, None, 1).await.unwrap();
            let cursor = first.next_cursor().expect("more versions remain");
            revoke().await;
            assert!(matches!(
                page(ctx, &prepared, Some(cursor), 1).await,
                Err(ApiError::Forbidden(_))
            ));
        } else {
            use crate::observability::tracing::test_support::TraceCapture;
            use tracing::instrument::WithSubscriber;

            revoke().await;
            let trace = TraceCapture::new("debug");
            assert!(matches!(
                query
                    .execute(&ctx.context, &ctx.subject, None)
                    .with_subscriber(trace.dispatch())
                    .await,
                Err(ApiError::Forbidden(_))
            ));
            assert_eq!(
                snapshot::operation_count(&trace, "reserve_history_archive_read"),
                0
            );
            assert_eq!(
                snapshot::operation_count(&trace, "settle_history_producer"),
                1
            );
            assert_eq!(
                snapshot::operation_count(&trace, "settle_history_publication"),
                1
            );
        }
    })
    .await;
}

#[actix_web::test]
async fn mixed_timeline_exhausting_the_result_budget_withholds_the_entire_page() {
    with_overflow_backend(async |ctx| {
        let first = ctx.closed().await;
        ctx.publish(ctx.descriptor(&first, false, vec![]).await)
            .await;
        // The fifth large hot row crosses 16 MiB. Each source fits by
        // itself, and the partial page already contains matching versions.
        for index in 0..5 {
            let description = format!("{index}{}", "x".repeat(HISTORY_ARCHIVE_BATCH_BYTES / 5));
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
        }
        ctx.close().await;
        let at = Utc::now();
        let current = ctx.capture(HistoryArchivePoint::AsOf { at }).await;
        let window = HistoryArchiveCatalogWindow::new(
            ctx.resource,
            first.valid_from(),
            current.hot().unwrap().valid_from(),
        )
        .unwrap();
        let prepared = prepare(ctx, window, TimelinePredicate::All).await;
        let result = page(ctx, &prepared, None, 10).await.unwrap();
        assert_eq!(result.examined(), 7);
        assert_eq!(result.coverage(), Coverage::BudgetLimited);
        assert!(result.rows().is_empty());
        assert!(result.next_cursor().is_none());
        assert_eq!(result.omissions()[0].interval(), window.interval());
    })
    .await;
}

#[rstest]
#[case::before_execution(false)]
#[case::between_pages(true)]
#[actix_web::test]
async fn mixed_timeline_cancellation_stops_access(#[case] after_prepare: bool) {
    with_overflow_backend(async |ctx| {
        let window = mixed_versions(ctx).await.window;
        let query = capture(ctx, window, TimelinePredicate::All).await;
        let cancel = query.cancellation();
        if after_prepare {
            let prepared = query
                .execute(&ctx.context, &ctx.subject, None)
                .await
                .unwrap();
            let first = page(ctx, &prepared, None, 1).await.unwrap();
            let cursor = first.next_cursor().unwrap();
            cancel.cancel();
            assert!(matches!(
                page(ctx, &prepared, Some(cursor), 1).await,
                Err(ApiError::Gone(_))
            ));
        } else {
            cancel.cancel();
            assert!(matches!(
                query.execute(&ctx.context, &ctx.subject, None).await,
                Err(ApiError::Gone(_))
            ));
        }
    })
    .await;
}

#[actix_web::test]
async fn mixed_timeline_preserves_open_hot_input_across_closure() {
    with_overflow_backend(async |ctx| {
        let first = ctx.closed().await;
        ctx.publish(ctx.descriptor(&first, false, vec![]).await)
            .await;
        let open = ctx
            .capture(HistoryArchivePoint::AsOf { at: Utc::now() })
            .await;
        let window =
            HistoryArchiveCatalogWindow::new(ctx.resource, first.valid_from(), Utc::now()).unwrap();
        let query = capture(ctx, window, TimelinePredicate::All).await;
        ctx.close().await;
        let prepared = query
            .execute(&ctx.context, &ctx.subject, None)
            .await
            .unwrap();
        let result = page(ctx, &prepared, None, 2).await.unwrap();
        assert_eq!(result.coverage(), Coverage::Complete);
        assert_eq!(result.rows(), &[first, open.hot().unwrap().clone()]);
        assert!(result.next_cursor().is_none());
    })
    .await;
}

#[actix_web::test]
async fn mixed_timeline_never_substitutes_an_unpublished_archive_with_a_hot_twin() {
    with_overflow_backend(async |ctx| {
        let row = ctx.closed().await;
        let root = ArchiveRoot::create();
        let destination =
            Destination::new(DestinationId::generate(), prefix("sealed-window")).unwrap();
        let store = configure(ctx, &root, &destination).await;
        ctx.publish(sealed_with_primary_twin(ctx, &destination, &store, &row).await)
            .await;
        let window = HistoryArchiveCatalogWindow::new(
            ctx.resource,
            row.valid_from(),
            row.valid_to().unwrap(),
        )
        .unwrap();
        let prepared = prepare(ctx, window, TimelinePredicate::NameEquals(prefix("absent"))).await;
        let result = page(ctx, &prepared, None, 1).await.unwrap();
        assert!(result.rows().is_empty());
        assert_eq!(result.coverage(), Coverage::Unavailable);
        assert_eq!(result.omissions()[0].interval(), window.interval());
    })
    .await;
}

#[actix_web::test]
async fn mixed_timeline_fresh_principal_lookup_preserves_the_original_deadline() {
    with_overflow_backend(async |ctx| {
        let MixedVersions { rows, window } = mixed_versions(ctx).await;
        let prepared = prepare(ctx, window, TimelinePredicate::All).await;
        let first = page(ctx, &prepared, None, 1).await.unwrap();
        let fresh = ctx
            .storage
            .get_authentication_identity(ctx.user.principal_id)
            .await
            .unwrap()
            .into_parts()
            .0;
        let more = prepared
            .page(
                &ctx.context,
                &fresh,
                None,
                first.next_cursor(),
                NonZeroUsize::new(2).unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(more.request_id(), first.request_id());
        assert_eq!(more.available_until(), first.available_until());
        assert_eq!(more.rows(), &rows[1..]);
    })
    .await;
}
