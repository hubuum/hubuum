//! A saved result belongs to a principal, never to a process or bearer token.
use super::*;
use crate::tests::storage_contract::history_archive::retrieval::task_reader_context;
use uuid::Uuid;

#[actix_web::test]
async fn another_runtime_continues_the_original_mixed_window() {
    with_overflow_backend(async |ctx| {
        let MixedVersions { rows, window } = mixed_versions(ctx).await;
        let prepared = prepare(ctx, window, TimelinePredicate::All).await;
        let first = page(ctx, &prepared, None, 1).await.unwrap();
        let encoded = serde_json::to_vec(first.next_cursor().unwrap()).unwrap();
        let deadline = first.available_until();
        let id = first.request_id();
        let receipt = prepared
            .checkpoint(&ctx.context, &ctx.subject, None)
            .await
            .unwrap();
        assert_eq!(receipt.request_id(), id);
        assert_eq!(receipt.available_until(), deadline);

        let runtime = ctx.storage.register_runtime().await.unwrap();
        let fresh =
            task_reader_context(ctx, ctx.storage.clone().with_runtime_owner(runtime.owner()));
        let subject = ctx
            .storage
            .get_authentication_identity(ctx.user.principal_id)
            .await
            .unwrap()
            .into_parts()
            .0;
        let cursor: TimelineCursor = serde_json::from_slice(&encoded).unwrap();
        let restored = PreparedTimeline::reopen(&fresh, &subject, None, id)
            .await
            .unwrap();
        let tail = restored
            .page(
                &fresh,
                &subject,
                None,
                Some(&cursor),
                NonZeroUsize::new(2).unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(tail.rows(), &rows[1..]);
        assert_eq!(tail.request_id(), id);
        assert_eq!(tail.available_until(), deadline);
        assert!(tail.next_cursor().is_none());
        restored.finish_in_process().await.unwrap();
        ctx.storage.unregister_runtime(runtime).await.unwrap();
    })
    .await;
}

#[actix_web::test]
async fn a_forged_continuation_cannot_skip_rows_or_fabricate_an_empty_page() {
    with_overflow_backend(async |ctx| {
        let window = mixed_versions(ctx).await.window;
        let prepared = prepare(ctx, window, TimelinePredicate::All).await;
        let token = serde_json::from_value(json!(Uuid::new_v4())).unwrap();
        assert!(matches!(
            page(ctx, &prepared, Some(&token), 2).await,
            Err(ApiError::Conflict(_))
        ));
        prepared.finish_in_process().await.unwrap();
    })
    .await;
}

#[derive(Clone, Copy)]
enum Filter {
    NoMatch,
    ExcludedLast,
    Uncovered,
}

#[rstest]
#[case::complete_empty(Filter::NoMatch)]
#[case::historical_name(Filter::ExcludedLast)]
#[case::uncovered_prefix(Filter::Uncovered)]
#[actix_web::test]
async fn reopening_preserves_filter_and_coverage(#[case] filter: Filter) {
    with_overflow_backend(async |ctx| {
        let MixedVersions { rows, window } = mixed_versions(ctx).await;
        let window = if matches!(filter, Filter::Uncovered) {
            HistoryArchiveCatalogWindow::new(
                ctx.resource,
                window.interval().start - TimeDelta::seconds(1),
                window.interval().end,
            )
            .unwrap()
        } else {
            window
        };
        let name = if matches!(filter, Filter::ExcludedLast) {
            rows[0].collection().name().to_owned()
        } else {
            prefix("absent")
        };
        let prepared = prepare(ctx, window, TimelinePredicate::NameEquals(name)).await;
        let receipt = prepared
            .checkpoint(&ctx.context, &ctx.subject, None)
            .await
            .unwrap();
        let reopened =
            PreparedTimeline::reopen(&ctx.context, &ctx.subject, None, receipt.request_id())
                .await
                .unwrap();
        let page = page(ctx, &reopened, None, 3).await.unwrap();
        assert_eq!(page.window(), window);
        assert!(page.next_cursor().is_none());
        match filter {
            Filter::ExcludedLast => assert_eq!(page.rows(), &rows[..2]),
            Filter::NoMatch => {
                assert!(page.rows().is_empty());
                assert_eq!(page.coverage(), Coverage::Complete);
            }
            Filter::Uncovered => {
                assert!(page.rows().is_empty());
                assert_eq!(page.coverage(), Coverage::Unavailable);
                assert_eq!(
                    page.omissions()[0].interval(),
                    window.interval().start..rows[0].valid_from()
                );
            }
        }
        reopened.finish_in_process().await.unwrap();
    })
    .await;
}

#[actix_web::test]
async fn checkpoint_cannot_be_opened_by_another_reader_of_the_same_collection() {
    with_overflow_backend(async |ctx| {
        let window = mixed_versions(ctx).await.window;
        let prepared = prepare(ctx, window, TimelinePredicate::All).await;
        let saved = prepared
            .checkpoint(&ctx.context, &ctx.subject, None)
            .await
            .unwrap();
        let other = owner_user(&ctx.storage, &ctx.fixture).await;
        let subject = ctx
            .storage
            .get_authentication_identity(other.principal_id)
            .await
            .unwrap()
            .into_parts()
            .0;
        let attempt =
            PreparedTimeline::reopen(&ctx.context, &subject, None, saved.request_id()).await;
        delete_backend_user(&ctx.storage, other).await;
        assert!(matches!(attempt, Err(ApiError::NotFound(_))));
    })
    .await;
}

#[derive(Clone, Copy)]
enum Invalidate {
    Grant,
    Catalog,
}

#[rstest]
#[case::revoked(Invalidate::Grant)]
#[case::reassigned(Invalidate::Catalog)]
#[actix_web::test]
async fn a_saved_window_loses_access_before_the_next_page(#[case] invalidate: Invalidate) {
    with_overflow_backend(async |ctx| {
        authorize_reader(ctx).await;
        let MixedVersions { rows, window } = mixed_versions(ctx).await;
        let prepared = prepare(ctx, window, TimelinePredicate::All).await;
        let saved = prepared
            .checkpoint(&ctx.context, &ctx.subject, None)
            .await
            .unwrap();
        let open =
            || PreparedTimeline::reopen(&ctx.context, &ctx.subject, None, saved.request_id());
        let opened = open().await.unwrap();
        let first = page(ctx, &opened, None, 1).await.unwrap();
        let cursor = first.next_cursor().unwrap();
        match invalidate {
            Invalidate::Grant => {
                ctx.storage
                    .revoke_local_collection_grant(local_grant(ctx))
                    .await
                    .unwrap()
                    .into_value();
            }
            Invalidate::Catalog => {
                ctx.publish(ctx.descriptor(&rows[2], false, vec![]).await)
                    .await;
            }
        }
        let expected = |error| match invalidate {
            Invalidate::Grant => matches!(error, ApiError::Forbidden(_)),
            Invalidate::Catalog => matches!(error, ApiError::Conflict(_)),
        };
        assert!(
            page(ctx, &opened, Some(cursor), 1)
                .await
                .is_err_and(expected)
        );
        assert!(open().await.is_err_and(expected));
        opened.finish_in_process().await.unwrap();
    })
    .await;
}
