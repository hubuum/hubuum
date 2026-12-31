use super::super::with_overflow_backend;
use super::authorize_reader;
use hubuum_storage_core::{HistoryArchiveCoverageState, HistoryArchivePoint};
use rstest::rstest;

#[rstest]
#[case::exact(false)]
#[case::as_of(true)]
#[actix_web::test]
async fn readable_version_does_not_prove_dependency_coverage(#[case] as_of: bool) {
    with_overflow_backend(async |ctx| {
        authorize_reader(ctx).await;
        let dependency = ctx.closed().await;
        let version = dependency.identity().version();
        let root = ctx.closed().await;
        ctx.publish(ctx.descriptor(&dependency, false, vec![]).await)
            .await;
        let catalog = ctx
            .publish(ctx.descriptor(&root, false, vec![version]).await)
            .await;
        let read = async |point| {
            ctx.query(point)
                .await
                .execute(&ctx.context, &ctx.subject, None)
                .await
                .unwrap()
                .access(&ctx.context, &ctx.subject, None)
                .await
                .unwrap()
        };

        // The same reader can fetch the exact dependency from this generation.
        // Its independent capture cannot establish coverage for the root.
        let view = read(HistoryArchivePoint::Exact { version }).await;
        assert_eq!(view.generation(), catalog.generation());
        assert_eq!(view.coverage(), HistoryArchiveCoverageState::Complete);
        assert_eq!(view.row(), Some(&dependency));
        assert!(view.charged_read_bytes() > 0);
        #[cfg(unix)]
        view.finish_in_process(&ctx.storage).await.unwrap();

        let point = if as_of {
            HistoryArchivePoint::AsOf {
                at: root.valid_from(),
            }
        } else {
            HistoryArchivePoint::Exact {
                version: root.identity().version(),
            }
        };
        let root_view = read(point).await;
        assert_eq!(root_view.generation(), catalog.generation());
        assert_eq!(
            root_view.coverage(),
            HistoryArchiveCoverageState::DependencyIncomplete
        );
        assert!(root_view.row().is_none());
        assert_eq!(root_view.charged_read_bytes(), 0);
        #[cfg(unix)]
        root_view.finish_in_process(&ctx.storage).await.unwrap();
    })
    .await;
}
