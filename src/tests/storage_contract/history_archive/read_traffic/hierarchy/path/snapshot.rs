use super::{
    ArchiveLayout, Hierarchy, HistoryArchiveCoverageState, Plan, Prepared, local_grant,
    with_overflow_backend,
};
use crate::models::identity::LOCAL_IDENTITY_SCOPE;
use crate::observability::tracing::test_support::TraceCapture;
use hubuum_storage_core::{
    AuthorizationDataStorage, ExecutionStorage, HistoryArchivePathCheck, HistoryArchivePathPin,
    HistoryArchiveReadWindow, HistoryArchiveRetrievalAccess, HistoryArchiveStorage,
    StorageAuthorizationGroupMembershipQuery, StorageErrorKind,
};
use opentelemetry::KeyValue;
use rstest::rstest;
use tracing::instrument::WithSubscriber;

#[rstest]
#[case::direct(Plan::Direct)]
#[case::enrolled(Plan::Exact)]
#[actix_web::test]
async fn one_path_check_covers_all_pins_without_reserving_again(#[case] plan: Plan) {
    with_overflow_backend(async |ctx| {
        let hierarchy = Hierarchy::create(ctx, ArchiveLayout::Default).await;
        let prepared = Prepared::read(ctx, &hierarchy, plan).await;
        let capture = TraceCapture::new("debug");
        let path = prepared
            .access(ctx)
            .with_subscriber(capture.dispatch())
            .await
            .unwrap();
        assert_eq!(path.coverage(), HistoryArchiveCoverageState::Complete);
        assert_eq!(path.pins().len(), hierarchy.members.len());
        path.finish_in_process(&ctx.storage).await.unwrap();

        let spans = capture.spans();
        let count = |operation: &'static str| {
            let attribute = KeyValue::new("operation", operation);
            spans
                .iter()
                .filter(|span| {
                    span.name == "storage_operation" && span.attributes.contains(&attribute)
                })
                .count()
        };
        assert_eq!(count("validate_history_archive_path"), 1);
        assert_eq!(count("reserve_history_archive_read"), 0);
    })
    .await;
}

#[actix_web::test]
async fn path_check_rejects_a_revoked_local_grant() {
    with_overflow_backend(async |ctx| {
        let hierarchy = Hierarchy::create(ctx, ArchiveLayout::Default).await;
        let prepared = Prepared::read(ctx, &hierarchy, Plan::Exact).await;
        let ids = prepared.ids.clone();
        prepared
            .access(ctx)
            .await
            .unwrap()
            .finish_in_process(&ctx.storage)
            .await
            .unwrap();

        // Inspect each original enrollment under the fixture's active reader.
        // Leave every input to the decision unchanged except the last grant.
        let mut pins = Vec::new();
        for (id, member) in ids.into_iter().zip(&hierarchy.members) {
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
            let window = HistoryArchiveReadWindow::Retrieved(snapshot.readable_until().unwrap());
            pins.push(
                HistoryArchivePathPin::new(
                    snapshot.capture(),
                    member.row.collection().name().to_owned(),
                    ctx.archive_permit.clone(),
                    Some(window),
                )
                .unwrap(),
            );
        }
        let id = ctx.user.principal_id;
        let principal = ctx.storage.get_authorization_principal(id).await.unwrap();
        let admin =
            StorageAuthorizationGroupMembershipQuery::new(id, "admin", LOCAL_IDENTITY_SCOPE);
        let check = HistoryArchivePathCheck::new(
            pins,
            principal,
            Some(admin),
            hierarchy.boundary.collection,
            hierarchy.boundary.resource,
            &ctx.storage.current_execution_scope(),
        )
        .unwrap();
        let validate = || ctx.with_archive(ctx.storage.validate_history_archive_path(&check));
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
