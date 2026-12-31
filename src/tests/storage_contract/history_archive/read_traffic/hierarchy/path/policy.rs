use super::super::prefix;
use super::{
    ApiError, ArchiveLayout, Hierarchy, Plan, Prepared, TestContext, with_overflow_backend,
};
use crate::events::EventContext;
use crate::models::Permissions;
use crate::permissions::test_support::{MockAllowRule, MockTreetopBackend};
use crate::permissions::{ResourceFields, ResourceKind};
use hubuum_storage_core::{
    HistoryArchiveRetrievalAccess, HistoryArchiveRetrievalState, HistoryArchiveStorage,
    StorageCollectionUpdate,
};
use std::sync::Arc;
use tokio::sync::oneshot;

fn allow_original_names(ctx: &TestContext, hierarchy: &Hierarchy) -> Arc<MockTreetopBackend> {
    let policy = Arc::new(MockTreetopBackend::new());
    for member in &hierarchy.members {
        let collection = member.row.collection();
        policy.add_rule(MockAllowRule {
            group_id: ctx.fixture.owned_group.as_ref().unwrap().id().id(),
            action: Permissions::ReadCollection,
            resource_kind: ResourceKind::Collection,
            resource_id: Some(collection.id().id()),
            attrs: ResourceFields {
                name: Some(collection.name().to_owned()),
                ..Default::default()
            },
        });
    }
    policy
}

#[actix_web::test]
async fn live_parent_rename_during_policy_check_withholds_the_entire_path() {
    with_overflow_backend(async |ctx| {
        let hierarchy = Hierarchy::create(ctx, ArchiveLayout::Default).await;
        let prepared = Prepared::read(ctx, &hierarchy, Plan::Exact).await;
        let policy = allow_original_names(ctx, &hierarchy);
        // The policy will allow every submitted name. The live parent changes
        // after the batch was constructed and before the decisions return.
        let parent = hierarchy.members[1].row.collection().id();
        let collections = ctx.storage.collection_store();
        policy.set_authorization_hook(move || async move {
            collections
                .update_collection(
                    parent,
                    StorageCollectionUpdate::new(Some(prefix("renamed")), None),
                    &EventContext::system(),
                )
                .await
                .unwrap()
                .into_value();
        });
        ctx.context.replace_permission_backend(policy.clone());
        let result = prepared.access(ctx).await;
        assert_eq!(
            policy.authorization_batch_sizes(),
            [2 * hierarchy.members.len()]
        );
        assert!(matches!(result, Err(ApiError::NotFound(_))));
    })
    .await;
}

#[actix_web::test]
async fn withdrawal_during_path_authorization_blocks_the_whole_path() {
    with_overflow_backend(async |ctx| {
        let hierarchy = Hierarchy::create(ctx, ArchiveLayout::Default).await;
        let prepared = Prepared::read(ctx, &hierarchy, Plan::Exact).await;
        let middle = prepared.ids[1];
        let policy = allow_original_names(ctx, &hierarchy);
        let (checking, checked) = oneshot::channel();
        let (release, released) = oneshot::channel();
        policy.set_authorization_hook(move || async move {
            checking.send(()).unwrap();
            released.await.unwrap();
        });
        ctx.context.replace_permission_backend(policy.clone());

        // Pause the one batch after the first inspection. The withdrawal
        // must be able to commit under a different registered reader.
        let access = prepared.access(ctx);
        tokio::pin!(access);
        tokio::select! {
            _ = &mut access => panic!("access finished before the policy check"),
            reached = checked => reached.unwrap(),
        }
        let withdrawn = ctx
            .with_archive(ctx.storage.resume_history_archive_retrieval(
                middle,
                ctx.principal,
                HistoryArchiveRetrievalAccess::Withdraw,
                &ctx.archive_permit,
            ))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(withdrawn.state(), HistoryArchiveRetrievalState::Withdrawn);
        release.send(()).unwrap();
        assert!(access.await.is_err());
        assert_eq!(
            policy.authorization_batch_sizes(),
            [2 * hierarchy.members.len()]
        );
    })
    .await;
}
