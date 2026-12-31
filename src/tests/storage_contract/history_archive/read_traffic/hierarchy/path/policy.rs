use super::super::prefix;
use super::{ApiError, ArchiveLayout, Hierarchy, Plan, Prepared, with_overflow_backend};
use crate::events::EventContext;
use crate::models::Permissions;
use crate::permissions::test_support::{MockAllowRule, MockTreetopBackend};
use crate::permissions::{ResourceFields, ResourceKind};
use hubuum_storage_core::StorageCollectionUpdate;
use std::sync::Arc;

#[actix_web::test]
async fn live_parent_rename_during_policy_check_withholds_the_entire_path() {
    with_overflow_backend(async |ctx| {
        let hierarchy = Hierarchy::create(ctx, ArchiveLayout::Default).await;
        let prepared = Prepared::read(ctx, &hierarchy, Plan::Exact).await;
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
