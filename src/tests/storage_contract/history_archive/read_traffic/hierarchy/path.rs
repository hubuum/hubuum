//! Keep the prepared rows opaque until the caller requests the whole path.
mod policy;
mod snapshot;

use super::{
    ApiError, ArchiveLayout, Hierarchy, HistoryArchiveCoverageState, HistoryArchivePoint,
    HistoryArchiveQuery, TestContext, local_grant, retry, with_overflow_backend,
};
use crate::models::{TokenResourceScope, TokenScope};
use crate::services::archive::{
    HistoryArchiveAdmission, HistoryArchivePath, HistoryArchiveRequest, HistoryArchiveResult,
};
use chrono::{Duration, Utc};
use hubuum_storage_core::AuthorizationDataStorage;
use rstest::rstest;
use uuid::Uuid;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Plan {
    Exact,
    Direct,
    AsOf,
    OmitAncestor,
    Reversed,
    OtherGroup,
    WrongInstant,
    Exhausted,
}

struct Prepared {
    ids: Vec<Uuid>,
    leaf: HistoryArchiveResult,
    ancestors: Vec<HistoryArchiveResult>,
}

impl Prepared {
    async fn read(ctx: &TestContext, hierarchy: &Hierarchy, plan: Plan) -> Self {
        let leaf = &hierarchy.members[0].row;
        let until = Utc::now() + Duration::hours(1);
        // A distinct instant inside the same version catches implementations
        // that always substitute the start of the leaf interval.
        let at = if plan == Plan::AsOf {
            leaf.valid_from() + Duration::microseconds(1)
        } else {
            leaf.valid_from()
        };
        let mut ids = Vec::new();
        let mut results = Vec::new();
        for (index, member) in hierarchy.members.iter().enumerate() {
            if index == 2 && plan == Plan::OmitAncestor {
                break;
            }
            let point = if index == 0 && plan != Plan::AsOf {
                HistoryArchivePoint::Exact {
                    version: leaf.identity().version(),
                }
            } else if index == 2 && plan == Plan::WrongInstant {
                HistoryArchivePoint::AsOf {
                    at: at + Duration::microseconds(1),
                }
            } else {
                HistoryArchivePoint::AsOf { at }
            };
            let request =
                HistoryArchiveRequest::collection(member.row.collection().id(), point, until);
            let request = if index == 0 || (index == 2 && plan == Plan::OtherGroup) {
                request.start_read_group()
            } else {
                request.join_read_group(ids[0]).unwrap()
            };
            let HistoryArchiveAdmission::Captured(query) =
                HistoryArchiveQuery::capture(&ctx.context, &ctx.subject, None, request)
                    .await
                    .unwrap()
            else {
                panic!("expected a grouped archive capture")
            };
            ids.push(query.id());
            if plan != Plan::Direct {
                member.enroll(ctx, &query).await;
            }
            if index == 2 && plan == Plan::Exhausted {
                // Three discoveries, two reads and four retries leave 4 MiB.
                // The last ancestor cannot reserve its 8 MiB attempt.
                for _ in 0..4 {
                    let view = retry::resume(ctx, ids[0]).await.unwrap();
                    hierarchy.members[0].verify(ids[0], &view);
                    view.finish_in_process(&ctx.storage).await.unwrap();
                }
            }
            results.push(
                query
                    .execute(&ctx.context, &ctx.subject, None)
                    .await
                    .unwrap(),
            );
        }
        let leaf = results.remove(0);
        if plan == Plan::Reversed {
            results.reverse();
        }
        Self {
            ids,
            leaf,
            ancestors: results,
        }
    }

    async fn access(self, ctx: &TestContext) -> Result<HistoryArchivePath, ApiError> {
        HistoryArchivePath::access(&ctx.context, &ctx.subject, None, self.leaf, self.ancestors)
            .await
    }
}

#[rstest]
#[case::exact(Plan::Exact)]
#[case::without_subscription(Plan::Direct)]
#[case::as_of(Plan::AsOf)]
#[actix_web::test]
async fn access_preserves_the_historical_path_after_relocation(#[case] plan: Plan) {
    with_overflow_backend(async |ctx| {
        let hierarchy = Hierarchy::create(ctx, ArchiveLayout::Default).await;
        let prepared = Prepared::read(ctx, &hierarchy, plan).await;
        hierarchy
            .relocate(ctx, ArchiveLayout::DependencyBatch)
            .await;
        let path = prepared.access(ctx).await.unwrap();
        assert_eq!(path.coverage(), HistoryArchiveCoverageState::Complete);
        assert!(
            path.rows()
                .eq(hierarchy.members.iter().map(|member| &member.row))
        );
        path.finish_in_process(&ctx.storage).await.unwrap();
    })
    .await;
}

#[rstest]
#[case::truncated(Plan::OmitAncestor, HistoryArchiveCoverageState::DependencyIncomplete)]
#[case::reversed(Plan::Reversed, HistoryArchiveCoverageState::DependencyIncomplete)]
#[case::other_group(Plan::OtherGroup, HistoryArchiveCoverageState::DependencyIncomplete)]
#[case::wrong_instant(Plan::WrongInstant, HistoryArchiveCoverageState::DependencyIncomplete)]
#[case::exhausted(Plan::Exhausted, HistoryArchiveCoverageState::BudgetLimited)]
#[actix_web::test]
async fn incomplete_path_withholds_every_row(
    #[case] plan: Plan,
    #[case] expected: HistoryArchiveCoverageState,
) {
    with_overflow_backend(async |ctx| {
        let hierarchy = Hierarchy::create(ctx, ArchiveLayout::Default).await;
        let prepared = Prepared::read(ctx, &hierarchy, plan).await;
        let path = prepared.access(ctx).await.unwrap();
        assert_eq!(path.coverage(), expected);
        assert!(path.pins().is_empty());
        assert_eq!(path.rows().count(), 0);
        path.finish_in_process(&ctx.storage).await.unwrap();
    })
    .await;
}

#[actix_web::test]
async fn fresh_readers_reopen_the_same_complete_path() {
    with_overflow_backend(async |ctx| {
        let hierarchy = Hierarchy::create(ctx, ArchiveLayout::Default).await;
        let first = Prepared::read(ctx, &hierarchy, Plan::Exact).await;
        let ids = first.ids.clone();
        first
            .access(ctx)
            .await
            .unwrap()
            .finish_in_process(&ctx.storage)
            .await
            .unwrap();
        hierarchy
            .relocate(ctx, ArchiveLayout::DependencyBatch)
            .await;
        let leaf = retry::prepare_retry(ctx, ids[0]).await.unwrap();
        let mut ancestors = Vec::new();
        for &id in &ids[1..] {
            ancestors.push(retry::prepare_retry(ctx, id).await.unwrap());
        }
        let path = HistoryArchivePath::access(&ctx.context, &ctx.subject, None, leaf, ancestors)
            .await
            .unwrap();
        assert_eq!(path.coverage(), HistoryArchiveCoverageState::Complete);
        for (view, member) in path.pins().iter().zip(&hierarchy.members) {
            member.verify(view.capture_id(), view);
        }
        assert!(path.pins().iter().map(|v| v.capture_id()).eq(ids));
        path.finish_in_process(&ctx.storage).await.unwrap();
    })
    .await;
}

#[actix_web::test]
async fn token_must_cover_the_last_ancestor() {
    with_overflow_backend(async |ctx| {
        let hierarchy = Hierarchy::create(ctx, ArchiveLayout::Default).await;
        let prepared = Prepared::read(ctx, &hierarchy, Plan::Exact).await;
        let descendants = hierarchy.members[..2]
            .iter()
            .map(|member| TokenResourceScope::Collection(member.row.collection().id()))
            .collect();
        let scope = TokenScope::from_stored_parts(None, Some(descendants)).unwrap();
        let denied = HistoryArchivePath::access(
            &ctx.context,
            &ctx.subject,
            Some(&scope),
            prepared.leaf,
            prepared.ancestors,
        )
        .await;
        assert!(matches!(denied, Err(ApiError::Forbidden(_))));
    })
    .await;
}

#[actix_web::test]
async fn path_rechecks_ancestor_access_after_preparation() {
    with_overflow_backend(async |ctx| {
        let hierarchy = Hierarchy::create(ctx, ArchiveLayout::Default).await;
        let prepared = Prepared::read(ctx, &hierarchy, Plan::Exact).await;
        // Only the last ancestor loses its grant.
        ctx.storage
            .revoke_local_collection_grant(local_grant(ctx))
            .await
            .unwrap()
            .into_value();
        assert!(matches!(
            prepared.access(ctx).await,
            Err(ApiError::Forbidden(_))
        ));
    })
    .await;
}

#[rstest]
#[case::leaf(0)]
#[case::ancestor(2)]
#[actix_web::test]
async fn withdrawn_path_member_blocks_access(#[case] index: usize) {
    with_overflow_backend(async |ctx| {
        let hierarchy = Hierarchy::create(ctx, ArchiveLayout::Default).await;
        let prepared = Prepared::read(ctx, &hierarchy, Plan::Exact).await;
        HistoryArchiveQuery::cancel_retrieval(
            &ctx.context,
            &ctx.subject,
            None,
            prepared.ids[index],
            ctx.archive_work.as_ref().unwrap(),
        )
        .await
        .unwrap();
        assert!(prepared.access(ctx).await.is_err());
    })
    .await;
}
