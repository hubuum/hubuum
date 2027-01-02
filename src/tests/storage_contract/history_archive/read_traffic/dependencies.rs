//! Prepare linked collection versions without releasing individual rows.
mod cases;
mod traffic;

use super::hierarchy::Hierarchy;
use super::{
    ApiError, ArchiveLayout, HistoryArchiveCoverageState, HistoryArchivePoint, TestContext, retry,
};
use crate::services::archive::{
    HistoryArchiveAdmission, HistoryArchiveDependencies, HistoryArchiveQuery,
    HistoryArchiveRequest, HistoryArchiveResult,
};
use chrono::{Duration, Utc};
use uuid::Uuid;

const CHAIN: [&[usize]; 3] = [&[1], &[2], &[]];

struct Prepared {
    ids: Vec<Uuid>,
    root: HistoryArchiveResult,
    dependencies: Vec<HistoryArchiveResult>,
    discovery_bytes: usize,
}

enum Plan {
    Enrolled,
    Direct,
    AsOfDependency,
}

impl Prepared {
    async fn read(ctx: &TestContext, hierarchy: &Hierarchy, as_of: bool) -> Self {
        Self::prepare(ctx, hierarchy, as_of, Plan::Enrolled).await
    }

    async fn direct(ctx: &TestContext, hierarchy: &Hierarchy, as_of: bool) -> Self {
        Self::prepare(ctx, hierarchy, as_of, Plan::Direct).await
    }

    async fn with_as_of_dependency(ctx: &TestContext, hierarchy: &Hierarchy) -> Self {
        Self::prepare(ctx, hierarchy, false, Plan::AsOfDependency).await
    }

    async fn prepare(ctx: &TestContext, hierarchy: &Hierarchy, as_of: bool, plan: Plan) -> Self {
        let until = Utc::now() + Duration::hours(1);
        let mut ids = Vec::new();
        let mut results = Vec::new();
        let mut discovery_bytes = 0;
        for (index, member) in hierarchy.members.iter().enumerate() {
            let row = &member.row;
            let point =
                if (index == 0 && as_of) || (index == 2 && matches!(plan, Plan::AsOfDependency)) {
                    HistoryArchivePoint::AsOf {
                        at: row.valid_from(),
                    }
                } else {
                    HistoryArchivePoint::Exact {
                        version: row.identity().version(),
                    }
                };
            let request = HistoryArchiveRequest::collection(
                row.collection().id(),
                point,
                until - Duration::minutes(index as i64),
            );
            let request = match ids.first() {
                None => request.start_read_group(),
                Some(&root) => request.join_read_group(root).unwrap(),
            };
            let HistoryArchiveAdmission::Captured(query) =
                HistoryArchiveQuery::capture(&ctx.context, &ctx.subject, None, request)
                    .await
                    .unwrap()
            else {
                panic!("expected a grouped dependency capture")
            };
            ids.push(query.id());
            if !matches!(plan, Plan::Direct) {
                discovery_bytes += member.enroll(ctx, &query).await;
            }
            results.push(
                query
                    .execute(&ctx.context, &ctx.subject, None)
                    .await
                    .unwrap(),
            );
        }
        Self {
            ids,
            root: results.remove(0),
            dependencies: results,
            discovery_bytes,
        }
    }

    async fn retry(ctx: &TestContext, ids: &[Uuid]) -> Self {
        let root = retry::prepare_retry(ctx, ids[0]).await.unwrap();
        let mut dependencies = Vec::new();
        for &id in &ids[1..] {
            dependencies.push(retry::prepare_retry(ctx, id).await.unwrap());
        }
        Self {
            ids: ids.to_vec(),
            root,
            dependencies,
            discovery_bytes: 0,
        }
    }

    async fn access(self, ctx: &TestContext) -> Result<HistoryArchiveDependencies, ApiError> {
        HistoryArchiveDependencies::access(
            &ctx.context,
            &ctx.subject,
            None,
            self.root,
            self.dependencies,
        )
        .await
    }
}
