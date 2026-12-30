//! The first capture stores the group total. The members' own counters
//! record their contributions to that total, including discovery.
use super::{
    ApiError, ArchiveLayout, Hierarchy, HistoryArchiveCoverageState, HistoryArchivePoint,
    HistoryArchiveQuery, HistoryArchiveRetrievalAccess, HistoryArchiveStorage, HistoryArchiveView,
    ParentLink, TestContext, retry, with_overflow_backend,
};
use crate::services::archive::{HistoryArchiveAdmission, HistoryArchiveRequest};
use chrono::{Duration, Utc};
use uuid::Uuid;

enum Members {
    Enrolled,
    Direct,
}

struct Group {
    hierarchy: Hierarchy,
    ids: [Uuid; 3],
}

impl Group {
    async fn open(ctx: &mut TestContext, members: Members) -> Self {
        let hierarchy = Hierarchy::create(ctx, ArchiveLayout::Default).await;
        let leaf = &hierarchy.members[0].row;
        let mut collection = leaf.collection().id();
        let mut point = HistoryArchivePoint::Exact {
            version: leaf.identity().version(),
        };
        let until = Utc::now() + Duration::hours(1);
        let mut ids = Vec::new();
        for member in &hierarchy.members {
            let request = HistoryArchiveRequest::collection(collection, point, until);
            let request = match ids.first() {
                None => request.start_read_group(),
                Some(&root) => request.join_read_group(root).unwrap(),
            };
            let HistoryArchiveAdmission::Captured(query) =
                HistoryArchiveQuery::capture(&ctx.context, &ctx.subject, None, request)
                    .await
                    .unwrap()
            else {
                panic!("bounded grouped capture")
            };
            let id = query.id();
            if ids.is_empty() || matches!(members, Members::Enrolled) {
                member.enroll(ctx, &query).await;
            }
            ids.push(id);
            let view = query
                .execute(&ctx.context, &ctx.subject, None)
                .await
                .unwrap()
                .access(&ctx.context, &ctx.subject, None)
                .await
                .unwrap();
            member.verify(id, &view);
            collection = ParentLink::from_row(view.row().unwrap())
                .unwrap()
                .collection;
            point = HistoryArchivePoint::AsOf {
                at: leaf.valid_from(),
            };
            view.finish_in_process(&ctx.storage).await.unwrap();
        }
        Self {
            hierarchy,
            ids: ids.try_into().unwrap(),
        }
    }

    async fn check_pin(&self, ctx: &TestContext, index: usize, expected_mib: u64) {
        let snapshot = ctx
            .with_archive(ctx.storage.resume_history_archive_retrieval(
                self.ids[index],
                ctx.principal,
                HistoryArchiveRetrievalAccess::Inspect,
                &ctx.archive_permit,
            ))
            .await
            .unwrap()
            .unwrap();
        let pin = snapshot.capture();
        let original = &self.hierarchy.members[index].publication;
        assert_eq!(pin.read_budget_root(), Some(self.ids[0]));
        assert_eq!(pin.reserved_read_bytes(), expected_mib * 1024 * 1024);
        assert_eq!(pin.generation(), original.generation);
        assert_eq!(
            pin.archive().unwrap().location(),
            original.source.reference()
        );
    }

    async fn check(&self, ctx: &TestContext, expected_mib: [u64; 3]) {
        for (index, mib) in expected_mib.into_iter().enumerate() {
            self.check_pin(ctx, index, mib).await;
        }
    }

    async fn reopen(&self, ctx: &TestContext, index: usize) {
        let id = self.ids[index];
        let view = retry::resume(ctx, id).await.unwrap();
        self.hierarchy.members[index].verify(id, &view);
        view.finish_in_process(&ctx.storage).await.unwrap();
    }
}

fn assert_limited(view: &HistoryArchiveView, id: Uuid) {
    assert_eq!(view.capture_id(), id);
    assert_eq!(view.coverage(), HistoryArchiveCoverageState::BudgetLimited);
    assert!(view.row().is_none());
    assert_eq!(view.charged_read_bytes(), 0);
}

#[actix_web::test]
async fn direct_members_debit_the_original_group() {
    with_overflow_backend(async |ctx| {
        let group = Group::open(ctx, Members::Direct).await;
        // Only the root requires discovery. Each original read still costs 8 MiB.
        group.check_pin(ctx, 0, 4 + 3 * 8).await;
    })
    .await;
}

#[actix_web::test]
async fn grouped_pins_share_charges_across_relocation() {
    with_overflow_backend(async |ctx| {
        let group = Group::open(ctx, Members::Enrolled).await;
        group.check(ctx, [36, 12, 12]).await;
        group
            .hierarchy
            .relocate(ctx, ArchiveLayout::DependencyBatch)
            .await;
        for index in 0..group.ids.len() {
            group.reopen(ctx, index).await;
        }
        group.check(ctx, [60, 20, 20]).await;
    })
    .await;
}

#[actix_web::test]
async fn exhausted_group_cannot_charge_any_pin() {
    with_overflow_backend(async |ctx| {
        let group = Group::open(ctx, Members::Enrolled).await;
        for index in 0..group.ids.len() {
            group.reopen(ctx, index).await;
        }
        group.check(ctx, [60, 20, 20]).await;
        // The remaining 4 MiB cannot fund another 8 MiB attempt on any pin.
        for id in group.ids {
            let view = retry::resume(ctx, id).await.unwrap();
            assert_limited(&view, id);
            view.finish_in_process(&ctx.storage).await.unwrap();
            group.check(ctx, [60, 20, 20]).await;
        }
    })
    .await;
}

#[actix_web::test]
async fn concurrent_members_compete_for_the_last_group_read() {
    with_overflow_backend(async |ctx| {
        let group = Group::open(ctx, Members::Enrolled).await;
        group.reopen(ctx, 0).await;
        group.reopen(ctx, 0).await;
        group.check(ctx, [52, 12, 12]).await;

        let (parent, ancestor) = tokio::join!(
            Box::pin(retry::resume(ctx, group.ids[1])),
            Box::pin(retry::resume(ctx, group.ids[2])),
        );
        let mut expected = [60, 12, 12];
        let mut wins = 0;
        for (index, view) in [(1, parent.unwrap()), (2, ancestor.unwrap())] {
            if view.coverage() == HistoryArchiveCoverageState::Complete {
                group.hierarchy.members[index].verify(group.ids[index], &view);
                expected[index] += 8;
                wins += 1;
            } else {
                assert_limited(&view, group.ids[index]);
            }
            view.finish_in_process(&ctx.storage).await.unwrap();
        }
        assert_eq!(wins, 1);
        group.check(ctx, expected).await;
    })
    .await;
}

#[actix_web::test]
async fn withdrawn_root_fences_member_reads() {
    with_overflow_backend(async |ctx| {
        let group = Group::open(ctx, Members::Enrolled).await;
        HistoryArchiveQuery::cancel_retrieval(
            &ctx.context,
            &ctx.subject,
            None,
            group.ids[0],
            ctx.archive_work.as_ref().unwrap(),
        )
        .await
        .unwrap();
        // Borrow the fixture's live owner so rejection cannot strand a new execution.
        let debit = ctx
            .with_archive(ctx.storage.resume_history_archive_retrieval(
                group.ids[1],
                ctx.principal,
                HistoryArchiveRetrievalAccess::ReserveRead,
                &ctx.archive_permit,
            ))
            .await
            .map_err(ApiError::from);
        assert!(matches!(debit, Err(ApiError::ServiceUnavailable(_))));
        group.check(ctx, [36, 12, 12]).await;
    })
    .await;
}
