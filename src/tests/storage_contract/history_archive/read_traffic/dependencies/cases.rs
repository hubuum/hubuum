use super::super::super::with_overflow_backend;
use super::super::{grant_on, local_grant};
use super::*;
use crate::services::archive::HistoryArchivePath;
use hubuum_storage_core::AuthorizationDataStorage;
use rstest::rstest;

#[rstest]
#[case::exact(false)]
#[case::as_of(true)]
#[actix_web::test]
async fn grouped_dependencies_survive_relocation_and_retry(#[case] as_of: bool) {
    with_overflow_backend(async |ctx| {
        let hierarchy = Hierarchy::linked(ctx, CHAIN).await;
        let first = Prepared::read(ctx, &hierarchy, as_of).await;
        let ids = first.ids.clone();
        hierarchy
            .relocate(ctx, ArchiveLayout::DependencyBatch)
            .await;
        let graph = first.access(ctx).await.unwrap();
        assert_eq!(graph.coverage(), HistoryArchiveCoverageState::Complete);
        assert!(graph.rows().eq(hierarchy.members.iter().map(|m| &m.row)));
        graph.finish_in_process(&ctx.storage).await.unwrap();

        let graph = Prepared::retry(ctx, &ids).await.access(ctx).await.unwrap();
        assert!(graph.pins().iter().map(|pin| pin.capture_id()).eq(ids));
        assert!(graph.rows().eq(hierarchy.members.iter().map(|m| &m.row)));
        graph.finish_in_process(&ctx.storage).await.unwrap();
    })
    .await;
}

#[actix_web::test]
async fn shared_dependency_is_resolved_once_by_version_in_any_order() {
    with_overflow_backend(async |ctx| {
        let hierarchy = Hierarchy::linked(ctx, [&[1, 2], &[2], &[]]).await;
        let mut prepared = Prepared::direct(ctx, &hierarchy, false).await;
        prepared.dependencies.reverse();
        let graph = prepared.access(ctx).await.unwrap();
        assert_eq!(
            graph.available_until(),
            Some(graph.pins()[1].available_until())
        );
        assert!(graph.pins()[1].available_until() < graph.pins()[0].available_until());
        assert!(
            graph
                .rows()
                .eq([0, 2, 1].map(|index| &hierarchy.members[index].row))
        );
        graph.finish_in_process(&ctx.storage).await.unwrap();
    })
    .await;
}

const CYCLE: [&[usize]; 3] = [&[1], &[2], &[1]];
const CYCLE_TO_ROOT: [&[usize]; 3] = [&[1], &[2], &[0]];
const UNREFERENCED: [&[usize]; 3] = [&[1], &[], &[]];

#[rstest]
#[case::cycle(CYCLE)]
#[case::cycle_to_root(CYCLE_TO_ROOT)]
#[case::unreferenced(UNREFERENCED)]
#[actix_web::test]
async fn invalid_dependency_graph_withholds_all_evidence(#[case] edges: [&[usize]; 3]) {
    with_overflow_backend(async |ctx| {
        let hierarchy = Hierarchy::linked(ctx, edges).await;
        let graph = Prepared::direct(ctx, &hierarchy, false)
            .await
            .access(ctx)
            .await
            .unwrap();
        assert_eq!(
            graph.coverage(),
            HistoryArchiveCoverageState::DependencyIncomplete
        );
        assert!(graph.pins().is_empty());
        assert_eq!(graph.available_until(), None);
        assert_eq!(graph.rows().count(), 0);
        graph.finish_in_process(&ctx.storage).await.unwrap();
    })
    .await;
}

#[actix_web::test]
async fn matching_as_of_row_cannot_replace_an_exact_dependency() {
    with_overflow_backend(async |ctx| {
        let hierarchy = Hierarchy::linked(ctx, CHAIN).await;
        let graph = Prepared::with_as_of_dependency(ctx, &hierarchy)
            .await
            .access(ctx)
            .await
            .unwrap();
        assert_eq!(
            graph.coverage(),
            HistoryArchiveCoverageState::DependencyIncomplete
        );
        assert!(graph.pins().is_empty());
        graph.finish_in_process(&ctx.storage).await.unwrap();
    })
    .await;
}

#[actix_web::test]
async fn repeated_exact_version_from_a_distinct_capture_is_ambiguous() {
    with_overflow_backend(async |ctx| {
        let hierarchy = Hierarchy::linked(ctx, CHAIN).await;
        let mut prepared = Prepared::direct(ctx, &hierarchy, false).await;
        let row = &hierarchy.members[2].row;
        let request = HistoryArchiveRequest::collection(
            row.collection().id(),
            HistoryArchivePoint::Exact {
                version: row.identity().version(),
            },
            Utc::now() + Duration::minutes(30),
        )
        .join_read_group(prepared.ids[0])
        .unwrap();
        let HistoryArchiveAdmission::Captured(other) =
            HistoryArchiveQuery::capture(&ctx.context, &ctx.subject, None, request)
                .await
                .unwrap()
        else {
            panic!("expected an additional capture")
        };
        assert_ne!(other.id(), prepared.ids[2]);
        prepared.dependencies.push(
            other
                .execute(&ctx.context, &ctx.subject, None)
                .await
                .unwrap(),
        );
        let graph = prepared.access(ctx).await.unwrap();
        assert_eq!(
            graph.coverage(),
            HistoryArchiveCoverageState::DependencyIncomplete
        );
        assert!(graph.pins().is_empty());
        graph.finish_in_process(&ctx.storage).await.unwrap();
    })
    .await;
}

#[actix_web::test]
async fn dependency_retry_exhaustion_withholds_prepared_versions() {
    with_overflow_backend(async |ctx| {
        let hierarchy = Hierarchy::linked(ctx, CHAIN).await;
        let first = Prepared::read(ctx, &hierarchy, false).await;
        let ids = first.ids.clone();
        first
            .access(ctx)
            .await
            .unwrap()
            .finish_in_process(&ctx.storage)
            .await
            .unwrap();
        // Three discoveries and two complete passes account for 60 MiB.
        let second = Prepared::retry(ctx, &ids).await.access(ctx).await.unwrap();
        assert_eq!(second.coverage(), HistoryArchiveCoverageState::Complete);
        second.finish_in_process(&ctx.storage).await.unwrap();
        let rejected = Prepared::retry(ctx, &ids).await.access(ctx).await.unwrap();
        assert_eq!(
            rejected.coverage(),
            HistoryArchiveCoverageState::BudgetLimited
        );
        assert!(rejected.pins().is_empty());
        rejected.finish_in_process(&ctx.storage).await.unwrap();
    })
    .await;
}

#[actix_web::test]
async fn missing_transitive_dependency_blocks_the_root() {
    with_overflow_backend(async |ctx| {
        let hierarchy = Hierarchy::linked(ctx, CHAIN).await;
        let mut prepared = Prepared::read(ctx, &hierarchy, false).await;
        let omitted = prepared.dependencies.pop().unwrap();
        let graph = prepared.access(ctx).await.unwrap();
        assert_eq!(
            graph.coverage(),
            HistoryArchiveCoverageState::DependencyIncomplete
        );
        assert!(graph.pins().is_empty());
        graph.finish_in_process(&ctx.storage).await.unwrap();
        omitted
            .access(&ctx.context, &ctx.subject, None)
            .await
            .unwrap()
            .finish_in_process(&ctx.storage)
            .await
            .unwrap();
    })
    .await;
}

#[actix_web::test]
async fn standalone_access_withholds_a_verified_dependent_frame() {
    with_overflow_backend(async |ctx| {
        let hierarchy = Hierarchy::linked(ctx, CHAIN).await;
        let prepared = Prepared::read(ctx, &hierarchy, false).await;
        let view = prepared
            .root
            .access(&ctx.context, &ctx.subject, None)
            .await
            .unwrap();
        assert!(view.charged_read_bytes() > 0);
        assert_eq!(
            view.coverage(),
            HistoryArchiveCoverageState::DependencyIncomplete
        );
        assert!(view.row().is_none());
        view.finish_in_process(&ctx.storage).await.unwrap();
        for dependency in prepared.dependencies {
            dependency
                .access(&ctx.context, &ctx.subject, None)
                .await
                .unwrap()
                .finish_in_process(&ctx.storage)
                .await
                .unwrap();
        }
    })
    .await;
}

#[actix_web::test]
async fn parent_links_cannot_authorize_descriptor_dependencies() {
    with_overflow_backend(async |ctx| {
        let hierarchy = Hierarchy::linked(ctx, CHAIN).await;
        let prepared = Prepared::direct(ctx, &hierarchy, false).await;
        let path = HistoryArchivePath::access(
            &ctx.context,
            &ctx.subject,
            None,
            prepared.root,
            prepared.dependencies,
        )
        .await
        .unwrap();
        assert_eq!(
            path.coverage(),
            HistoryArchiveCoverageState::DependencyIncomplete
        );
        assert!(path.pins().is_empty());
        path.finish_in_process(&ctx.storage).await.unwrap();
    })
    .await;
}

#[actix_web::test]
async fn revoked_transitive_dependency_blocks_the_whole_group() {
    with_overflow_backend(async |ctx| {
        let hierarchy = Hierarchy::linked(ctx, CHAIN).await;
        let prepared = Prepared::read(ctx, &hierarchy, false).await;
        // Preserve read access to the first two versions after revocation.
        ctx.storage
            .apply_local_collection_grant(grant_on(ctx, hierarchy.members[1].row.collection().id()))
            .await
            .unwrap()
            .into_value();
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

#[actix_web::test]
async fn withdrawn_dependency_blocks_the_whole_group() {
    with_overflow_backend(async |ctx| {
        let hierarchy = Hierarchy::linked(ctx, CHAIN).await;
        let prepared = Prepared::read(ctx, &hierarchy, false).await;
        HistoryArchiveQuery::cancel_retrieval(
            &ctx.context,
            &ctx.subject,
            None,
            prepared.ids[1],
            ctx.archive_work.as_ref().unwrap(),
        )
        .await
        .unwrap();
        assert!(prepared.access(ctx).await.is_err());
    })
    .await;
}
