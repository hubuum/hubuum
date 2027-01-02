use super::*;
use crate::services::history::segments::SegmentTimelineBudget;
use crate::test_support::archive_test_runtime_database_url;

mod mixed;
mod traffic;

#[rstest]
#[case::original_assignment(false, false)]
#[case::across_destinations(true, false)]
#[case::filtered_across_destinations(true, true)]
#[actix_web::test]
async fn catalog_timeline_reads_the_original_assignments_once(
    #[case] current: bool,
    #[case] filtered: bool,
) {
    with_overflow_backend(async |ctx| {
        let rows = [ctx.closed().await, ctx.closed().await, ctx.closed().await];
        let root = ArchiveRoot::create();
        let destination = Destination::new(DestinationId::generate(), prefix("timeline")).unwrap();
        let filesystem = configure(ctx, &root, &destination).await;
        let original_rows = [rows[2].clone(), rows[0].clone(), rows[1].clone()];
        publish_shared_segment_to(ctx, &original_rows, &filesystem, &destination).await;
        let original = ctx
            .with_archive(
                ctx.storage
                    .history_archive_catalog(ctx.resource, &ctx.archive_permit),
            )
            .await
            .unwrap();
        let window = HistoryArchiveCatalogWindow::new(
            ctx.resource,
            rows[0].valid_from(),
            rows[2].valid_to().unwrap(),
        )
        .unwrap();
        let original_plan = window.plan(&original).unwrap();
        let relocated = ctx
            .publish(ctx.descriptor(&rows[1], false, vec![]).await)
            .await;
        let plan = if current {
            window.plan(&relocated).unwrap()
        } else {
            original_plan
        };
        let mut budget = SegmentTimelineBudget::default();
        let result = ctx
            .with_archive(ctx.context.history_archive_readers().read_catalog_window(
                &plan,
                &mut budget,
                |record| {
                    Ok(!filtered || record.interval().version() == rows[1].identity().version())
                },
            ))
            .await
            .unwrap();
        assert_eq!(
            result.generation(),
            if current {
                relocated.generation()
            } else {
                original.generation()
            }
        );
        assert_eq!(result.examined_members(), 3);
        assert_eq!(budget.examined(), 3);
        let expected: Vec<_> = rows
            .iter()
            .filter(|row| !filtered || row.identity() == rows[1].identity())
            .map(|row| row.identity().version())
            .collect();
        assert_eq!(
            result
                .rows()
                .iter()
                .map(|frame| frame.interval().version())
                .collect::<Vec<_>>(),
            expected
        );
    })
    .await;
}

#[actix_web::test]
async fn catalog_timeline_rejects_corruption_even_when_the_predicate_matches_nothing() {
    with_overflow_backend(async |ctx| {
        let row = ctx.closed().await;
        let descriptor = ctx.descriptor(&row, true, vec![]).await;
        let catalog = ctx.publish(descriptor).await;
        let window = HistoryArchiveCatalogWindow::new(
            ctx.resource,
            row.valid_from(),
            row.valid_to().unwrap(),
        )
        .unwrap();
        let plan = window.plan(&catalog).unwrap();
        let result = ctx
            .with_archive(ctx.context.history_archive_readers().read_catalog_window(
                &plan,
                &mut SegmentTimelineBudget::default(),
                |_| panic!("corrupt frames cannot enter the predicate"),
            ))
            .await;
        assert!(matches!(result, Err(ArtifactError::Corrupt(_))));
    })
    .await;
}

#[actix_web::test]
async fn catalog_timeline_filter_preserves_missing_dependency_evidence() {
    with_overflow_backend(async |ctx| {
        let row = ctx.closed().await;
        let dependency = VersionIdentity::generate();
        let catalog = ctx
            .publish(ctx.descriptor(&row, false, vec![dependency]).await)
            .await;
        let window = HistoryArchiveCatalogWindow::new(
            ctx.resource,
            row.valid_from(),
            row.valid_to().unwrap(),
        )
        .unwrap();
        let plan = window.plan(&catalog).unwrap();
        let mut budget = SegmentTimelineBudget::default();
        let verified = ctx
            .with_archive(ctx.context.history_archive_readers().read_catalog_window(
                &plan,
                &mut budget,
                |_| Ok(false),
            ))
            .await
            .unwrap();
        assert!(verified.rows().is_empty());
        assert!(
            verified
                .required_dependencies()
                .iter()
                .copied()
                .eq([dependency])
        );
        assert_eq!(budget.examined(), 2);
    })
    .await;
}

#[actix_web::test]
async fn catalog_timeline_preserves_an_unavailable_original_after_relocation() {
    with_overflow_backend(async |ctx| {
        let row = ctx.closed().await;
        let root = ArchiveRoot::create();
        let destination =
            Destination::new(DestinationId::generate(), prefix("sealed-timeline")).unwrap();
        let filesystem = configure(ctx, &root, &destination).await;
        let sealed = sealed_with_primary_twin(ctx, &destination, &filesystem, &row).await;
        let original = ctx.publish(sealed).await;
        let window = HistoryArchiveCatalogWindow::new(
            ctx.resource,
            row.valid_from(),
            row.valid_to().unwrap(),
        )
        .unwrap();
        let plan = window.plan(&original).unwrap();
        ctx.publish(ctx.descriptor(&row, false, vec![]).await).await;
        let result = ctx
            .with_archive(ctx.context.history_archive_readers().read_catalog_window(
                &plan,
                &mut SegmentTimelineBudget::default(),
                |_| Ok(true),
            ))
            .await;
        assert!(matches!(
            result,
            Err(ArtifactError::NotFound | ArtifactError::Conflict(_))
        ));
    })
    .await;
}

#[actix_web::test]
#[ignore = "Archive timeline traffic diagnostic on isolated PostgreSQL and filesystem stores"]
async fn postgres_catalog_timeline_read_traffic() {
    let url = archive_test_runtime_database_url();
    with_isolated_archive_backend(StorageBackendKind::Postgres, &url, measure_timeline_traffic)
        .await;
}

async fn measure_timeline_traffic(ctx: &mut TestContext) {
    let rows = super::super::read_traffic::publish_collection_segment(ctx, None).await;
    let root = ArchiveRoot::create();
    let destination =
        Destination::new(DestinationId::generate(), prefix("timeline-traffic")).unwrap();
    let filesystem = configure(ctx, &root, &destination).await;
    let moved: Vec<_> = rows.iter().step_by(2).cloned().collect();
    publish_shared_segment_to(ctx, &moved, &filesystem, &destination).await;
    let catalog = ctx
        .with_archive(
            ctx.storage
                .history_archive_catalog(ctx.resource, &ctx.archive_permit),
        )
        .await
        .unwrap();
    let window = HistoryArchiveCatalogWindow::new(
        ctx.resource,
        rows[0].valid_from(),
        rows.last().unwrap().valid_to().unwrap(),
    )
    .unwrap();
    let plan = window.plan(&catalog).unwrap();
    let catalog_bytes = serde_json::to_vec(&catalog).unwrap().len();
    let mut traffic = Vec::new();
    for keep in [true, false] {
        let mut budget = SegmentTimelineBudget::default();
        let result = ctx
            .with_archive(ctx.context.history_archive_readers().read_catalog_window(
                &plan,
                &mut budget,
                |_| Ok(keep),
            ))
            .await
            .unwrap();
        assert!(result.catalog_gaps().is_empty());
        assert_eq!(result.window(), window);
        assert_eq!(result.examined_members(), rows.len());
        assert!(
            result
                .rows()
                .iter()
                .map(|frame| frame.interval().version())
                .eq(rows
                    .iter()
                    .filter(|_| keep)
                    .map(|row| row.identity().version()))
        );
        let verified_bytes = budget.reads().used();
        traffic.push(verified_bytes);
        println!(
            "CATALOG_TIMELINE_TRAFFIC {}",
            json!({
                "generation": result.generation(), "members": rows.len(), "moved_members": moved.len(),
                "returned": result.rows().len(), "canonical_catalog_bytes": catalog_bytes,
                "verified_artifact_read_bytes": verified_bytes, "retained_frame_bytes": budget.retained_bytes(),
            })
        );
    }
    assert_eq!(traffic[0], traffic[1]);
}
