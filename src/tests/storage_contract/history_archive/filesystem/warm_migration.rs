use super::*;
use crate::services::archive::prepare_owned_warm_migration;
use crate::services::history::segments::SegmentTimelineBudget;
use hubuum_artifacts::{
    ArtifactCreationIntent, OwnedArtifactAdmission, OwnedArtifactPhase, OwnedArtifactResolution,
    OwnedArtifactStore,
};
use uuid::Uuid;

#[rstest]
#[case::retry_sealed("sealed")]
#[case::retry_published("published")]
#[case::stale_review("stale")]
#[case::different_request("different")]
#[actix_web::test]
async fn warm_migration_stages_only_the_reviewed_source_versions(#[case] scenario: &str) {
    with_overflow_backend(async |ctx| {
        let source_root = ArchiveRoot::create();
        let replacement_root = ArchiveRoot::create();
        let source = Destination::new(DestinationId::generate(), "source").unwrap();
        let replacement = Destination::new(DestinationId::generate(), "replacement").unwrap();
        let original_store = configure(ctx, &source_root, &source).await;
        let rows = [ctx.closed().await, ctx.closed().await];
        let (original_ref, _) =
            publish_shared_segment_to(ctx, &rows, &original_store, &source).await;
        let replacement_store = FilesystemArtifactStore::open(&replacement_root.0)
            .await
            .unwrap();
        replacement_store
            .register_destination(&replacement)
            .await
            .unwrap();
        let reopen_readers = async || {
            ctx.context
                .clone()
                .with_history_archive_filesystems(
                    Some(&binding(&replacement, &replacement_root)),
                    &[binding(&source, &source_root)],
                )
                .await
                .unwrap()
        };
        let context = reopen_readers().await;
        let fence = ctx.archive_permit.application().fence();
        let catalog = ctx
            .with_archive(
                ctx.storage
                    .history_archive_catalog(ctx.resource, &ctx.archive_permit),
            )
            .await
            .unwrap();
        let window = HistoryArchiveCatalogWindow::new(
            ctx.resource,
            rows[1].valid_from(),
            rows[1].valid_to().unwrap(),
        )
        .unwrap();
        let selection: HistoryArchiveMigrationSelection = serde_json::from_value(json!({
            "window": window, "source":source.id(), "replacement":replacement.id()
        }))
        .unwrap();
        let review = selection.preview(&catalog, fence).unwrap();
        let plan = selection
            .confirm(&catalog, fence, review.fingerprint())
            .unwrap();
        let commitment = if scenario == "different" {
            [3; 32]
        } else {
            plan.copy_commitment()
        };
        let intent = ArtifactCreationIntent::new(
            ArtifactIdentity::new(replacement.id()),
            ArtifactLimits::builder()
                .block_bytes(64 * 1024)
                .artifact_bytes(HISTORY_ARCHIVE_BATCH_BYTES as u64)
                .build()
                .unwrap(),
            *Uuid::new_v4().as_bytes(),
            *fence.incarnation().as_bytes(),
            commitment,
        )
        .unwrap();
        let intent = replacement_store.bind_intent(intent).await.unwrap();
        let OwnedArtifactAdmission::Created(owner) =
            replacement_store.create_owned(&intent).await.unwrap()
        else {
            panic!("expected a fresh migration owner");
        };
        if scenario == "stale" {
            ctx.publish(ctx.descriptor(&rows[1], false, vec![]).await)
                .await;
        }
        let staged = ctx
            .with_archive(prepare_owned_warm_migration(
                &context,
                selection,
                review.fingerprint(),
                &owner,
                &mut SegmentTimelineBudget::default(),
                &ctx.archive_permit,
            ))
            .await;
        if matches!(scenario, "stale" | "different") {
            assert!(matches!(staged, Err(crate::errors::ApiError::Conflict(_))));
            assert!(matches!(
                replacement_store.resolve_owned(&intent).await.unwrap(),
                OwnedArtifactResolution::Established {
                    phase: OwnedArtifactPhase::Staging,
                    ..
                }
            ));
            return;
        }
        let proof = staged.unwrap();
        if scenario == "published" {
            replacement_store
                .publish_owned(&owner, proof.artifact())
                .await
                .unwrap();
        }
        drop(context);
        drop(replacement_store);
        let reopened = FilesystemArtifactStore::open_existing(&replacement_root.0)
            .await
            .unwrap();
        let OwnedArtifactResolution::Established { artifact, .. } =
            reopened.resolve_owned(&intent).await.unwrap()
        else {
            panic!("missing original migration receipt");
        };
        let retry = ctx
            .with_archive(prepare_owned_warm_migration(
                &reopen_readers().await,
                selection,
                review.fingerprint(),
                &artifact,
                &mut SegmentTimelineBudget::default(),
                &ctx.archive_permit,
            ))
            .await
            .unwrap();
        assert_eq!(retry.artifact(), proof.artifact());
        assert_eq!(retry.generation(), catalog.generation());
        assert_eq!(retry.review(), review.fingerprint());
        assert_eq!(retry.replacements().len(), 1);
        let relocated = &retry.replacements()[0];
        assert_eq!(relocated.identity(), rows[1].identity());
        assert_eq!(relocated.location(), &retry.artifact().reference());
        let session = artifact.session(&reopened);
        let mut reads = ByteLimit::new(SEGMENT_BYTES).start();
        let output = HistorySegment::open_verified(&session, retry.artifact().clone(), &mut reads)
            .await
            .unwrap();
        assert_eq!(output.record_count(), 1);
        let input = RetainedHistorySegment::open(&original_store, &original_ref, &mut reads)
            .await
            .unwrap();
        let expected = input
            .exact(
                &original_store,
                ctx.resource,
                rows[1].identity().version(),
                &mut reads,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            output
                .exact(
                    &session,
                    ctx.resource,
                    rows[1].identity().version(),
                    &mut reads
                )
                .await
                .unwrap(),
            Some(expected)
        );
        assert!(
            output
                .exact(
                    &session,
                    ctx.resource,
                    rows[0].identity().version(),
                    &mut reads
                )
                .await
                .unwrap()
                .is_none()
        );
    })
    .await;
}
