use crate::config::artifacts::HistoryArchiveFilesystems;
mod retirement;
use super::*;
use crate::config::artifacts::HistoryArchiveFilesystem;
use crate::services::history::segments::RetainedHistorySegment;
use crate::tests::storage_contract::history_archive::filesystem::ArchiveRoot;
use hubuum_artifacts::{
    ArtifactCreationIntent, ArtifactStore, FilesystemArtifactStore, OwnedArtifactPhase,
    OwnedArtifactResolution, OwnedArtifactStore,
};
use hubuum_budget::ByteLimit;

pub(super) struct SurvivorFixture {
    root: ArchiveRoot,
    destination: Destination,
    rows: [HistoryArchiveRow; 4],
    original: ArtifactReference,
}

impl SurvivorFixture {
    pub(super) async fn publish(
        runtime: StorageHandle,
        isolation: Option<RuntimeIsolationDomain>,
    ) -> Self {
        let mut ctx = TestContext::start_isolated(runtime, isolation).await;
        // The second review later reclaims these exact, short-lived query inputs.
        let ttl = TimeDelta::seconds(3);
        let rows = [
            ctx.closed_with_capture_ttl(ttl).await,
            ctx.closed_with_capture_ttl(ttl).await,
            ctx.closed_with_capture_ttl(ttl).await,
            ctx.closed_with_capture_ttl(ttl).await,
        ];
        let root = ArchiveRoot::create();
        let store = FilesystemArtifactStore::open(&root.0).await.unwrap();
        let destination =
            Destination::new(DestinationId::generate(), prefix("erasure-survivors")).unwrap();
        let (original, _) = publish_shared_segment_to(&ctx, &rows, &store, &destination).await;
        ctx.settle_direct_work().await;
        ctx.storage
            .unregister_runtime(ctx.registration.take().unwrap())
            .await
            .unwrap();
        Self {
            root,
            destination,
            rows,
            original,
        }
    }

    fn filesystem(&self, root: &ArchiveRoot) -> HistoryArchiveFilesystem {
        format!(
            "{}={}",
            String::from(self.destination.id()),
            root.0.display()
        )
        .parse()
        .unwrap()
    }

    pub(super) async fn verify_after_restart(
        &self,
        operator: &StorageHandle,
        repository: &Fixture,
    ) {
        let selected = self.rows[0].identity();
        let survivor = self.rows[1].identity();
        let original_fs = self.filesystem(&self.root);
        let before = status(
            operator,
            &repository.directory,
            &repository.key,
            Some(ArchiveCopyReview::Single(selected)),
        )
        .await
        .unwrap();
        let review: ArchiveRewriteFingerprint = serde_json::from_value(
            serde_json::to_value(before).unwrap()["archive_rewrite_fingerprint"].clone(),
        )
        .unwrap();
        let intent = uuid::Uuid::new_v4();
        let apply = async |retire_copy, filesystem: HistoryArchiveFilesystem| {
            withdraw_archive_catalogs(
                operator,
                &repository.directory,
                &repository.key,
                ArchiveWithdrawalOptions {
                    declared_copies: Default::default(),
                    expected_declared_copies: None,
                    intent,
                    retire_copy,
                    selection: ArchiveErasureSelection::Exact(
                        HistoryArchiveRewriteTargets::try_new([selected]).unwrap(),
                    ),
                    review: review.clone(),
                    max_read_bytes: SEGMENT_BYTES.try_into().unwrap(),
                    filesystems: HistoryArchiveFilesystems {
                        active: Some(filesystem),
                        readers: vec![],
                    },
                },
            )
            .await
        };
        let first = serde_json::to_value(apply(None, original_fs.clone()).await.unwrap()).unwrap();
        let copy = serde_json::from_value(first["archive_segments"][0]["copy"].clone()).unwrap();
        let protected = operator.read_deletion_control().await.unwrap();
        let plan = protected.archive_erasure(intent).unwrap().copies()[&copy]
            .survivor_attempt()
            .unwrap();
        let mut destination_review = HistoryArchiveDestinationReview::new(self.destination.id());
        destination_review.observe_erasure(&protected);
        assert!(destination_review.contains(ArchiveDestinationReference::ErasureSource));
        assert!(destination_review.contains(ArchiveDestinationReference::SurvivorReplacement));
        let provider_intent = ArtifactCreationIntent::decode(plan.encoded()).unwrap();
        let provider = FilesystemArtifactStore::open_existing(&self.root.0)
            .await
            .unwrap();
        assert!(matches!(
            provider.resolve_owned(&provider_intent).await.unwrap(),
            OwnedArtifactResolution::Pending
        ));
        let wrong_root = ArchiveRoot::create();
        let other = FilesystemArtifactStore::open(&wrong_root.0).await.unwrap();
        other.register_destination(&self.destination).await.unwrap();
        assert!(
            apply(Some(copy), self.filesystem(&wrong_root))
                .await
                .is_err()
        );

        if operator.descriptor().kind() == StorageBackendKind::Postgres {
            use hubuum_storage_postgres::{PostgresFaultController, PostgresFaultPoint};
            let lost = PostgresFaultController::failing(
                PostgresFaultPoint::DeletionControlBeforeReceiptCommit,
            );
            assert!(
                lost.run(apply(Some(copy), original_fs.clone()))
                    .await
                    .is_err()
            );
            assert_eq!(operator.read_deletion_control().await.unwrap(), protected);
            assert!(matches!(
                provider.resolve_owned(&provider_intent).await.unwrap(),
                OwnedArtifactResolution::Established {
                    phase: OwnedArtifactPhase::Published(_),
                    ..
                }
            ));
        }

        if operator.descriptor().kind() == StorageBackendKind::Postgres {
            use hubuum_storage_postgres::{PostgresFaultController, PostgresFaultPoint};
            let rollback = PostgresFaultController::failing(
                PostgresFaultPoint::ArchiveSurvivorsBeforeHandoffCommit,
            );
            assert!(
                rollback
                    .run(apply(Some(copy), original_fs.clone()))
                    .await
                    .is_err()
            );
            let state = operator.read_deletion_control().await.unwrap();
            assert!(
                state.intents()[&intent]
                    .survivor_publication(copy)
                    .is_some()
            );
            let fence = operator.read_application_control().await.unwrap().fence();
            let before = operator
                .history_archive_copy_history(survivor, fence)
                .await
                .unwrap();
            assert_eq!(before.current_location(), Some(&self.original));
            assert_eq!(before.locations(), std::slice::from_ref(&self.original));
        }

        let first =
            serde_json::to_value(apply(Some(copy), original_fs.clone()).await.unwrap()).unwrap();
        assert_eq!(first["retirement_step"]["verified_surviving_frames"], 3);
        assert_eq!(first["retirement_step"]["physical_absence_verified"], false);
        let OwnedArtifactResolution::Established {
            phase: OwnedArtifactPhase::Published(reference),
            ..
        } = provider.resolve_owned(&provider_intent).await.unwrap()
        else {
            panic!("Missing protected replacement")
        };
        let mut budget = ByteLimit::new(SEGMENT_BYTES).start();
        let output = RetainedHistorySegment::open(&provider, &reference, &mut budget)
            .await
            .unwrap();
        assert!(
            output
                .exact(
                    &provider,
                    selected.resource(),
                    selected.version(),
                    &mut budget
                )
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            output
                .exact(
                    &provider,
                    survivor.resource(),
                    survivor.version(),
                    &mut budget
                )
                .await
                .unwrap()
                .unwrap()
                .payload(),
            self.rows[1].payload()
        );
        let published = operator.read_deletion_control().await.unwrap();
        assert!(published.covers(&protected));
        assert!(!protected.covers(&published));
        assert_eq!(
            published.intents()[&intent]
                .survivor_publication(copy)
                .unwrap()
                .reference(),
            &reference
        );
        let retry = serde_json::to_value(apply(Some(copy), original_fs).await.unwrap()).unwrap();
        assert_eq!(
            first["retirement_step"]["survivor_handoff"]["moved_descriptors"],
            3
        );
        assert_eq!(
            first["retirement_step"]["survivor_handoff"]["remaining_descriptors"],
            0
        );
        assert_eq!(
            retry["retirement_step"]["survivor_handoff"]["moved_descriptors"],
            0
        );
        assert_eq!(
            retry["retirement_step"]["survivor_handoff"]["remaining_descriptors"],
            0
        );
        assert_eq!(operator.read_deletion_control().await.unwrap(), published);
        let fence = operator.read_application_control().await.unwrap().fence();
        let inventory = operator
            .history_archive_copy_history(survivor, fence)
            .await
            .unwrap();
        assert_eq!(inventory.current_location(), Some(&reference));
        let readback = provider
            .verify_owned_publication(&provider_intent, &reference)
            .await
            .unwrap();
        let withdrawal = ArchiveCatalogWithdrawal::new(
            published.clone(),
            intent,
            repository.checkpoint_identity().await,
            fence,
        )
        .unwrap();
        let handoff =
            hubuum_storage_core::ArchiveSurvivorHandoff::new(withdrawal, copy, &readback).unwrap();
        let batch = operator.observe_archive_survivors(&handoff).await.unwrap();
        assert_eq!(batch.remaining(), 0);
        assert_eq!(batch.generation(), inventory.catalog_generation());
        let replacement = HistoryArchiveDescriptor::new(
            &self.rows[1],
            vec![],
            output.format_version(),
            reference.clone(),
        )
        .unwrap();
        assert!(
            operator
                .handoff_archive_survivors(handoff, batch.generation(), vec![replacement])
                .await
                .is_err()
        );
        let unchanged = operator
            .history_archive_copy_history(survivor, fence)
            .await
            .unwrap();
        assert_eq!(unchanged.catalog_generation(), batch.generation());
        assert_eq!(unchanged.current_location(), Some(&reference));

        assert_eq!(inventory.locations().len(), 2);
        assert!(inventory.locations().contains(&self.original));
        assert!(inventory.locations().contains(&reference));
        assert!(
            operator
                .history_archive_copy_history(selected, fence)
                .await
                .unwrap()
                .current_location()
                .is_none()
        );
        assert!(provider.published_manifest(&self.original).await.is_ok());
        self.retire_previously_protected_replacement(
            operator,
            repository,
            self.filesystem(&self.root),
            &provider,
            &reference,
        )
        .await;
    }
}
