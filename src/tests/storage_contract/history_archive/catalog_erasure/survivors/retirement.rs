use super::*;
use crate::config::artifacts::HistoryArchiveFilesystems;
use crate::errors::ApiError;
use serde_json::Value;
use uuid::Uuid;

/// The offline operator reuses the original review and intent across restarts.
struct ReviewedErasure<'a> {
    operator: &'a StorageHandle,
    repository: &'a Fixture,
    filesystem: &'a HistoryArchiveFilesystem,
    intent: Uuid,
    target: StorageRecordIdentity,
    review: ArchiveRewriteFingerprint,
}

impl<'a> ReviewedErasure<'a> {
    async fn new(
        operator: &'a StorageHandle,
        repository: &'a Fixture,
        filesystem: &'a HistoryArchiveFilesystem,
        target: StorageRecordIdentity,
    ) -> Self {
        let status = status(
            operator,
            &repository.directory,
            &repository.key,
            Some(ArchiveCopyReview::Single(target)),
        )
        .await
        .unwrap();
        let review = serde_json::from_value(
            serde_json::to_value(status).unwrap()["archive_rewrite_fingerprint"].clone(),
        )
        .unwrap();
        Self {
            operator,
            repository,
            filesystem,
            intent: Uuid::new_v4(),
            target,
            review,
        }
    }

    async fn apply(&self, retire_copy: Option<Uuid>) -> Result<Value, ApiError> {
        // The previous offline call has returned, but a concurrent fork can
        // briefly retain its lock. Retry with the same reviewed intent.
        after_repository_release(|| self.apply_once(retire_copy)).await
    }

    async fn apply_once(&self, retire_copy: Option<Uuid>) -> Result<Value, ApiError> {
        let outcome = withdraw_archive_catalogs(
            self.operator,
            &self.repository.directory,
            &self.repository.key,
            ArchiveWithdrawalOptions {
                declared_copies: Default::default(),
                expected_declared_copies: None,
                intent: self.intent,
                retire_copy,
                selection: ArchiveErasureSelection::Exact(
                    HistoryArchiveRewriteTargets::try_new([self.target]).unwrap(),
                ),
                review: self.review.clone(),
                max_read_bytes: SEGMENT_BYTES.try_into().unwrap(),
                filesystems: HistoryArchiveFilesystems {
                    active: Some(self.filesystem.clone()),
                    readers: vec![],
                },
            },
        )
        .await?;
        Ok(serde_json::to_value(outcome).unwrap())
    }

    async fn settle(&self, copy: Uuid) -> Value {
        // The fixture has at most one expired capture for each selected version.
        let mut result = self.apply(Some(copy)).await.unwrap();
        if result["retirement_step"]["expired_source_inputs_reclaimed"]
            .as_u64()
            .unwrap()
            > 0
        {
            result = self.apply(Some(copy)).await.unwrap();
        }
        assert_eq!(result["retirement_step"]["physical_absence_verified"], true);
        result
    }
}

#[rstest]
#[case::restricted_survivor(true)]
#[case::unrelated_restriction(false)]
#[actix_web::test]
async fn replacement_reservation_respects_erasures_newer_than_the_checkpoint(
    #[case] restrict_survivor: bool,
) {
    let operator = StorageHandle::memory();
    operator
        .bootstrap_default_admin(StorageDefaultAdminBootstrap::new("admin", "test-only-hash"))
        .await
        .unwrap();
    let mixed = SurvivorFixture::publish(operator.clone(), None).await;
    let repository = Fixture::with_storage(operator.clone()).await;
    let filesystem = mixed.filesystem(&mixed.root);
    let restricted = if restrict_survivor {
        mixed.rows[1].identity().version()
    } else {
        VersionIdentity::generate()
    };
    // A crash can leave a committed restriction ahead of the independent checkpoint.
    let state = operator.read_deletion_control().await.unwrap();
    let change = state
        .record_intent(
            Uuid::new_v4(),
            DeletionSubject::Version {
                identity: restricted,
            },
            vec![Uuid::new_v4()],
        )
        .unwrap();
    operator.commit_deletion_control(change).await.unwrap();

    let erasure = ReviewedErasure::new(
        &operator,
        &repository,
        &filesystem,
        mixed.rows[0].identity(),
    )
    .await;
    erasure.apply(None).await.unwrap();
    let recorded = operator.read_deletion_control().await.unwrap();
    let decision = recorded.archive_erasure(erasure.intent).unwrap();
    let source = decision
        .copies()
        .values()
        .find(|copy| copy.location() == &mixed.original)
        .unwrap();
    assert_eq!(source.survivor_attempt().is_some(), !restrict_survivor);
}

impl SurvivorFixture {
    /// The previous protected replacement now contains a new selected version and a survivor.
    /// Its original owner is provable independently of any runtime publication row.
    pub(super) async fn retire_previously_protected_replacement(
        &self,
        operator: &StorageHandle,
        repository: &Fixture,
        filesystem: HistoryArchiveFilesystem,
        provider: &FilesystemArtifactStore,
        source: &ArtifactReference,
    ) {
        let selected = self.rows[1].identity();
        let retained = self.rows[2].identity();
        let second = ReviewedErasure::new(operator, repository, &filesystem, selected).await;
        let erasure = second.intent;
        second.apply(None).await.unwrap();
        let protected = operator.read_deletion_control().await.unwrap();
        let decision = protected.archive_erasure(erasure).unwrap();
        assert_eq!(decision.copies().len(), 2);
        let original = decision
            .copies()
            .values()
            .find(|copy| copy.location() == &self.original)
            .unwrap();
        // Its prospective output would contain the first erased version.
        assert!(original.survivor_attempt().is_none());
        let (&copy, owned) = decision
            .copies()
            .iter()
            .find(|(_, c)| c.location() == source)
            .unwrap();
        assert!(owned.creation_intent_digest().is_some());
        let replacement =
            ArtifactCreationIntent::decode(owned.survivor_attempt().unwrap().encoded()).unwrap();
        let first = second.apply(Some(copy)).await.unwrap();
        assert_eq!(
            first["retirement_step"]["survivor_handoff"]["moved_descriptors"],
            2
        );
        assert_eq!(first["retirement_step"]["physical_absence_verified"], false);
        let object = |location: &ArtifactReference| {
            self.root.0.join("artifacts").join(
                uuid::Uuid::from_bytes(*location.identity().artifact().as_bytes())
                    .simple()
                    .to_string(),
            )
        };
        let backup = self.root.0.join("source-before-retirement");
        copy_fixture_directory(&object(source), &backup);
        let result = second.settle(copy).await;
        assert_eq!(result["blocked_archive_segments"], 1);
        assert!(provider.published_manifest(source).await.is_err());
        assert!(provider.published_manifest(&self.original).await.is_ok());
        let settled = operator.read_deletion_control().await.unwrap();
        let output = settled.intents()[&erasure]
            .survivor_publication(copy)
            .unwrap()
            .reference();
        assert_eq!(output.identity(), replacement.identity());
        let fence = operator.read_application_control().await.unwrap().fence();
        let current = operator
            .history_archive_copy_history(retained, fence)
            .await
            .unwrap();
        assert_eq!(current.current_location(), Some(output));
        let mut budget = ByteLimit::new(SEGMENT_BYTES).start();
        let segment = RetainedHistorySegment::open(provider, output, &mut budget)
            .await
            .unwrap();
        assert!(
            segment
                .exact(
                    provider,
                    selected.resource(),
                    selected.version(),
                    &mut budget
                )
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            segment
                .exact(
                    provider,
                    retained.resource(),
                    retained.version(),
                    &mut budget
                )
                .await
                .unwrap()
                .unwrap()
                .payload(),
            self.rows[2].payload()
        );
        // Even an already recorded removal must reverify its replacement after a restore.
        copy_fixture_directory(&backup, &object(source));
        assert!(provider.published_manifest(source).await.is_ok());
        let offline = self.root.0.join("offline-replacement");
        std::fs::rename(object(output), &offline).unwrap();
        assert!(second.apply(Some(copy)).await.is_err());
        assert_eq!(operator.read_deletion_control().await.unwrap(), settled);
        assert!(provider.published_manifest(source).await.is_ok());
        std::fs::rename(&offline, object(output)).unwrap();
        let replay = second.apply(Some(copy)).await.unwrap();
        assert_eq!(replay["retirement_step"]["physical_absence_verified"], true);
        assert!(provider.published_manifest(source).await.is_err());
        assert_eq!(operator.read_deletion_control().await.unwrap(), settled);

        // The third version has a displaced location at the physically retired source.
        let third = ReviewedErasure::new(operator, repository, &filesystem, retained).await;
        copy_fixture_directory(&backup, &object(source));
        assert!(third.apply(None).await.is_err());
        assert_eq!(operator.read_deletion_control().await.unwrap(), settled);
        assert!(provider.published_manifest(source).await.is_ok());
        second.settle(copy).await;

        let preview = status(
            operator,
            &repository.directory,
            &repository.key,
            Some(ArchiveCopyReview::VerifySegments {
                declared_copies: Default::default(),
                selection: ArchiveErasureSelection::Exact(
                    HistoryArchiveRewriteTargets::try_new([retained]).unwrap(),
                ),
                expected: third.review.clone(),
                max_read_bytes: SEGMENT_BYTES.try_into().unwrap(),
                filesystems: HistoryArchiveFilesystems {
                    active: Some(filesystem.clone()),
                    readers: vec![],
                },
            }),
        )
        .await
        .unwrap();
        let preview = serde_json::to_value(preview).unwrap();
        assert_eq!(
            preview["verified_archive_segments"]["verified_prior_removals"],
            1
        );
        assert_eq!(preview["verified_archive_segments"]["selected_frames"], 2);
        let tracked = third
            .apply(None)
            .await
            .expect("a freshly verified prior removal permits the next exact erasure");
        assert_eq!(tracked["withdrawn_descriptors_this_attempt"], 1);
        let final_state = operator.read_deletion_control().await.unwrap();
        let final_decision = final_state.archive_erasure(third.intent).unwrap();
        assert_eq!(final_decision.copies().len(), 3);
        let (&already_removed, historical) = final_decision
            .copies()
            .iter()
            .find(|(_, old)| old.location() == source)
            .unwrap();
        let reported = tracked["archive_segments"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["copy"] == serde_json::json!(already_removed))
            .unwrap();
        assert_eq!(reported["selected_frames"], 0);
        assert_eq!(reported["surviving_frames_at_review"], 0);
        let origin = historical.prior_removal().unwrap();
        assert_eq!((origin.intent(), origin.copy()), (erasure, copy));
        assert!(historical.survivor_attempt().is_none());
        let (&current_copy, _) = final_decision
            .copies()
            .iter()
            .find(|(_, latest)| latest.location() == output)
            .unwrap();

        copy_fixture_directory(&backup, &object(source));
        assert!(third.apply(Some(already_removed)).await.is_err());
        assert_eq!(operator.read_deletion_control().await.unwrap(), final_state);
        assert!(provider.published_manifest(source).await.is_ok());
        second.settle(copy).await;
        third.settle(already_removed).await;
        assert!(provider.published_manifest(output).await.is_ok());
        let handoff = third.apply(Some(current_copy)).await.unwrap();
        assert_eq!(
            handoff["retirement_step"]["survivor_handoff"]["moved_descriptors"],
            1
        );
        third.settle(current_copy).await;
        assert!(provider.published_manifest(output).await.is_err());
        assert!(provider.published_manifest(&self.original).await.is_ok());

        // One later tombstone leads to a still-published survivor. Restore the
        // old bytes and take that survivor offline to exercise both outcomes.
        let control = operator.read_deletion_control().await.unwrap();
        let leaf = control.intents()[&third.intent]
            .survivor_publication(current_copy)
            .unwrap()
            .reference();
        let leaf_backup = self.root.0.join("offline-last-survivor");
        copy_fixture_directory(&backup, &object(source));
        std::fs::rename(object(leaf), &leaf_backup).unwrap();
        assert!(second.apply(Some(copy)).await.is_err());
        assert!(provider.published_manifest(source).await.is_ok());
        std::fs::rename(&leaf_backup, object(leaf)).unwrap();
        second.settle(copy).await;
        assert_eq!(operator.read_deletion_control().await.unwrap(), control);
        assert!(provider.published_manifest(leaf).await.is_ok());

        let last =
            ReviewedErasure::new(operator, repository, &filesystem, self.rows[3].identity()).await;
        last.apply(None).await.unwrap();
        let state = operator.read_deletion_control().await.unwrap();
        let fourth = state.archive_erasure(last.intent).unwrap();
        assert_eq!(fourth.copies().len(), 4);
        for (id, item) in fourth.copies() {
            if item.prior_removal().is_some() || item.location() == leaf {
                last.settle(*id).await;
            }
        }
        assert!(provider.published_manifest(leaf).await.is_err());
        // The entire downstream chain now consists of tombstones. Missing
        // evidence at either end must leave the restored source intact.
        let final_state = operator.read_deletion_control().await.unwrap();
        copy_fixture_directory(&backup, &object(source));
        for absent in [output, leaf] {
            std::fs::rename(object(absent), &leaf_backup).unwrap();
            assert!(second.apply(Some(copy)).await.is_err());
            assert!(provider.published_manifest(source).await.is_ok());
            std::fs::rename(&leaf_backup, object(absent)).unwrap();
        }
        second.settle(copy).await;
        for removed in [source, output, leaf] {
            assert!(provider.published_manifest(removed).await.is_err());
        }
        assert!(provider.published_manifest(&self.original).await.is_ok());
        assert_eq!(operator.read_deletion_control().await.unwrap(), final_state);
    }
}
