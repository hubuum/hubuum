use super::*;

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
        let status = status(
            operator,
            &repository.directory,
            &repository.key,
            Some(ArchiveCopyReview::Single(selected)),
        )
        .await
        .unwrap();
        let review: ArchiveRewriteFingerprint = serde_json::from_value(
            serde_json::to_value(status).unwrap()["archive_rewrite_fingerprint"].clone(),
        )
        .unwrap();
        let erasure = uuid::Uuid::new_v4();
        let apply = async |retire_copy| {
            withdraw_archive_catalogs(
                operator,
                &repository.directory,
                &repository.key,
                ArchiveWithdrawalOptions {
                    intent: erasure,
                    retire_copy,
                    targets: HistoryArchiveRewriteTargets::try_new([selected]).unwrap(),
                    review: review.clone(),
                    max_read_bytes: SEGMENT_BYTES.try_into().unwrap(),
                    filesystem: Some(filesystem.clone()),
                },
            )
            .await
        };
        apply(None).await.unwrap();
        let protected = operator.read_deletion_control().await.unwrap();
        let decision = protected.archive_erasure(erasure).unwrap();
        assert_eq!(decision.copies().len(), 2);
        let (&copy, owned) = decision
            .copies()
            .iter()
            .find(|(_, c)| c.location() == source)
            .unwrap();
        assert!(owned.creation_intent_digest().is_some());
        let replacement =
            ArtifactCreationIntent::decode(owned.survivor_attempt().unwrap().encoded()).unwrap();
        let first = serde_json::to_value(apply(Some(copy)).await.unwrap()).unwrap();
        assert_eq!(
            first["retirement_step"]["survivor_handoff"]["moved_descriptors"],
            1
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
        let mut result = serde_json::to_value(apply(Some(copy)).await.unwrap()).unwrap();
        if result["retirement_step"]["expired_source_inputs_reclaimed"]
            .as_u64()
            .unwrap()
            > 0
        {
            result = serde_json::to_value(apply(Some(copy)).await.unwrap()).unwrap();
        }
        assert_eq!(result["retirement_step"]["physical_absence_verified"], true);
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
        assert!(apply(Some(copy)).await.is_err());
        assert_eq!(operator.read_deletion_control().await.unwrap(), settled);
        assert!(provider.published_manifest(source).await.is_ok());
        std::fs::rename(&offline, object(output)).unwrap();
        let replay = serde_json::to_value(apply(Some(copy)).await.unwrap()).unwrap();
        assert_eq!(replay["retirement_step"]["physical_absence_verified"], true);
        assert!(provider.published_manifest(source).await.is_err());
        assert_eq!(operator.read_deletion_control().await.unwrap(), settled);
    }
}
