use super::*;

async fn with_stage(test: impl AsyncFnOnce(&MemoryStorage, &HistoryArchiveTimelineStage<'_>)) {
    let storage = MemoryStorage::new();
    let admin = PrincipalId::new(1).unwrap();
    let actor = storage.get_authorization_principal(admin).await.unwrap();
    let Some(StorageIdentitySubject::Principal { identity }) = storage
        .resolve_logical_identity(StorageIdentityTarget::Principal(admin))
        .await
        .unwrap()
        .subject()
    else {
        panic!("seeded administrator must have an identity");
    };
    let principal = identity.known_identity().unwrap();
    let collection = CollectionId::new(ROOT_COLLECTION_ID).unwrap();
    let resource = storage
        .resolve_logical_identity(StorageIdentityTarget::Resource {
            kind: StorageIdentityResourceKind::Collection,
            id: collection.into(),
        })
        .await
        .unwrap()
        .subject()
        .and_then(StorageIdentitySubject::record_identity)
        .unwrap()
        .resource();
    let runtime = storage.register_runtime().await.unwrap();
    let application = storage
        .capture_application_execution(Some(runtime.owner()))
        .await
        .unwrap();
    let owner = storage
        .run_in_scope(
            StorageExecutionScope::default().with_application_access(application),
            storage.admit_history_archive_execution(),
        )
        .await
        .unwrap();
    let permit = owner.permit();
    storage
        .run_in_scope(permit.execution_scope().clone(), async {
            let catalog = HistoryArchiveCatalog::empty(resource);
            let now = Utc::now();
            let capture = |at| {
                let selection = HistoryArchiveSelection::new(
                    StorageBackupHistorySection::CollectionHistory,
                    resource,
                    HistoryArchivePoint::AsOf { at },
                );
                let request = HistoryArchiveCaptureRequest::new(
                    principal,
                    selection,
                    catalog.generation(),
                    now + Duration::hours(1),
                );
                storage.capture_history_archive(request.for_retained_read(), permit)
            };
            let first = capture(now - Duration::hours(1)).await.unwrap();
            let last = capture(now).await.unwrap();
            let check = HistoryArchiveTimelineCheck::new(
                vec![&first, &last],
                &catalog,
                actor,
                None,
                collection,
                "root".into(),
                permit,
            )
            .unwrap();
            let stage = HistoryArchiveTimelineStage::new(
                check,
                Uuid::new_v4(),
                b"{}".to_vec(),
                vec![None, None],
            )
            .unwrap();
            test(&storage, &stage).await;
        })
        .await;
}

enum Limit {
    LastPin,
    Total,
}

#[rstest::rstest]
#[case::last_pin(Limit::LastPin)]
#[case::aggregate(Limit::Total)]
#[tokio::test]
async fn refusal_at_last_member_leaves_the_window_unstaged(#[case] limit: Limit) {
    with_stage(async |storage, stage| {
        // Charge the fixture without allocating a full GiB of storage.
        let (original, total) = {
            let mut state = storage.state.write_control().await;
            let archive = &mut state.history_archive;
            match limit {
                Limit::LastPin => {
                    let last = stage.check().pins()[1].id();
                    let bytes = archive.capture_reservations.get_mut(&last).unwrap();
                    archive.staging_bytes += HISTORY_ARCHIVE_CAPTURE_BYTES - *bytes;
                    *bytes = HISTORY_ARCHIVE_CAPTURE_BYTES;
                }
                Limit::Total => {
                    archive.staging_bytes = HISTORY_ARCHIVE_STAGING_BYTES - stage.member_bytes(0);
                }
            }
            (archive.capture_reservations.clone(), archive.staging_bytes)
        };
        let error = storage
            .stage_history_archive_timeline(stage)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), StorageErrorKind::InputTooLarge);
        let state = storage.state.read_control().await;
        let archive = &state.history_archive;
        assert!(archive.timeline_members.is_empty());
        assert_eq!(archive.capture_reservations, original);
        assert_eq!(archive.staging_bytes, total);
    })
    .await;
}

#[tokio::test]
async fn reclamation_releases_only_the_selected_members_charge() {
    with_stage(async |storage, stage| {
        let first = stage.check().pins()[0].id();
        let last = stage.check().pins()[1].id();
        let before = storage
            .state
            .read_control()
            .await
            .history_archive
            .capture_reservations
            .clone();
        storage.stage_history_archive_timeline(stage).await.unwrap();
        let mut state = storage.state.write_control().await;
        let archive = &mut state.history_archive;
        let first_bytes = before[&first] + 32 + stage.header().len();
        let last_bytes = before[&last] + 32;
        assert_eq!(archive.staging_bytes, first_bytes + last_bytes);
        let expired = Utc::now() + Duration::hours(2);
        assert_eq!(
            archive.reclaim_expired_inputs(expired, |id| *id == first),
            1
        );
        assert_eq!(archive.staging_bytes, last_bytes);
        assert!(!archive.timeline_members.contains_key(&first));
        assert!(archive.timeline_members.contains_key(&last));
        assert_eq!(archive.reclaim_expired_inputs(expired, |_| true), 1);
        assert_eq!(archive.staging_bytes, 0);
        assert!(archive.timeline_members.is_empty());
    })
    .await;
}
