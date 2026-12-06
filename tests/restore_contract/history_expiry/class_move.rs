//! A class can move or disappear before scheduled expiry processes its old versions.
use super::*;

#[rstest]
#[case::moved(false)]
#[case::deleted_after_move(true)]
#[tokio::test]
async fn scheduled_expiry_after_class_move_keeps_destination_versions_on_signed_restore(
    #[case] delete_after_move: bool,
    #[values(StorageBackendKind::Memory, StorageBackendKind::Postgres)] kind: StorageBackendKind,
) {
    with_signed_restore(kind, async |signed, cleanup| {
        let fixture = signed.fixture;
        let storage = fixture.storage();
        let class = fixture.create_class("expiry_moving_class").await.unwrap();
        let destination = fixture
            .create_collection("expiry_destination", "after class move")
            .await
            .unwrap();
        let source = current_identity(fixture, HistorySource::Class(class.id()).target()).await;
        let original_collection = current_identity(
            fixture,
            HistorySource::Collection(class.collection_id()).target(),
        )
        .await
        .resource();
        let key = HistoryPolicyKey::new(
            Family::Class,
            HistoryPolicyScope::Collection {
                identity: original_collection,
            },
        )
        .unwrap();
        let actor = PrincipalIdentity::generate();
        apply_expiry_policy(
            fixture,
            key,
            HistoryExpiryTrigger::Age {
                age_seconds: HistoryRetentionSeconds::new(0).unwrap(),
                deleted_age_seconds: None,
            },
            actor,
        )
        .await;

        fixture
            .move_class(class.id(), destination.id())
            .await
            .unwrap();
        fixture
            .update_class_description(class.id(), "closed in the destination".into())
            .await
            .unwrap();
        if delete_after_move {
            fixture.delete_class(class.id()).await.unwrap();
        }
        let backup = fixture.capture(true).await.unwrap();
        let mut survivors = FamilyImage::read(backup.clone(), Family::Class);
        survivors.remove_expected(&[source]);

        let runtime = storage.register_history_runtime(None).await.unwrap();
        let application = storage
            .capture_application_execution(Some(runtime.owner()))
            .await
            .unwrap();
        let fence = storage.capture_history_lifecycle().await.unwrap().fence();
        let admitted = storage
            .run_in_scope(
                StorageExecutionScope::default().with_application_access(application),
                storage.admit_history_expiry(
                    HistoryExpiryAdmissionRequest::new(
                        Uuid::new_v4(),
                        Uuid::new_v4(),
                        HistoryExpiryOrigin::Scheduled {
                            initiator: Some(actor),
                            policy: None,
                        },
                        HistoryLifecycleScan::new(key, 1000).unwrap(),
                        fence,
                    )
                    .unwrap(),
                ),
            )
            .await;
        storage.unregister_runtime(runtime).await.unwrap();
        let manifest = admitted
            .unwrap()
            .into_manifest()
            .expect("original collection still governs its closed class version");
        *cleanup = Some(AdmittedBackup {
            batch: manifest.identity(),
            backup: backup.clone(),
        });
        let [member] = manifest.members() else {
            panic!("only the pre-move version is governed by this collection");
        };
        assert_eq!(member.target(), source);
        assert_eq!(
            member.attributions(),
            &[HistoryScopeAttribution::new(
                original_collection,
                Some(source.resource())
            )]
        );

        history_replay_fixture_protection(storage, signed.repository, signed.key_file)
            .await
            .unwrap();
        fixture
            .restore_with_recovery(backup, signed.repository, signed.key_file)
            .await
            .unwrap();
        assert_eq!(
            FamilyImage::read(fixture.capture(true).await.unwrap(), Family::Class),
            survivors
        );
    })
    .await;
}
