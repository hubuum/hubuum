use super::*;
use crate::services::deletion_recovery::{
    ArchiveCopyReview, ArchiveWithdrawalOptions, status, tests::Fixture, withdraw_archive_catalogs,
};

#[actix_web::test]
async fn protected_catalog_withdrawal_retains_shared_physical_copy_across_retry() {
    // The runner drops this dedicated database after the test. An unresolved
    // erasure decision deliberately keeps this deployment quarantined.
    let runtime_url = std::env::var("HUBUUM_ERASURE_TEST_DATABASE_URL").unwrap();
    let owner_url = std::env::var("HUBUUM_ERASURE_TEST_MIGRATION_DATABASE_URL").unwrap();
    for kind in [StorageBackendKind::Memory, StorageBackendKind::Postgres] {
        let operator = match kind {
            StorageBackendKind::Memory => StorageHandle::memory(),
            StorageBackendKind::Postgres => {
                StorageHandle::postgres(crate::test_support::postgres_test_pool(&owner_url, 4))
            }
        };
        let runtime = match kind {
            StorageBackendKind::Memory => operator.clone(),
            StorageBackendKind::Postgres => {
                StorageHandle::postgres(crate::test_support::postgres_test_pool(&runtime_url, 4))
            }
        };
        let mut ctx = TestContext::start(runtime).await;
        let rows = [ctx.closed().await, ctx.closed().await];
        let (original, initial_generation) = publish_shared_segment(&ctx, &rows).await;
        ctx.settle_direct_work().await;
        ctx.storage
            .unregister_runtime(ctx.registration.take().unwrap())
            .await
            .unwrap();

        let repository = Fixture::with_storage(operator.clone()).await;
        let selected = rows[0].identity();
        let before = status(
            &operator,
            &repository.directory,
            &repository.key,
            Some(ArchiveCopyReview::Single(selected)),
        )
        .await
        .unwrap();
        let value = serde_json::to_value(before).unwrap();
        let review: ArchiveRewriteFingerprint =
            serde_json::from_value(value["archive_rewrite_fingerprint"].clone()).unwrap();
        let intent = uuid::Uuid::new_v4();
        let apply = async || {
            let options = ArchiveWithdrawalOptions {
                intent,
                targets: HistoryArchiveRewriteTargets::try_new([selected]).unwrap(),
                review: review.clone(),
                max_read_bytes: SEGMENT_BYTES.try_into().unwrap(),
                filesystem: None,
            };
            withdraw_archive_catalogs(&operator, &repository.directory, &repository.key, options)
                .await
        };
        if kind == StorageBackendKind::Postgres {
            use hubuum_storage_postgres::{PostgresFaultController, PostgresFaultPoint};
            let fault = PostgresFaultController::failing(
                PostgresFaultPoint::ArchiveWithdrawalBeforeReceipt,
            );
            assert!(fault.run(apply()).await.is_err());
            let prepared = operator.read_deletion_control().await.unwrap();
            assert_eq!(prepared.archive_erasure(intent).unwrap().copies().len(), 1);
            assert!(prepared.intents()[&intent].catalog_withdrawal().is_none());
            let fence = operator.read_application_control().await.unwrap().fence();
            let rolled_back = operator
                .history_archive_copy_history(selected, fence)
                .await
                .unwrap();
            assert_eq!(rolled_back.catalog_generation(), initial_generation);
            assert_eq!(rolled_back.current_location(), Some(&original));
        }
        let first = serde_json::to_value(apply().await.unwrap()).unwrap();
        assert_eq!(first["withdrawn_descriptors_this_attempt"], 1);
        assert_eq!(first["pending_archive_segments"], 1);
        let source = &first["archive_segments"][0];
        assert_eq!(source["selected_frames"], 1);
        assert_eq!(source["surviving_frames_at_review"], 1);
        assert_eq!(source["creation_intent_verified_at_handoff"], false);
        assert!(
            !uuid::Uuid::parse_str(source["copy"].as_str().unwrap())
                .unwrap()
                .is_nil()
        );
        let fence = operator.read_application_control().await.unwrap().fence();
        let inventory = operator
            .history_archive_copy_history(selected, fence)
            .await
            .unwrap();
        assert!(inventory.current_location().is_none());
        assert_eq!(inventory.locations(), std::slice::from_ref(&original));
        assert_ne!(inventory.catalog_generation(), initial_generation);
        let survivor = operator
            .history_archive_copy_history(rows[1].identity(), fence)
            .await
            .unwrap();
        assert_eq!(survivor.current_location(), Some(&original));
        let recovered = serde_json::to_value(apply().await.unwrap()).unwrap();
        assert_eq!(recovered["withdrawn_descriptors_this_attempt"], 0);
        assert_eq!(recovered["pending_archive_segments"], 1);
        assert_eq!(first["archive_segments"], recovered["archive_segments"]);
        assert_eq!(
            recovered["original_withdrawal"],
            first["original_withdrawal"]
        );
        assert_eq!(first["original_withdrawal"]["withdrawn_descriptors"], 1);
        assert_eq!(
            operator
                .history_archive_copy_history(selected, fence)
                .await
                .unwrap()
                .catalog_generation(),
            inventory.catalog_generation()
        );
        let report = serde_json::to_value(
            status(&operator, &repository.directory, &repository.key, None)
                .await
                .unwrap(),
        )
        .unwrap();
        let recorded = report["intents"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["intent"] == intent.to_string())
            .unwrap();
        assert_eq!(recorded["pending_copies"], 1);
        assert_eq!(recorded["unbound_copies"], 0);
        assert_eq!(recorded["confirmed_managed_scope_completion"], false);
        assert_eq!(report["access_restricted"], true);
    }
}
