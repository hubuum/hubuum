use crate::config::artifacts::HistoryArchiveFilesystems;
mod survivors;
use super::*;
use crate::services::deletion_recovery::tests::{
    Fixture, after_repository_release, erasure_receipt_http_context,
};
use crate::services::deletion_recovery::{
    ArchiveCopyReview, ArchiveErasureSelection, ArchiveWithdrawalOptions, reapply, recover,
    require_runtime_permit, status, withdraw_archive_catalogs,
};

#[actix_web::test]
async fn protected_catalog_withdrawal_retains_shared_physical_copy_across_retry() {
    // The runner drops this dedicated database after the test. An unresolved
    // erasure decision deliberately keeps this deployment quarantined.
    let (runtime_url, owner_url) = crate::test_support::erasure_test_database_urls();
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
        // The migrated PostgreSQL fixture starts before application bootstrap.
        runtime
            .bootstrap_default_admin(StorageDefaultAdminBootstrap::new("admin", "test-only-hash"))
            .await
            .unwrap();
        let repository = Fixture::with_storage(operator.clone()).await;
        let options = repository.options();
        let lifetime = after_repository_release(|| require_runtime_permit(&operator, &options))
            .await
            .unwrap()
            .into_runtime_lifetime();
        let mut ctx =
            TestContext::start_isolated(runtime.clone(), lifetime.isolation_domain()).await;
        let rows = [ctx.closed().await, ctx.closed().await];
        let (original, initial_generation) = publish_shared_segment(&ctx, &rows).await;
        let before_withdrawal = ctx
            .with_archive(
                ctx.storage
                    .history_archive_catalog(ctx.resource, &ctx.archive_permit),
            )
            .await
            .unwrap();
        let selected = rows[0].identity();
        let window = HistoryArchiveCatalogWindow::new(
            selected.resource(),
            rows[0].valid_from(),
            rows[0].valid_to().unwrap(),
        )
        .unwrap();
        let public_preview = preview_catalog_over_http(&ctx, window).await;
        assert_eq!(
            public_preview["catalog_intervals"],
            json!({"state":"non_overlapping","gaps":[]})
        );
        let expected = public_preview["selection_fingerprint"]
            .as_str()
            .unwrap()
            .parse::<ArchiveCatalogWindowFingerprint>()
            .unwrap();
        let fence = operator.read_application_control().await.unwrap().fence();
        let catalog_review = operator
            .review_history_archive_catalog_window(window, fence)
            .await
            .unwrap();
        assert_eq!(catalog_review.targets(), &[selected]);
        catalog_review.require_match(&expected).unwrap();
        ctx.settle_direct_work().await;
        ctx.storage
            .unregister_runtime(ctx.registration.take().unwrap())
            .await
            .unwrap();

        let mixed =
            survivors::SurvivorFixture::publish(runtime.clone(), lifetime.isolation_domain()).await;
        lifetime.release();
        let (http_context, token) =
            erasure_receipt_http_context(&runtime, &repository.directory, &repository.key, false)
                .await;
        let (owned, filesystem, provider, unrelated) =
            super::claim_crash::publish_owned_erasure_source(&repository, runtime).await;
        let before = status(
            &operator,
            &repository.directory,
            &repository.key,
            Some(ArchiveCopyReview::CatalogWindow {
                window,
                expected: Some(expected.clone()),
            }),
        )
        .await
        .unwrap();
        let value = serde_json::to_value(before).unwrap();
        assert_eq!(value["archive_catalog_window"], public_preview);
        assert_eq!(
            value["archive_catalog_window"]["targets"],
            serde_json::json!([selected])
        );
        assert_eq!(
            value["archive_catalog_window"]["catalog_generation"],
            initial_generation.value()
        );
        let review: ArchiveRewriteFingerprint =
            serde_json::from_value(value["archive_rewrite_fingerprint"].clone()).unwrap();
        let intent = uuid::Uuid::new_v4();
        let original_selection = || ArchiveErasureSelection::Window {
            window,
            expected: expected.clone(),
        };
        let declared = DeclaredArchiveCopies::try_from(vec![
            "replica:abac3022-d12a-4878-84da-065812ee09b8"
                .parse()
                .unwrap(),
            "backup:58c86dda-e341-4164-b46f-3070a156f884"
                .parse()
                .unwrap(),
        ])
        .unwrap();
        let verified = status(
            &operator,
            &repository.directory,
            &repository.key,
            Some(ArchiveCopyReview::VerifySegments {
                declared_copies: declared.clone(),
                selection: original_selection(),
                expected: review.clone(),
                max_read_bytes: SEGMENT_BYTES.try_into().unwrap(),
                filesystems: HistoryArchiveFilesystems::default(),
            }),
        )
        .await
        .unwrap();
        let verified = serde_json::to_value(verified).unwrap();
        assert_eq!(
            verified["declared_copies"],
            serde_json::to_value(&declared).unwrap()
        );
        let confirmation: DeclaredArchiveCopyFingerprint = verified["declared_copy_fingerprint"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap();
        let options = |retire_copy, selection| ArchiveWithdrawalOptions {
            declared_copies: declared.clone(),
            expected_declared_copies: Some(confirmation.clone()),
            intent,
            retire_copy,
            selection,
            review: review.clone(),
            max_read_bytes: SEGMENT_BYTES.try_into().unwrap(),
            filesystems: HistoryArchiveFilesystems {
                active: retire_copy.map(|_| filesystem.clone()),
                readers: vec![],
            },
        };
        let withdraw = async |options| {
            withdraw_archive_catalogs(&operator, &repository.directory, &repository.key, options)
                .await
        };
        let apply = async |retire_copy, selection| withdraw(options(retire_copy, selection)).await;
        let mut unconfirmed = options(None, original_selection());
        unconfirmed.expected_declared_copies = None;
        assert!(matches!(
            withdraw(unconfirmed).await,
            Err(crate::errors::ApiError::Conflict(_))
        ));
        if kind == StorageBackendKind::Postgres {
            use hubuum_storage_postgres::{PostgresFaultController, PostgresFaultPoint};
            let fault = PostgresFaultController::failing(
                PostgresFaultPoint::ArchiveWithdrawalBeforeReceipt,
            );
            assert!(fault.run(apply(None, original_selection())).await.is_err());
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
            // The signed decision survived a rolled-back catalog change. A
            // normal recovery pass withdraws that exact version and protects the
            // first receipt before the unresolved physical copies block release.
            assert!(
                reapply(&operator, &repository.directory, &repository.key)
                    .await
                    .is_err()
            );
            let recovered = operator.read_deletion_control().await.unwrap();
            assert_eq!(
                recovered.intents()[&intent]
                    .catalog_withdrawal()
                    .unwrap()
                    .withdrawn_descriptors(),
                1
            );
            assert!(
                !operator
                    .read_application_control()
                    .await
                    .unwrap()
                    .is_released_for(&recovered)
            );
        }
        let first = serde_json::to_value(apply(None, original_selection()).await.unwrap()).unwrap();
        assert_eq!(
            first["withdrawn_descriptors_this_attempt"],
            usize::from(kind == StorageBackendKind::Memory)
        );
        assert_eq!(first["blocked_archive_segments"], 1);
        assert_eq!(
            first["unverified_declared_copies"],
            verified["declared_copies"]
        );
        let mut omitted = options(None, original_selection());
        omitted.declared_copies = DeclaredArchiveCopies::default();
        omitted.expected_declared_copies = None;
        assert!(matches!(
            withdraw(omitted).await,
            Err(crate::errors::ApiError::Conflict(_))
        ));
        assert!(matches!(
            apply(Some(declared.entries()[0].id()), original_selection()).await,
            Err(crate::errors::ApiError::BadRequest(_))
        ));
        let substituted = ArchiveErasureSelection::Exact(
            HistoryArchiveRewriteTargets::try_new([selected]).unwrap(),
        );
        assert!(matches!(
            apply(None, substituted).await,
            Err(crate::errors::ApiError::Conflict(message)) if message.contains("original catalog window")
        ));
        let source = &first["archive_segments"][0];
        assert_eq!(source["block_reason"], "survivor_handoff_required");
        assert_eq!(source["selected_frames"], 1);
        assert_eq!(source["surviving_frames_at_review"], 1);
        assert_eq!(source["creation_intent_verified_at_handoff"], false);
        let copy = uuid::Uuid::parse_str(source["copy"].as_str().unwrap()).unwrap();
        assert!(!copy.is_nil());
        assert!(matches!(
            apply(Some(copy), original_selection()).await,
            Err(crate::errors::ApiError::Conflict(message)) if message.contains("survivor handoff")
        ));
        let fence = operator.read_application_control().await.unwrap().fence();
        let inventory = operator
            .history_archive_copy_history(selected, fence)
            .await
            .unwrap();
        assert!(inventory.current_location().is_none());
        assert_eq!(inventory.locations(), std::slice::from_ref(&original));
        assert_ne!(inventory.catalog_generation(), initial_generation);
        assert!(matches!(
            status(
                &operator,
                &repository.directory,
                &repository.key,
                Some(ArchiveCopyReview::CatalogWindow {
                    window,
                    expected: Some(expected.clone())
                })
            )
            .await,
            Err(crate::errors::ApiError::Conflict(_))
        ));
        let now_empty = status(
            &operator,
            &repository.directory,
            &repository.key,
            Some(ArchiveCopyReview::CatalogWindow {
                window,
                expected: None,
            }),
        )
        .await
        .unwrap();
        let now_empty = serde_json::to_value(now_empty).unwrap();
        assert_eq!(
            now_empty["archive_catalog_window"]["targets"],
            serde_json::json!([])
        );
        assert!(now_empty.get("archive_rewrite_fingerprint").is_none());
        let survivor = operator
            .history_archive_copy_history(rows[1].identity(), fence)
            .await
            .unwrap();
        assert_eq!(survivor.current_location(), Some(&original));
        let recovered =
            serde_json::to_value(apply(None, original_selection()).await.unwrap()).unwrap();
        assert_eq!(recovered["withdrawn_descriptors_this_attempt"], 0);
        assert_eq!(recovered["pending_archive_segments"], 0);
        assert_eq!(recovered["blocked_archive_segments"], 1);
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
        assert_eq!(recorded["blocked_copies"], 3);
        assert_eq!(recorded["pending_copies"], 0);
        assert_eq!(recorded["unbound_copies"], 0);
        assert_eq!(recorded["confirmed_managed_scope_completion"], false);
        assert_eq!(report["access_restricted"], true);
        use actix_web::{App, test, web};
        let app = test::init_service(
            App::new()
                .app_data(web::Data::new(http_context))
                .configure(crate::api::config),
        )
        .await;
        let response = test::call_service(
            &app,
            test::TestRequest::get()
                .uri(&format!("/api/v1/lifecycle-receipts/{intent}"))
                .insert_header(("Authorization", format!("Bearer {token}")))
                .to_request(),
        )
        .await;
        assert_eq!(response.status().as_u16(), 200, "{kind:?} admin receipt");
        assert_eq!(response.headers().get("Cache-Control").unwrap(), "no-store");
        let receipt: serde_json::Value = test::read_body_json(response).await;
        let mut expected: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/lifecycle/archive_erasure_receipt.json"
        ))
        .unwrap();
        expected["receipt_uuid"] = intent.to_string().into();
        expected["generation"] = recorded["generation"].as_i64().unwrap().to_string().into();
        expected["archive_rewrite_fingerprint"] = value["archive_rewrite_fingerprint"].clone();
        for field in ["window", "catalog_generation", "selection_fingerprint"] {
            expected["archive_selection"]["catalog_window"][field] = public_preview[field].clone();
        }
        expected["archive_selection"]["targets"][0] = serde_json::to_value(selected).unwrap();
        expected["archive_selection"]["retirement_blockers"][0]["copy"] = copy.to_string().into();
        assert_eq!(receipt, expected);
        if kind == StorageBackendKind::Postgres {
            // Restore the earlier catalog row from this dedicated database while
            // the independent repository still protects the completed withdrawal.
            restore_catalog_row(&owner_url, &before_withdrawal).await;
            recover(&operator, &repository.directory, &repository.key)
                .await
                .unwrap();
            let rotated = operator.read_application_control().await.unwrap().fence();
            assert_ne!(fence.incarnation(), rotated.incarnation());
            assert_eq!(
                operator
                    .history_archive_copy_history(selected, rotated)
                    .await
                    .unwrap()
                    .current_location(),
                Some(&original)
            );
            let before_replay = operator.read_deletion_control().await.unwrap();
            assert!(
                reapply(&operator, &repository.directory, &repository.key)
                    .await
                    .is_err()
            );
            let image = operator.read_application_control().await.unwrap();
            let replayed = operator.read_deletion_control().await.unwrap();
            assert_eq!(
                replayed, before_replay,
                "the original withdrawal and copy obligations survive replay"
            );
            assert!(!image.is_released_for(&replayed));
            assert!(
                operator
                    .history_archive_copy_history(selected, image.fence())
                    .await
                    .unwrap()
                    .current_location()
                    .is_none()
            );
            assert_eq!(
                operator
                    .history_archive_copy_history(rows[1].identity(), image.fence())
                    .await
                    .unwrap()
                    .current_location(),
                Some(&original)
            );
        }
        assert_whole_source_retirement(&operator, &repository, owned, filesystem, provider).await;
        mixed.verify_after_restart(&operator, &repository).await;
        let fence = operator.read_application_control().await.unwrap().fence();
        assert_eq!(
            operator
                .history_archive_copy_history(unrelated, fence)
                .await
                .unwrap()
                .retained_source_captures(),
            1
        );
    }
}

/// Install an older catalog image for exactly one resource in the disposable
/// erasure database. All subsequent recovery goes through the normal service.
async fn restore_catalog_row(owner_url: &str, catalog: &HistoryArchiveCatalog) {
    use diesel::{
        sql_query,
        sql_types::{BigInt, Jsonb, Uuid as SqlUuid},
    };
    use diesel_async::RunQueryDsl;
    use hubuum_storage_postgres::{PostgresStorageError, with_transaction};
    let owner = crate::test_support::postgres_test_pool(owner_url, 1);
    let resource = uuid::Uuid::from_bytes(*catalog.resource().as_bytes());
    let material = serde_json::to_value(catalog).unwrap();
    with_transaction(&owner, async |connection| {
        let deleted = sql_query("DELETE FROM hubuum_control.history_archive_catalogs WHERE resource=$1")
            .bind::<SqlUuid,_>(resource).execute(connection).await?;
        assert_eq!(deleted, 1);
        sql_query("INSERT INTO hubuum_control.history_archive_catalogs(resource,generation,material) VALUES ($1,$2,$3)")
            .bind::<SqlUuid,_>(resource)
            .bind::<BigInt,_>(catalog.generation().value())
            .bind::<Jsonb,_>(&material)
            .execute(connection).await?;
        Ok::<_, PostgresStorageError>(())
    }).await.unwrap();
}

async fn preview_catalog_over_http(
    ctx: &TestContext,
    window: HistoryArchiveCatalogWindow,
) -> serde_json::Value {
    let policy = Arc::new(MockTreetopBackend::new());
    let admin_context = AppContext::new(storage_handle(&ctx.context), policy.clone());
    let (origin, server) = super::http::listen(admin_context);
    let handle = server.handle();
    let server = actix_web::rt::spawn(server);
    let api = super::http::Api::new(origin);
    let preview = || api.preview_archive_catalog(&ctx.user.raw_token, &window);
    let denied = preview().await;
    assert_eq!(denied.status(), reqwest::StatusCode::FORBIDDEN);
    let _ = denied.bytes().await.unwrap();
    policy.add_admin_rule(ctx.fixture.owned_group.as_ref().unwrap().id().id());
    let response = preview().await.error_for_status().unwrap();
    assert!(
        response.headers()["Cache-Control"]
            .to_str()
            .unwrap()
            .contains("no-store")
    );
    let value = response.json().await.unwrap();
    drop(api);
    handle.stop(true).await;
    server.await.unwrap().unwrap();
    value
}

async fn assert_whole_source_retirement(
    operator: &StorageHandle,
    repository: &Fixture,
    descriptor: HistoryArchiveDescriptor,
    filesystem: crate::config::artifacts::HistoryArchiveFilesystem,
    provider: hubuum_artifacts::FilesystemArtifactStore,
) {
    use hubuum_artifacts::{ArtifactReader, ArtifactStore};

    let selected = descriptor.identity();
    let review = status(
        operator,
        &repository.directory,
        &repository.key,
        Some(ArchiveCopyReview::Single(selected)),
    )
    .await
    .unwrap();
    let review: ArchiveRewriteFingerprint = serde_json::from_value(
        serde_json::to_value(review).unwrap()["archive_rewrite_fingerprint"].clone(),
    )
    .unwrap();
    let intent = uuid::Uuid::new_v4();
    let apply = async |retire_copy| {
        let options = ArchiveWithdrawalOptions {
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
                active: Some(filesystem.clone()),
                readers: vec![],
            },
        };
        let result =
            withdraw_archive_catalogs(operator, &repository.directory, &repository.key, options)
                .await
                .unwrap();
        serde_json::to_value(result).unwrap()
    };
    let inventory = async || {
        let fence = operator.read_application_control().await.unwrap().fence();
        operator
            .history_archive_copy_history(selected, fence)
            .await
            .unwrap()
    };
    let before_withdrawal = inventory().await.catalog_generation().value();
    let withdrawn = apply(None).await;
    let empty_catalog = inventory().await;
    assert!(empty_catalog.current_location().is_none());
    assert_eq!(
        empty_catalog.catalog_generation().value(),
        before_withdrawal + 1
    );
    assert_eq!(
        empty_catalog.locations(),
        std::slice::from_ref(descriptor.location())
    );
    let obligation = &withdrawn["archive_segments"][0];
    assert_eq!(obligation["surviving_frames_at_review"], 0);
    assert_eq!(obligation["creation_intent_verified_at_handoff"], true);
    let copy = serde_json::from_value(obligation["copy"].clone()).unwrap();
    let reference = descriptor.location();
    let first_block = async || {
        ArtifactReader::open(&provider, reference)
            .await
            .unwrap()
            .next_block()
            .await
            .unwrap()
            .unwrap()
    };
    let before = first_block().await;
    let objects = repository.root.join("provider/artifacts");
    let backup = repository.root.join("archived-objects-backup");
    copy_fixture_directory(&objects, &backup);
    let reclaimed = apply(Some(copy)).await;
    assert_eq!(
        reclaimed["retirement_step"]["expired_source_inputs_reclaimed"],
        1
    );
    assert_eq!(
        reclaimed["retirement_step"]["physical_absence_verified"],
        false
    );
    assert_eq!(reclaimed["pending_archive_segments"], 1);
    assert_eq!(first_block().await, before);
    let queued_state = operator.read_deletion_control().await.unwrap();
    let checkpoint = repository.checkpoint_identity().await;
    let fence = operator.read_application_control().await.unwrap().fence();
    let queued_withdrawal = || {
        ArchiveCatalogWithdrawal::new(queued_state.clone(), intent, checkpoint.clone(), fence)
            .unwrap()
    };
    let result = apply(Some(copy)).await;
    assert_eq!(result["retirement_step"]["physical_absence_verified"], true);
    assert_eq!(result["pending_archive_segments"], 0);
    assert!(provider.published_manifest(reference).await.is_err());
    let original = operator.read_deletion_control().await.unwrap();
    // A command queued before physical removal must not replace its protected receipt.
    let inspection = ArchiveErasureInspection::new(
        review.clone(),
        [(reference.clone(), std::num::NonZeroUsize::MIN)].into(),
    )
    .unwrap();
    let stale = operator
        .prepare_archive_erasure(
            queued_state.clone(),
            intent,
            HistoryArchiveRewriteTargets::try_new([selected]).unwrap(),
            inspection,
        )
        .await;
    assert!(matches!(stale, Err(e) if e.kind() == StorageErrorKind::Conflict));
    let stale = operator
        .withdraw_archive_catalogs(queued_withdrawal())
        .await;
    assert!(matches!(stale, Err(e) if e.kind() == StorageErrorKind::Conflict));
    let commitment = original.intents()[&intent]
        .archive_retirement(copy)
        .unwrap()
        .commitment();
    let stale = operator
        .authorize_archive_segment_retirement(
            ArchiveSegmentRetirementRequest::new(queued_withdrawal(), copy, *commitment).unwrap(),
        )
        .await;
    assert!(matches!(stale, Err(e) if e.kind() == StorageErrorKind::Conflict));
    assert_eq!(operator.read_deletion_control().await.unwrap(), original);
    copy_fixture_directory(&backup, &objects);
    assert_eq!(first_block().await, before);
    let retry = apply(Some(copy)).await;
    assert_eq!(retry["retirement_step"], result["retirement_step"]);
    assert!(provider.published_manifest(reference).await.is_err());
    assert_eq!(operator.read_deletion_control().await.unwrap(), original);
}

fn copy_fixture_directory(source: &std::path::Path, destination: &std::path::Path) {
    // Restore the published objects in place, preserving the original filesystem issuer.
    std::fs::create_dir_all(destination).unwrap();
    assert!(
        std::process::Command::new("cp")
            .arg("-pR")
            .arg(source.join("."))
            .arg(destination)
            .status()
            .unwrap()
            .success()
    );
}
