mod restore_contract;
use hubuum_domain::ClassId;

use hubuum_domain::RelationLabel;
use std::time::Duration;

use chrono::Utc;
use diesel::ExpressionMethods;
use diesel_async::RunQueryDsl;
use hubuum::config::DEFAULT_DB_STATEMENT_TIMEOUT_MS;
use hubuum::events::{
    Action, ActorKind, EntityType, EventEntityId, MutationProvenance, NewEvent, PrincipalId, TaskId,
};
use hubuum::models::{
    BackupRequest, NewHubuumClass, NewHubuumClassRelation, ObjectRelationLimit,
    RESTORE_CONFIRMATION_PHRASE, RestoreConfirmRequest, RestoreInitiator, RestoreJobID,
    RestoreJobStatus, RestoreStageRequest, TaskStatus,
};
use hubuum::restores::{
    RestoreSettings, confirm_restore, execute_confirmed_restore, get_maintenance_state,
    reconcile_interrupted_restore, restore_status, stage_restore,
};
use hubuum::schema::{
    collections, events, hubuumclass, hubuumclass_history, hubuumclass_reachability,
    hubuumclass_relation, restore_jobs, restore_success_receipts, server_instances,
    system_maintenance, tasks,
};
use hubuum::storage::with_mutation_provenance;
use hubuum::test_support::RESTORE_TEST_LOCK;
use hubuum::test_support::{capture_backup_document, with_preserved_restore_image};
use hubuum::test_support::{create_audit_event, postgres_test_pool_with_timeout};
use hubuum::tests::TestScope;
use hubuum::traits::CanSave;
use hubuum_storage_core::{RestoreStorage, StorageBackupBudget, StorageRestoreArtifact};
use hubuum_storage_postgres::diesel_async_prelude::*;
use hubuum_storage_postgres::{PostgresPool, PostgresStorage, with_connection, with_transaction};
use rstest::rstest;
use tokio::time::timeout;
use tracing::instrument::WithSubscriber;
use uuid::Uuid;

fn database_url() -> String {
    hubuum::test_support::restore_test_migration_database_url()
}

fn runtime_database_url() -> String {
    hubuum::test_support::restore_test_runtime_database_url()
}

#[cfg(feature = "embedded-migrations")]
#[tokio::test]
async fn disposable_restore_verifies_browser_identity_namespaces() {
    use hubuum::models::{BackupDocument, BackupManifest};
    use hubuum_domain::{IdentityReference, ResourceIdentity, VersionIdentity};
    use hubuum_storage_core::{
        StorageBackupRow, StorageBackupStateSection, StorageIdentityEvidence,
        StorageIdentitySubject,
    };
    use serde_json::json;
    use std::process::Command;

    let _guard = RESTORE_TEST_LOCK.lock().await;
    let source = database_url();
    let target =
        std::env::var("HUBUUM_RESTORE_DRILL_DATABASE_URL").expect("empty restore drill database");
    let path = std::env::temp_dir().join(format!("hubuum-browser-drill-{}.json", Uuid::new_v4()));
    let captured = Command::new(env!("CARGO_BIN_EXE_hubuum-admin"))
        .args(["--database-url", &source, "--backup"])
        .arg(&path)
        .output()
        .unwrap();
    assert!(
        captured.status.success(),
        "{}",
        String::from_utf8_lossy(&captured.stderr)
    );
    let mut document: BackupDocument =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let scopes = document
        .state
        .sections
        .get_mut(&StorageBackupStateSection::IdentityScopes)
        .unwrap();
    let base_id = scopes
        .iter()
        .map(|row| row.get("id").unwrap().as_i64().unwrap())
        .max()
        .unwrap();
    let template = scopes[0].clone().into_value();
    for (index, (kind, namespace)) in [
        ("oidc", "https://issuer.example/realm"),
        (
            "oauth",
            r#"["https://issuer.example/profile","/id","string"]"#,
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let mut row = template.clone();
        row["id"] = json!(base_id + 1 + index as i64);
        row["name"] = json!(format!("drill_{kind}"));
        row["provider_kind"] = json!(kind);
        row["identity_namespace"] = json!(namespace);
        row["logical_identity"] = json!(
            StorageIdentityEvidence::try_new(
                Some(StorageIdentitySubject::Resource {
                    identity: IdentityReference::Known {
                        identity: ResourceIdentity::generate(),
                    },
                    version: VersionIdentity::generate(),
                }),
                Default::default(),
            )
            .unwrap()
        );
        scopes.push(StorageBackupRow::try_from_value(row).unwrap());
    }
    document.manifest = BackupManifest::from_sections(&document.state, document.history.as_ref());
    std::fs::write(&path, serde_json::to_vec(&document).unwrap()).unwrap();
    let result = Command::new(env!("CARGO_BIN_EXE_hubuum-admin"))
        .arg("--verify-backup")
        .arg(&path)
        .args(["--restore-test-database-url", &target, "--json"])
        .output()
        .unwrap();
    std::fs::remove_file(&path).unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let report: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(report["result"], "passed");
    assert_eq!(report["mode"], "isolated_restore");
}

#[tokio::test]
async fn interrupted_restore_is_reconciled_after_the_drain_transition() {
    let _guard = RESTORE_TEST_LOCK.lock().await;
    let pool = postgres_test_pool_with_timeout(&database_url(), 2, DEFAULT_DB_STATEMENT_TIMEOUT_MS);
    with_preserved_restore_image(&pool, exercise_interrupted_restore(pool.clone())).await;
}

async fn exercise_interrupted_restore(pool: PostgresPool) {
    let runtime_pool = postgres_test_pool_with_timeout(
        &runtime_database_url(),
        2,
        DEFAULT_DB_STATEMENT_TIMEOUT_MS,
    );
    let root_collection_id = with_connection(&pool, async |conn| {
        collections::table
            .filter(collections::parent_collection_id.is_null())
            .select(collections::id)
            .first::<i32>(conn)
            .await
    })
    .await
    .expect("root collection");
    let provenance_initiator_id = 12_345;
    let provenance_task_id = 54_321;
    let first_class = with_mutation_provenance(
        &pool,
        Some(MutationProvenance::worker(
            Some(PrincipalId::new(provenance_initiator_id).unwrap()),
            TaskId::new(provenance_task_id).unwrap(),
        )),
        NewHubuumClass {
            name: "restore_roundtrip_first".to_string(),
            description: "restore round-trip fixture".to_string(),
            collection_id: root_collection_id,
            json_schema: None,
            validate_schema: Some(false),
        }
        .save_without_events(&pool),
    )
    .await
    .expect("first class");
    let second_class = NewHubuumClass {
        name: "restore_roundtrip_second".to_string(),
        description: "restore round-trip fixture".to_string(),
        collection_id: root_collection_id,
        json_schema: None,
        validate_schema: Some(false),
    }
    .save_without_events(&pool)
    .await
    .expect("second class");
    let class_relation = NewHubuumClassRelation {
        from_hubuum_class_id: ClassId::new(first_class.id).unwrap(),
        to_hubuum_class_id: ClassId::new(second_class.id).unwrap(),
        forward_label: Some(RelationLabel::new("contains".into()).unwrap()),
        reverse_label: Some(RelationLabel::new("is in".into()).unwrap()),
        forward_template_alias: None,
        reverse_template_alias: None,
        from_max_relations: Some(ObjectRelationLimit::new(1).unwrap()),
        to_max_relations: None,
    }
    .save_without_events(&pool)
    .await
    .expect("class relation");
    let historical_task_id = hubuum::test_support::create_persisted_test_task(
        &pool,
        hubuum::test_support::persisted_internal_reindex_task_request(TaskStatus::Succeeded)
            .idempotency_key(Some("pre-backup-history".to_string()))
            .request_payload(None)
            .summary(Some("completed before backup".to_string()))
            .progress(
                hubuum_storage_core::StorageTaskProgress::try_new(1, 1, 1, 0)
                    .expect("non-negative progress should be valid"),
            )
            .initiator_principal_id(Some(
                PrincipalId::new(provenance_initiator_id).expect("test initiator id must be valid"),
            )),
    )
    .await
    .expect("historical task")
    .id;
    let historical_task_event = NewEvent::new(
        EntityType::Task,
        Action::Succeeded,
        ActorKind::Worker,
        "Historical task completed",
    )
    .unwrap()
    .with_entity_id(EventEntityId::new(historical_task_id).unwrap())
    .with_mutation_provenance(&MutationProvenance::worker(
        Some(PrincipalId::new(provenance_initiator_id).unwrap()),
        TaskId::new(historical_task_id).unwrap(),
    ));
    let historical_task_event_id = historical_task_event.event_id();
    create_audit_event(&pool, &historical_task_event)
        .await
        .expect("historical task event");
    let document = capture_backup_document(
        &pool,
        &BackupRequest {
            include_history: true,
        },
        StorageBackupBudget::new(256 * 1024 * 1024, 1_000_000).unwrap(),
    )
    .with_subscriber(
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::ERROR)
            .with_test_writer()
            .finish(),
    )
    .await
    .expect("full backup document");
    let document = serde_json::to_vec(&document).expect("serialize backup document");
    let settings = RestoreSettings::new(60, document.len() + 1).expect("restore settings");
    let initiator =
        RestoreInitiator::new(None, "test", "restore-roundtrip").expect("restore initiator");
    let request = RestoreStageRequest::new(
        initiator,
        StorageRestoreArtifact::from_reader(document.as_slice(), document.len()).unwrap(),
    )
    .expect("restore request");
    let staged = stage_restore(&pool, &settings, request)
        .await
        .expect("stage restore");
    let marker_task_id = hubuum::test_support::create_persisted_test_task(
        &pool,
        hubuum::test_support::persisted_internal_reindex_task_request(TaskStatus::Queued)
            .summary(Some("created after backup".to_string())),
    )
    .await
    .expect("post-backup marker task")
    .id;

    with_transaction(&pool, async |conn| {
        let interrupted_at = chrono::Utc::now().naive_utc() - chrono::Duration::seconds(61);
        let staged_at = interrupted_at - chrono::Duration::seconds(1);
        diesel::update(restore_jobs::table.filter(restore_jobs::id.eq(staged.id)))
            .set((
                restore_jobs::status.eq(RestoreJobStatus::Confirmed.as_str()),
                restore_jobs::confirmed_at.eq(Some(interrupted_at)),
                restore_jobs::created_at.eq(staged_at),
                restore_jobs::updated_at.eq(staged_at),
            ))
            .execute(conn)
            .await?;
        diesel::update(system_maintenance::table.filter(system_maintenance::id.eq(1_i16)))
            .set((
                system_maintenance::state.eq("draining"),
                system_maintenance::restore_job_id.eq(Some(staged.id)),
                system_maintenance::generation.eq(system_maintenance::generation + 1_i64),
            ))
            .execute(conn)
            .await?;
        Ok::<_, diesel::result::Error>(())
    })
    .await
    .expect("simulate interrupted restore after drain transition");

    reconcile_interrupted_restore(&pool)
        .await
        .expect("reconcile interrupted restore");

    let (
        success_receipt_exists,
        marker_exists,
        historical_task,
        historical_task_event,
        class_history_provenance,
        restore_event,
    ) = with_connection(&pool, async |conn| {
        let success_receipt = restore_success_receipts::table
            .filter(restore_success_receipts::id.eq(staged.id))
            .select(restore_success_receipts::id)
            .first::<i64>(conn)
            .await
            .optional()?;
        let marker = tasks::table
            .filter(tasks::id.eq(marker_task_id))
            // Rebuilt tasks may legitimately reuse an identifier after sequence restoration.
            .filter(tasks::summary.eq("created after backup"))
            .select(tasks::id)
            .first::<i32>(conn)
            .await
            .optional()?;
        let history = tasks::table
            .filter(tasks::id.eq(historical_task_id))
            .select((tasks::id, tasks::idempotency_key, tasks::initiator_user_id))
            .first::<(i32, Option<String>, Option<i32>)>(conn)
            .await
            .optional()?;
        let historical_task_event = events::table
            .filter(events::event_id.eq(historical_task_event_id.as_uuid()))
            .select((events::initiator_user_id, events::task_id))
            .first::<(Option<i32>, Option<i32>)>(conn)
            .await
            .optional()?;
        let class_history_provenance = hubuumclass_history::table
            .filter(hubuumclass_history::id.eq(first_class.id))
            .order(hubuumclass_history::history_id.asc())
            .select((
                hubuumclass_history::actor_kind,
                hubuumclass_history::initiator_user_id,
                hubuumclass_history::task_id,
            ))
            .first::<(Option<String>, Option<i32>, Option<i32>)>(conn)
            .await
            .optional()?;
        let restore_event = events::table
            .filter(events::entity_type.eq("restore"))
            .filter(events::action.eq("succeeded"))
            .order(events::id.desc())
            .select((events::actor_kind, events::metadata))
            .first::<(String, serde_json::Value)>(conn)
            .await
            .optional()?;
        Ok::<_, diesel::result::Error>((
            success_receipt,
            marker,
            history,
            historical_task_event,
            class_history_provenance,
            restore_event,
        ))
    })
    .await
    .expect("restored data lookup");
    assert_eq!(
        (
            success_receipt_exists,
            marker_exists,
            historical_task,
            restore_event.as_ref().map(|event| event.0.as_str()),
            restore_event
                .as_ref()
                .and_then(|event| event.1.get("backup_sha256"))
                .and_then(serde_json::Value::as_str),
        ),
        (
            Some(staged.id),
            None,
            Some((historical_task_id, None, Some(provenance_initiator_id))),
            Some("system"),
            Some(staged.sha256.as_str()),
        )
    );
    assert_eq!(
        historical_task_event,
        Some((Some(provenance_initiator_id), Some(historical_task_id)))
    );
    assert_eq!(
        class_history_provenance,
        Some((
            Some("worker".to_string()),
            Some(provenance_initiator_id),
            Some(provenance_task_id),
        ))
    );
    let (relation_exists, reachability_exists) = with_connection(&pool, async |conn| {
        let relation_exists = hubuumclass_relation::table
            .filter(hubuumclass_relation::id.eq(class_relation.id.id()))
            .select((
                hubuumclass_relation::id,
                hubuumclass_relation::from_max_relations,
                hubuumclass_relation::to_max_relations,
                hubuumclass_relation::forward_label,
                hubuumclass_relation::reverse_label,
            ))
            .first::<(
                i32,
                Option<i32>,
                Option<i32>,
                Option<String>,
                Option<String>,
            )>(conn)
            .await
            .optional()?;
        let reachability_exists = hubuumclass_reachability::table
            .filter(hubuumclass_reachability::ancestor_class_id.eq(first_class.id))
            .filter(hubuumclass_reachability::descendant_class_id.eq(second_class.id))
            .select(hubuumclass_reachability::depth)
            .first::<i32>(conn)
            .await
            .optional()?;
        Ok::<_, diesel::result::Error>((relation_exists, reachability_exists))
    })
    .await
    .expect("restored class graph");
    assert_eq!(
        (
            relation_exists,
            reachability_exists,
            get_maintenance_state(&pool).await.unwrap(),
        ),
        (
            Some((
                class_relation.id.id(),
                Some(1),
                None,
                Some("contains".into()),
                Some("is in".into())
            )),
            Some(1),
            "normal".to_string(),
        )
    );

    let initiator = RestoreInitiator::new(None, "test", "restore-confirmation")
        .expect("restore confirmation initiator");
    let request = RestoreStageRequest::new(
        initiator,
        StorageRestoreArtifact::from_reader(document.as_slice(), document.len()).unwrap(),
    )
    .expect("restore request");
    let confirmed_stage = stage_restore(&runtime_pool, &settings, request)
        .await
        .expect("stage confirmation-path restore");
    let capability = confirmed_stage
        .restore_capability
        .clone()
        .expect("restore capability");
    let confirmed = confirm_restore(
        &runtime_pool,
        RestoreJobID::new(confirmed_stage.id).expect("positive staged restore id"),
        &RestoreConfirmRequest {
            restore_capability: capability.clone(),
            sha256: confirmed_stage.sha256,
            confirmation: RESTORE_CONFIRMATION_PHRASE.to_string(),
        },
    )
    .await
    .expect("queue restore through runtime storage");
    assert_eq!(confirmed.status, RestoreJobStatus::Confirmed);

    assert!(
        execute_confirmed_restore(&pool)
            .await
            .expect("apply restore through migration storage")
    );
    let completed = restore_status(
        &runtime_pool,
        RestoreJobID::new(confirmed_stage.id).expect("positive staged restore id"),
        &capability,
    )
    .await
    .expect("poll completed restore through runtime storage");
    let remaining_restore_jobs = with_connection(&pool, async |conn| {
        restore_jobs::table.count().get_result::<i64>(conn).await
    })
    .await
    .expect("remaining restore jobs");
    let success_receipts = with_connection(&pool, async |conn| {
        restore_success_receipts::table
            .count()
            .get_result::<i64>(conn)
            .await
    })
    .await
    .expect("successful restore receipts");
    assert_eq!(
        (completed.status, remaining_restore_jobs, success_receipts),
        (RestoreJobStatus::Succeeded, 0, 1)
    );
}

#[rstest]
#[case::previously_busy(false)]
#[case::previously_drained(true)]
#[tokio::test]
async fn repeated_restores_wait_for_current_generation_drain(#[case] previously_drained: bool) {
    let _guard = RESTORE_TEST_LOCK.lock().await;
    let pool = postgres_test_pool_with_timeout(&database_url(), 2, DEFAULT_DB_STATEMENT_TIMEOUT_MS);
    with_preserved_restore_image(
        &pool,
        exercise_generation_drain(pool.clone(), previously_drained),
    )
    .await;
}

async fn exercise_generation_drain(pool: PostgresPool, previously_drained: bool) {
    let scope = TestScope::new();
    let runtime_pool = postgres_test_pool_with_timeout(
        &runtime_database_url(),
        2,
        DEFAULT_DB_STATEMENT_TIMEOUT_MS,
    );
    let backend = PostgresStorage::unobserved(runtime_pool.clone());
    let instance_id = Uuid::new_v4();
    let root_collection_id = with_connection(&pool, async |conn| {
        collections::table
            .filter(collections::parent_collection_id.is_null())
            .select(collections::id)
            .first::<i32>(conn)
            .await
    })
    .await
    .expect("root collection");

    for cycle in 0..2 {
        // Drain coordination is independent of history. Restoring all history left by
        // earlier suites makes the completion deadline depend on their fixture volume.
        let document = capture_backup_document(
            &pool,
            &BackupRequest {
                include_history: false,
            },
            StorageBackupBudget::new(256 * 1024 * 1024, 1_000_000).unwrap(),
        )
        .await
        .expect("full backup");
        let document = serde_json::to_vec(&document).expect("serialize backup");
        let settings = RestoreSettings::new(60, document.len() + 1).unwrap();
        let initiator = RestoreInitiator::new(None, "test", scope.scoped_name("drain")).unwrap();
        let staged = stage_restore(
            &runtime_pool,
            &settings,
            RestoreStageRequest::new(
                initiator,
                StorageRestoreArtifact::from_reader(document.as_slice(), document.len()).unwrap(),
            )
            .unwrap(),
        )
        .await
        .expect("stage restore");
        let capability = staged.restore_capability.clone().unwrap();
        let job_id = RestoreJobID::new(staged.id).unwrap();
        let marker = NewHubuumClass {
            name: scope.scoped_name(&format!("drain_marker_{cycle}")),
            description: "must survive until every instance drains".to_string(),
            collection_id: root_collection_id,
            json_schema: None,
            validate_schema: Some(false),
        }
        .save_without_events(&runtime_pool)
        .await
        .expect("post-backup marker");

        backend
            .tick_restore_coordinator(instance_id, &|| false, false)
            .await
            .expect("heartbeat before confirmation");
        // A drained acknowledgement from an earlier generation must not permit
        // replacement either. Hold this heartbeat fixed until the executor waits.
        with_connection(&pool, async |conn| {
            diesel::update(server_instances::table.find(instance_id))
                .set(server_instances::drained.eq(previously_drained))
                .execute(conn)
                .await
        })
        .await
        .expect("set previous generation acknowledgement");
        confirm_restore(
            &runtime_pool,
            job_id,
            &RestoreConfirmRequest {
                restore_capability: capability.clone(),
                sha256: staged.sha256,
                confirmation: RESTORE_CONFIRMATION_PHRASE.to_string(),
            },
        )
        .await
        .expect("confirm restore");

        let (generation, instances) = backend
            .get_restore_drain_state(Utc::now() - chrono::Duration::seconds(10))
            .await
            .expect("lagging heartbeat must remain a valid pending instance")
            .into_parts();
        let instance = instances
            .iter()
            .find(|instance| instance.instance_id() == instance_id)
            .expect("lagging instance must not be filtered out");
        assert_ne!(instance.maintenance_generation(), generation);

        let execution = execute_confirmed_restore(&pool);
        tokio::pin!(execution);
        assert!(
            timeout(Duration::from_millis(250), &mut execution)
                .await
                .is_err(),
            "restore must wait for the current generation acknowledgement"
        );

        backend
            .tick_restore_coordinator(instance_id, &|| false, false)
            .await
            .expect("observe new generation while still busy");
        assert!(
            timeout(Duration::from_millis(250), &mut execution)
                .await
                .is_err(),
            "a current generation heartbeat must still wait for active work"
        );
        let marker_exists = with_connection(&pool, async |conn| {
            hubuumclass::table
                .find(marker.id)
                .count()
                .get_result::<i64>(conn)
                .await
        })
        .await
        .expect("marker before drain");
        assert_eq!(marker_exists, 1, "replacement must not begin before drain");

        backend
            .tick_restore_coordinator(instance_id, &|| true, false)
            .await
            .expect("acknowledge current generation as drained");
        assert!(
            timeout(Duration::from_secs(10), &mut execution)
                .await
                .expect("restore must complete after drain")
                .expect("restore must succeed")
        );
        let completed = restore_status(&runtime_pool, job_id, &capability)
            .await
            .unwrap();
        assert_eq!(completed.status, RestoreJobStatus::Succeeded);
        let marker_exists = with_connection(&pool, async |conn| {
            hubuumclass::table
                .find(marker.id)
                .count()
                .get_result::<i64>(conn)
                .await
        })
        .await
        .expect("marker after replacement");
        assert_eq!(
            marker_exists, 0,
            "successful restore must remove the marker"
        );
    }
}
