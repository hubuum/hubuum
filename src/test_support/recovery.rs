mod expiry_history;

use chrono::{DateTime, Utc};
use futures_util::FutureExt;
use hubuum_domain::{
    ClassId, ClassRelationId, CollectionId, ComputedFieldDefinitionId, ObjectId, PrincipalId,
    ResourceId, TaskId,
};
use hubuum_storage_core::*;
use hubuum_storage_core::{StorageTaskClaimRequest, TaskWorkerId};
use hubuum_storage_memory::MemoryStorage;
use hubuum_storage_postgres::test_support::{TestTaskCreate, create_task, running_fixture_lease};
use hubuum_storage_postgres::{
    PostgresFaultController, PostgresFaultPoint, PostgresPool, PostgresStorage,
};
use serde_json::{Value, json};
use std::panic::{AssertUnwindSafe, resume_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::errors::ApiError;
use crate::events::EventContext;
use crate::models::backup::HISTORICAL_BACKUP_MANIFEST_EXCLUSIONS;
use crate::models::{
    BackupDocument, BackupHistory, BackupManifest, BackupRequest, BackupState,
    CURRENT_BACKUP_VERSION, RESTORE_CONFIRMATION_PHRASE, RestoreConfirmRequest, RestoreInitiator,
    RestoreJobID, RestoreJobStatus, RestoreStageRequest,
};
use crate::restores::{
    RestoreSettings, confirm_restore, execute_confirmed_restore, restore_status, stage_restore,
};
use crate::storage::{StorageBackendKind, StorageContext, StorageHandle, storage_handle};
use crate::tests::TestScope;

/// Build an editable envelope for fixtures from the production replay capture.
pub async fn capture_backup_document(
    backend: &impl crate::storage::StorageContext,
    request: &BackupRequest,
    budget: StorageBackupBudget,
) -> Result<BackupDocument, ApiError> {
    let replay = crate::restores::replay::capture(backend, request.include_history, budget).await?;
    let (state, history) = replay.snapshot.materialize()?.into_parts();
    let mut document = replay.metadata;
    document.state = BackupState { sections: state };
    document.history = history.map(|sections| BackupHistory { sections });
    Ok(document)
}

async fn full_restore_image(storage: &StorageHandle) -> Result<StorageBackupSnapshot, ApiError> {
    Ok(storage
        .capture_backup_replay(
            true,
            StorageBackupBudget::new(256 * 1024 * 1024, 1_000_000).unwrap(),
        )
        .await?
        .materialize()?)
}

/// Preserve the runner's full application image around destructive restore tests.
/// The caller holds RESTORE_TEST_LOCK through the final restore, including on panic.
pub async fn with_preserved_restore_image<T>(
    context: &impl StorageContext,
    test: impl Future<Output = T>,
) -> T {
    let storage = storage_handle(context);
    let original = full_restore_image(&storage)
        .await
        .expect("capture original restore database");
    let result = AssertUnwindSafe(test).catch_unwind().await;
    restore_snapshot(&storage, original)
        .await
        .expect("restore original state and history");
    result.unwrap_or_else(|panic| resume_unwind(panic))
}

/// A real terminal backup and artifact without capturing the accumulated
/// contents of the shared integration database for an authorization check.
pub async fn seed_completed_backup(
    pool: &PostgresPool,
    administrator: i32,
) -> Result<TaskId, ApiError> {
    let storage = StorageHandle::postgres(pool.clone());
    let request = BackupRequest {
        include_history: false,
    };
    let document = capture_backup_document(
        &StorageHandle::memory(),
        &request,
        StorageBackupBudget::new(1024 * 1024, 1_000).unwrap(),
    )
    .await?;
    // Insert with a live lease so a concurrent worker cannot start a real backup.
    let task = create_task(
        pool,
        TestTaskCreate::new(
            StorageTaskKind::Backup,
            StorageTaskStatus::Running,
            PrincipalId::new(administrator)?,
        )
        .request_payload(Some(serde_json::to_value(request)?)),
    )
    .await
    .map_err(StorageError::from)?;
    let lease = running_fixture_lease(pool, task.id())
        .await
        .map_err(StorageError::from)?;
    let expires = Utc::now() + chrono::Duration::hours(1);
    let artifact = StorageBackupTaskArtifact::try_new(serde_json::to_vec(&document)?, expires)?;
    storage
        .complete_task(StorageTaskCompletion::new(
            StorageTaskTerminalUpdate::new(
                lease,
                StorageTaskTerminalStatus::Succeeded,
                StorageTaskResultCounts::try_new(1, 1, 0).unwrap(),
            ),
            StorageTaskEventInput::new("succeeded", "backup fixture"),
            StorageTaskCompletionPayload::Backup(artifact),
        ))
        .await?;
    Ok(task.id())
}

pub struct RestoreContractFixture {
    kind: StorageBackendKind,
    storage: StorageHandle,
    actor_id: PrincipalId,
    collection_id: CollectionId,
    class: StorageResolvedClass,
    query_usage_id: ResourceId,
    template: StorageExportTemplate,
    remote: StorageRemoteTarget,
    retired_class_id: ClassId,
    retired_definition_at: DateTime<Utc>,
    scope: TestScope,
    mutation: AtomicUsize,
    original: StorageBackupSnapshot,
}

impl RestoreContractFixture {
    pub fn storage(&self) -> &StorageHandle {
        &self.storage
    }

    /// Separate runtime-role productive handle for native read certification;
    /// the memory adapter preserves its existing complete opaque instance.
    pub fn runtime_read_storage(&self, runtime_pool: PostgresPool) -> StorageHandle {
        match self.kind {
            StorageBackendKind::Postgres => {
                super::restore_contract_storage(self.kind, runtime_pool)
            }
            StorageBackendKind::Memory => self.storage.clone(),
        }
    }

    /// Close the fixture collection through the ordinary observed mutation boundary.
    pub async fn close_collection_history(&self) -> Result<(), ApiError> {
        self.storage
            .collection_store()
            .update_collection(
                self.collection_id,
                crate::storage::StorageCollectionUpdate::new(
                    None,
                    Some(format!(
                        "closed archive source {}",
                        self.mutation.fetch_add(1, Ordering::SeqCst)
                    )),
                ),
                &EventContext::system(),
            )
            .await?
            .into_value();
        Ok(())
    }

    pub async fn create_class(&self, name: &str) -> Result<StorageClass, ApiError> {
        Ok(self
            .storage
            .class_store()
            .create_class(
                StorageClassCreate::builder(name, self.collection_id, "identity reuse").build(),
                &EventContext::system(),
            )
            .await?
            .into_value())
    }

    pub async fn update_class_description(
        &self,
        id: ClassId,
        description: String,
    ) -> Result<(), ApiError> {
        let classes = self.storage.class_store();
        let class = classes.resolve_class(StorageClassSelector::Id(id)).await?;
        classes
            .update_class(
                &class,
                StorageClassUpdate::builder()
                    .description(Some(description))
                    .build(),
                &EventContext::system(),
            )
            .await?
            .into_value();
        Ok(())
    }

    pub async fn create_object(
        &self,
        class_id: ClassId,
        name: &str,
    ) -> Result<StorageObject, ApiError> {
        let class = self
            .storage
            .class_store()
            .resolve_class(StorageClassSelector::Id(class_id))
            .await?;
        Ok(self
            .storage
            .object_store()
            .create_object(
                &class,
                StorageObjectCreate::new(
                    name,
                    class.class().collection_id(),
                    class_id,
                    json!({}),
                    "restore fixture",
                ),
                &EventContext::system(),
            )
            .await?
            .into_value())
    }

    pub async fn rename_object(&self, id: ObjectId, name: &str) -> Result<(), ApiError> {
        let objects = self.storage.object_store();
        let object = objects.get_object(id).await?;
        objects
            .update_object(
                &object,
                StorageObjectUpdate::builder()
                    .name(Some(name.into()))
                    .build(),
                &EventContext::system(),
            )
            .await?
            .into_value();
        Ok(())
    }

    pub async fn create_collection(
        &self,
        name: &str,
        description: &str,
    ) -> Result<StorageCollection, ApiError> {
        Ok(self
            .storage
            .collection_store()
            .create_collection(
                StorageCollectionCreate::new(
                    name,
                    description,
                    hubuum_domain::GroupId::new(1)?,
                    None,
                ),
                &EventContext::system(),
            )
            .await?
            .into_value())
    }

    pub async fn update_collection_description(
        &self,
        id: CollectionId,
        description: String,
    ) -> Result<(), ApiError> {
        self.storage
            .collection_store()
            .update_collection(
                id,
                StorageCollectionUpdate::new(None, Some(description)),
                &EventContext::system(),
            )
            .await?
            .into_value();
        Ok(())
    }

    pub async fn new(kind: StorageBackendKind, pool: PostgresPool) -> Result<Self, ApiError> {
        let storage = super::restore_contract_storage(kind, pool);
        Self::with_storage(kind, storage).await
    }

    /// Observe the complete restore/reapplication service on either real adapter.
    pub async fn new_with_observer(
        kind: StorageBackendKind,
        pool: PostgresPool,
        observer: Arc<dyn StorageObserver>,
    ) -> Result<Self, ApiError> {
        let storage = match kind {
            StorageBackendKind::Postgres => StorageHandle::from_registered_backend_with_observer(
                PostgresStorage::unobserved(pool),
                observer,
            ),
            StorageBackendKind::Memory => {
                StorageHandle::from_registered_backend_with_observer(MemoryStorage::new(), observer)
            }
        };
        Self::with_storage(kind, storage).await
    }

    async fn with_storage(
        kind: StorageBackendKind,
        storage: StorageHandle,
    ) -> Result<Self, ApiError> {
        let original = full_restore_image(&storage).await?;
        let scope = TestScope::new();
        let context = EventContext::system();
        let actor = storage
            .create_user(StorageUserCreate::new(
                None,
                scope.scoped_name("actor"),
                "recovery-contract-password-hash",
                None,
                None,
                context.clone(),
            ))
            .await?
            .into_value();
        let actor_id = PrincipalId::new(actor.into_parts().id().id())?;
        let group = storage
            .create_group(
                StorageGroupCreate::new(
                    None,
                    scope.scoped_name("owner"),
                    Some("recovery contract".to_string()),
                ),
                &context,
            )
            .await
            .unwrap()
            .into_value();
        let collection = storage
            .collection_store()
            .create_collection(
                StorageCollectionCreate::new(
                    scope.scoped_name("collection"),
                    "recovery contract",
                    group.id(),
                    None,
                ),
                &context,
            )
            .await
            .unwrap()
            .into_value();
        let class = storage
            .class_store()
            .create_class(
                StorageClassCreate::builder(
                    scope.scoped_name("class"),
                    collection.id(),
                    "recovery contract",
                )
                .build(),
                &context,
            )
            .await
            .unwrap()
            .into_value();
        let other = storage
            .class_store()
            .create_class(
                StorageClassCreate::builder(
                    scope.scoped_name("other"),
                    collection.id(),
                    "recovery contract",
                )
                .schema_policy(
                    StorageClassSchemaPolicy::try_from_parts(Some(json!(true)), true).unwrap(),
                )
                .build(),
                &context,
            )
            .await
            .unwrap()
            .into_value();
        // A deleted definition survives only in authoritative history. Every
        // restore generation must retain it without recreating a live field.
        let (retired, _) = storage.create_shared_computed_field(StorageSharedComputedFieldCreate::new(
            class.id(), collection.id(), actor_id,
            StorageComputedFieldDefinitionInput::new(serde_json::from_value(json!({
                "key": "retired_recovery_field", "label": "Retired recovery field", "description": "",
                "operation": {"type":"first_non_null", "paths":["/retained"]},
                "result_type":"string", "enabled": true
            })).unwrap()), context.clone()
        )).await?.into_value().into_parts();
        let retired_class = storage
            .class_store()
            .create_class(
                StorageClassCreate::builder(
                    scope.scoped_name("retired_class"),
                    collection.id(),
                    "retained identity",
                )
                .build(),
                &context,
            )
            .await?
            .into_value();
        let retired_class_id = retired_class.id();
        let retired_definition_at = Utc::now();
        let retired_class = storage
            .class_store()
            .resolve_class(StorageClassSelector::Id(retired_class_id))
            .await?;
        storage
            .class_store()
            .delete_class(&retired_class, &context)
            .await?
            .into_value();
        storage
            .delete_shared_computed_field(StorageSharedComputedFieldDelete::new(
                class.id(),
                collection.id(),
                ComputedFieldDefinitionId::from(retired.metadata().id()),
                actor_id,
                context.clone(),
            ))
            .await?
            .into_value();
        let query_usage = storage
            .create_query_usage(StorageQueryUsageCreate::new(
                StorageQueryUsageScope::new(class.id(), collection.id()),
                StorageQueryUsagePattern::try_new(
                    "serial",
                    StorageQueryUsageValueType::String,
                    vec![StorageQueryUsageOperation::Equals],
                )
                .unwrap(),
                EventContext::user(actor_id, None, None),
            ))
            .await?
            .into_value();
        let resolved = storage
            .class_store()
            .resolve_class(StorageClassSelector::Id(class.id()))
            .await
            .unwrap();
        let resolved_other = storage
            .class_store()
            .resolve_class(StorageClassSelector::Id(other.id()))
            .await
            .unwrap();
        let object = storage
            .object_store()
            .create_object(
                &resolved,
                StorageObjectCreate::new(
                    scope.scoped_name("object"),
                    collection.id(),
                    class.id(),
                    Value::Null,
                    "recovery contract",
                ),
                &context,
            )
            .await
            .unwrap()
            .into_value();
        let other_object = storage
            .object_store()
            .create_object(
                &resolved_other,
                StorageObjectCreate::new(
                    scope.scoped_name("other_object"),
                    collection.id(),
                    other.id(),
                    json!({"restored": true}),
                    "recovery contract",
                ),
                &context,
            )
            .await
            .unwrap()
            .into_value();
        let relation = storage
            .class_relation_store()
            .prepare_class_relation(
                StorageClassRelationCreate::builder(class.id(), other.id()).build(),
            )
            .await
            .unwrap();
        let relation = storage
            .class_relation_store()
            .create_class_relation(&relation, &context)
            .await
            .unwrap()
            .into_value();
        let object_relation = storage
            .object_relation_store()
            .prepare_object_relation(StorageObjectRelationCreateSelector::Explicit(
                StorageObjectRelationCreate::new(
                    object.id(),
                    other_object.id(),
                    ClassRelationId::from(relation.relation().metadata().id()),
                ),
            ))
            .await
            .unwrap();
        let _ = storage
            .object_relation_store()
            .create_object_relation(&object_relation, &context)
            .await
            .unwrap();
        let template = storage
            .create_export_template(StorageExportTemplateCreate::new(
                collection.id(),
                scope.scoped_name("template"),
                StorageExportTemplateDefinition::new(
                    "recovery contract",
                    "text/plain",
                    "{}",
                    "fragment",
                ),
                context.clone(),
            ))
            .await
            .unwrap();
        let remote = storage
            .create_remote_target(StorageRemoteTargetCreate::new(
                collection.id(),
                scope.scoped_name("remote"),
                StorageRemoteTargetDefinition::new(
                    "recovery contract",
                    StorageRemoteTargetTransport::try_new(
                        StorageRemoteTargetHttpMethod::Get,
                        "https://example.invalid",
                        json!({}),
                        None,
                        json!({}),
                        1000,
                    )
                    .unwrap(),
                    StorageRemoteTargetPolicy::try_new(
                        None,
                        vec![StorageRemoteTargetSubjectType::Collection],
                        true,
                    )
                    .unwrap(),
                ),
                context,
            ))
            .await
            .unwrap();
        Ok(Self {
            kind,
            original,
            storage,
            actor_id,
            collection_id: collection.id(),
            class: resolved,
            query_usage_id: query_usage.metadata().id(),
            template: template.into_value(),
            remote: remote.into_value(),
            retired_class_id,
            retired_definition_at,
            scope,
            mutation: AtomicUsize::new(0),
        })
    }
}

impl RestoreContractFixture {
    pub async fn seed_auth_interaction(&self) -> Result<StorageInteractionAccess, ApiError> {
        use hubuum_domain::{
            InteractionAuthority, InteractionBinding, InteractionClientId, InteractionDigest,
            InteractionId, InteractionLifecycle, InteractionMode, InteractionProviderId,
        };
        let revision = self
            .storage
            .load_runtime_settings()
            .await?
            .record(StorageRuntimeSettingsGroup::Authentication)
            .revision();
        let binding = InteractionBinding::try_new(
            InteractionId::new(uuid::Uuid::new_v4()).unwrap(),
            InteractionProviderId::local(),
            InteractionClientId::new("restore-contract").unwrap(),
            revision,
            InteractionAuthority::login(),
        )
        .unwrap();
        let secret = InteractionDigest::new("a".repeat(64)).unwrap();
        let access =
            StorageInteractionAccess::new(binding.id(), binding.client().clone(), secret.clone());
        let now = Utc::now();
        let lifecycle = InteractionLifecycle::try_new(
            binding,
            InteractionMode::Credentials,
            now,
            now + chrono::Duration::minutes(5),
        )
        .unwrap();
        self.storage
            .create_auth_interaction(
                StorageInteractionCreate::builder(lifecycle, secret)
                    .try_build()
                    .unwrap(),
            )
            .await?;
        Ok(access)
    }
    pub async fn auth_interaction_exists(
        &self,
        access: StorageInteractionAccess,
    ) -> Result<bool, ApiError> {
        match self
            .storage
            .advance_auth_interaction(StorageInteractionCommand::new(
                StorageInteractionAuthorization::Redemption(access),
                StorageInteractionAction::Poll,
            ))
            .await
        {
            Ok(_) => Ok(true),
            Err(error) if error.kind() == StorageErrorKind::AuthenticationRequired => Ok(false),
            Err(error) => Err(error.into()),
        }
    }

    pub async fn retention_claim(&self) -> StorageEventRetentionBatch {
        self.storage
            .claim_event_retention_batch(
                hubuum_domain::EventRetentionSettings::new(10_000, 10_000, 10).unwrap(),
            )
            .await
            .unwrap()
            .unwrap()
    }

    pub async fn complete_retention(
        &self,
        id: StorageEventRetentionBatchId,
    ) -> Result<StorageEventRetentionSummary, StorageError> {
        self.storage.complete_event_retention_batch(id).await
    }

    pub async fn restore_original(&self) -> Result<(), ApiError> {
        restore_snapshot(&self.storage, self.original.clone())
            .await
            .map(|_| ())
    }
    /// Restore fixture data while retaining and independently protecting the
    /// actual current authority; fixture-only control teardown follows later.
    pub async fn restore_original_with_recovery(
        &self,
        directory: &std::path::Path,
        key: &std::path::Path,
    ) -> Result<(), ApiError> {
        self.restore_with_recovery(self.original.clone(), directory, key)
            .await
            .map(|_| ())
    }

    pub async fn capture(&self, include_history: bool) -> Result<StorageBackupSnapshot, ApiError> {
        let document = capture_backup_document(
            &self.storage,
            &BackupRequest { include_history },
            StorageBackupBudget::new(256 * 1024 * 1024, 1_000_000).unwrap(),
        )
        .await?;
        Ok(StorageBackupSnapshot::try_new(
            document.state.sections,
            document.history.map(|history| history.sections),
        )
        .map_err(StorageValidationError::into_request_error)?)
    }

    pub async fn restore(
        &self,
        snapshot: StorageBackupSnapshot,
    ) -> Result<StorageRestoreIdentityContext, ApiError> {
        restore_snapshot(&self.storage, snapshot).await
    }

    pub fn actor_id(&self) -> PrincipalId {
        self.actor_id
    }

    /// Recover the current signed image without changing the authority or replacing data.
    pub async fn recover_current_image(
        &self,
        directory: &std::path::Path,
        key: &std::path::Path,
    ) -> Result<(), ApiError> {
        use crate::services::deletion_recovery;
        deletion_recovery::checkpoint(&self.storage, directory, key, false).await?;
        deletion_recovery::recover(&self.storage, directory, key).await?;
        deletion_recovery::reapply(&self.storage, directory, key).await?;
        Ok(())
    }

    /// Initialize fixture repositories only before any policy or decision exists.
    pub async fn initialize_recovery(
        &self,
        directory: &std::path::Path,
        key: &std::path::Path,
    ) -> Result<(), ApiError> {
        crate::services::deletion_recovery::checkpoint(&self.storage, directory, key, true)
            .await
            .map(|_| ())
    }

    /// Use the same explicit protected recovery options as administrator restore.
    pub async fn restore_with_recovery(
        &self,
        snapshot: StorageBackupSnapshot,
        directory: &std::path::Path,
        key: &std::path::Path,
    ) -> Result<StorageRestoreIdentityContext, ApiError> {
        crate::services::deletion_recovery::checkpoint(&self.storage, directory, key, false)
            .await?;
        let options: crate::config::ControlRecoveryOptions =
            serde_json::from_value(json!({"directory":directory,"key":key})).map_err(|_| {
                ApiError::InternalServerError("Invalid recovery fixture paths".into())
            })?;
        restore_versioned_snapshot_with_recovery(
            &self.storage,
            snapshot,
            CURRENT_BACKUP_VERSION,
            Some(&options),
        )
        .await
    }

    /// Run the confirmed restore with signed recovery. After the data commits,
    /// a retry resumes reapplication without replacing the data again.
    pub async fn resume_restore_with_recovery(
        &self,
        directory: &std::path::Path,
        key: &std::path::Path,
    ) -> Result<(), ApiError> {
        let options: crate::config::ControlRecoveryOptions =
            serde_json::from_value(json!({"directory":directory,"key":key})).map_err(|_| {
                ApiError::InternalServerError("Invalid recovery fixture paths".into())
            })?;
        crate::restores::execute_confirmed_restore_with_recovery(&self.storage, &options)
            .await
            .map(|_| ())
    }

    /// Leave a confirmed backup ready for its executor while a recovery worker
    /// owns a signed request for the currently quarantined application.
    pub async fn prepare_restore_during_history_recovery(
        &self,
        snapshot: StorageBackupSnapshot,
        directory: &std::path::Path,
        key: &std::path::Path,
    ) -> Result<HistoryExposureProtection, ApiError> {
        use crate::services::deletion_recovery::{
            checkpoint, history_replay_fixture_protection, recover,
        };
        checkpoint(&self.storage, directory, key, false).await?;
        stage_and_confirm_snapshot(&self.storage, snapshot, CURRENT_BACKUP_VERSION).await?;
        recover(&self.storage, directory, key).await?;
        history_replay_fixture_protection(&self.storage, directory, key).await
    }

    pub async fn restore_legacy(
        &self,
        snapshot: StorageBackupSnapshot,
        version: i32,
    ) -> Result<StorageRestoreIdentityContext, ApiError> {
        restore_versioned_snapshot(&self.storage, snapshot, version).await
    }

    pub fn task_request(&self, kind: StorageTaskKind) -> StorageTaskCreateRequestBuilder {
        StorageTaskCreateRequest::builder(kind, self.actor_id, json!({"input": "retained"}), 1)
    }

    pub async fn create_task(&self, kind: StorageTaskKind) -> Result<TaskId, ApiError> {
        let outcome = self
            .storage
            .create_task(self.task_request(kind).try_build()?)
            .await?;
        Ok(crate::tests::asserts::expect_legacy_task(outcome).id())
    }

    pub async fn seed_terminal_artifact(
        &self,
        payload: StorageTaskCompletionPayload,
    ) -> Result<(), ApiError> {
        let task_id = self.create_task(payload.task_kind()).await?;
        let claim = self
            .storage
            .claim_next_task(StorageTaskClaimRequest::new(
                TaskWorkerId::generate(),
                StorageTaskLeaseDuration::from_milliseconds(60_000).unwrap(),
            ))
            .await?
            .unwrap();
        assert_eq!(claim.task().id(), task_id);
        self.storage
            .complete_task(StorageTaskCompletion::new(
                StorageTaskTerminalUpdate::new(
                    claim.lease().clone(),
                    StorageTaskTerminalStatus::Succeeded,
                    StorageTaskResultCounts::try_new(1, 1, 0).unwrap(),
                ),
                StorageTaskEventInput::new("succeeded", "retained completion"),
                payload,
            ))
            .await?;
        Ok(())
    }

    /// Adapter-native failure seam; shared tests own the rollback expectations.
    pub async fn fail_restore(&self, snapshot: StorageBackupSnapshot) -> Result<(), ApiError> {
        let (id, _) =
            stage_and_confirm_snapshot(&self.storage, snapshot.clone(), CURRENT_BACKUP_VERSION)
                .await
                .expect("stage and confirm the valid rollback fixture");
        let job_id = id;
        let snapshot = match self.kind {
            StorageBackendKind::Postgres => snapshot,
            StorageBackendKind::Memory => {
                // Fail identity decoding after resources have been prepared in
                // the detached replacement. This never reaches normal staging.
                let (mut state, history) = snapshot.into_parts();
                let groups = state.get_mut(&StorageBackupStateSection::Groups).unwrap();
                let mut fields = groups[0].fields().clone();
                fields.insert("name".to_string(), Value::Null);
                groups[0] = StorageBackupRow::try_from_value(Value::Object(fields)).unwrap();
                StorageBackupSnapshot::try_new(state, history).unwrap()
            }
        };
        let context = self
            .storage
            .get_restore_artifact(job_id)
            .await?
            .identity_context()
            .map_err(|error| ApiError::Conflict(error.to_string()))?;
        let request = StorageRestoreReplayApply::at_restore_boundary(
            context,
            StorageRestoreDocumentMetadata::new(CURRENT_BACKUP_VERSION, Utc::now(), "test"),
            StorageBackupReplay::from_snapshot(
                snapshot,
                StorageBackupBudget::new(256 * 1024 * 1024, 1_000_000).unwrap(),
            )?,
        )?;
        let result = match self.kind {
            StorageBackendKind::Postgres => {
                PostgresFaultController::failing(PostgresFaultPoint::TransactionBeforeCommit)
                    .run(self.storage.apply_restore_replay(request))
                    .await
            }
            StorageBackendKind::Memory => self.storage.apply_restore_replay(request).await,
        };
        let error = result
            .as_ref()
            .expect_err("injected adapter failure must be reached")
            .to_string();
        let expected = match self.kind {
            StorageBackendKind::Postgres => "transaction_before_commit",
            StorageBackendKind::Memory => "Invalid logical backup field 'name'",
        };
        assert!(
            error.contains(expected),
            "unexpected restore failure: {error}"
        );
        self.storage
            .fail_restore_and_resume(StorageRestoreFailure::new(
                job_id,
                "Injected restore failure",
            ))
            .await
            .expect("resume after the injected apply failure");
        result.map(|_| ()).map_err(ApiError::from)
    }

    pub async fn mutate(&self) -> Result<(), ApiError> {
        let iteration = self.mutation.fetch_add(1, Ordering::SeqCst);
        let context = EventContext::system();
        let retains_class = self
            .storage
            .get_computed_field_history(StorageComputedFieldHistoryQuery::new(
                self.retired_class_id,
                self.retired_definition_at,
            ))
            .await?
            .is_some();
        let class = self
            .storage
            .class_store()
            .create_class(
                StorageClassCreate::builder(
                    self.scope
                        .scoped_name(&format!("deleted_class_{iteration}")),
                    self.collection_id,
                    "retained identity",
                )
                .build(),
                &context,
            )
            .await?
            .into_value();
        if retains_class {
            assert!(
                class.id() > self.retired_class_id,
                "restore must not reuse a retained class identity"
            );
        }
        let class = self
            .storage
            .class_store()
            .resolve_class(StorageClassSelector::Id(class.id()))
            .await?;
        self.storage
            .class_store()
            .delete_class(&class, &context)
            .await?
            .into_value();
        let retained_id = self
            .storage
            .get_computed_field_history(StorageComputedFieldHistoryQuery::new(
                self.class.class().id(),
                self.retired_definition_at,
            ))
            .await?
            .map(|selected| {
                selected
                    .record()
                    .definitions()
                    .iter()
                    .map(|field| field.id().id())
                    .max()
                    .unwrap_or(0)
            })
            .unwrap_or(0);
        let (definition, _) = self
            .storage
            .create_shared_computed_field(StorageSharedComputedFieldCreate::new(
                self.class.class().id(),
                self.collection_id,
                self.actor_id,
                StorageComputedFieldDefinitionInput::new(
                    serde_json::from_value(json!({
                        "key": "recovered_field", "label": "Recovered field", "description": "",
                        "operation": {"type":"first_non_null", "paths":["/retained"]},
                        "result_type":"string", "enabled": true
                    }))
                    .unwrap(),
                ),
                context.clone(),
            ))
            .await?
            .into_value()
            .into_parts();
        assert!(
            definition.metadata().id().id() > retained_id,
            "restore must not reuse a retained definition identity"
        );
        self.storage
            .delete_shared_computed_field(StorageSharedComputedFieldDelete::new(
                self.class.class().id(),
                self.collection_id,
                ComputedFieldDefinitionId::from(definition.metadata().id()),
                self.actor_id,
                context.clone(),
            ))
            .await?
            .into_value();
        let usage_scope = StorageQueryUsageScope::new(self.class.class().id(), self.collection_id);
        let declaration = self
            .storage
            .list_query_usage(usage_scope)
            .await?
            .into_iter()
            .find(|record| record.metadata().id() == self.query_usage_id)
            .expect("recovery fixture must retain its declaration");
        let updated = self
            .storage
            .replace_query_usage(StorageQueryUsageReplace::new(
                StorageQueryUsageCreate::new(
                    usage_scope,
                    StorageQueryUsagePattern::try_new(
                        &format!("serial_{iteration}"),
                        StorageQueryUsageValueType::String,
                        vec![StorageQueryUsageOperation::Equals],
                    )
                    .unwrap(),
                    context.clone(),
                ),
                declaration.metadata().id(),
                declaration.metadata().revision(),
            ))
            .await?
            .into_value();
        assert_eq!(
            updated.metadata().revision().get(),
            declaration.metadata().revision().get() + 1
        );
        assert_eq!(updated.created_by(), Some(self.actor_id));
        let _ = self
            .storage
            .collection_store()
            .update_collection(
                self.collection_id,
                StorageCollectionUpdate::new(None, Some(format!("mutation {iteration}"))),
                &context,
            )
            .await?;
        let object = self
            .storage
            .object_store()
            .create_object(
                &self.class,
                StorageObjectCreate::new(
                    self.scope.scoped_name(&format!("deleted_{iteration}")),
                    self.collection_id,
                    self.class.class().id(),
                    json!({"temporary": iteration}),
                    "deleted during recovery drill",
                ),
                &context,
            )
            .await?
            .into_value();
        let target = self
            .storage
            .object_store()
            .resolve_object(StorageObjectSelector::Ids {
                class_id: object.class_id(),
                object_id: object.id(),
            })
            .await?;
        let _ = self
            .storage
            .object_store()
            .delete_object(&target, &context)
            .await?;
        Ok(())
    }
}

async fn restore_snapshot(
    storage: &StorageHandle,
    snapshot: StorageBackupSnapshot,
) -> Result<StorageRestoreIdentityContext, ApiError> {
    restore_versioned_snapshot(storage, snapshot, CURRENT_BACKUP_VERSION).await
}

async fn restore_versioned_snapshot(
    storage: &StorageHandle,
    snapshot: StorageBackupSnapshot,
    version: i32,
) -> Result<StorageRestoreIdentityContext, ApiError> {
    restore_versioned_snapshot_with_recovery(storage, snapshot, version, None).await
}

async fn restore_versioned_snapshot_with_recovery(
    storage: &StorageHandle,
    snapshot: StorageBackupSnapshot,
    version: i32,
    recovery: Option<&crate::config::ControlRecoveryOptions>,
) -> Result<StorageRestoreIdentityContext, ApiError> {
    let (id, capability) = stage_and_confirm_snapshot(storage, snapshot, version).await?;
    let context = storage
        .get_restore_artifact(id)
        .await?
        .identity_context()
        .map_err(|error| ApiError::Conflict(error.to_string()))?;
    let executed = match recovery {
        Some(options) => {
            crate::restores::execute_confirmed_restore_with_recovery(storage, options).await?
        }
        None => execute_confirmed_restore(storage).await?,
    };
    if !executed {
        return Err(ApiError::InternalServerError(
            "restore did not execute".to_string(),
        ));
    }
    if restore_status(storage, id, &capability).await?.status != RestoreJobStatus::Succeeded {
        return Err(ApiError::InternalServerError(
            "restore did not succeed".to_string(),
        ));
    }
    Ok(context)
}

async fn stage_and_confirm_snapshot(
    storage: &StorageHandle,
    snapshot: StorageBackupSnapshot,
    version: i32,
) -> Result<(RestoreJobID, String), ApiError> {
    let (state, history) = snapshot.into_parts();
    let state = BackupState { sections: state };
    let history = history.map(|sections| BackupHistory { sections });
    let mut manifest = BackupManifest::from_sections(&state, history.as_ref());
    if (6..=10).contains(&version) {
        // A legacy fixture must use the manifest written by that format, not
        // exclusions added by the current writer after its release.
        manifest.exclusions = HISTORICAL_BACKUP_MANIFEST_EXCLUSIONS
            .iter()
            .map(|exclusion| (*exclusion).to_owned())
            .collect();
    }
    let document = BackupDocument {
        backup_version: version,
        created_at: Utc::now(),
        source_version: env!("CARGO_PKG_VERSION").to_string(),
        state,
        history,
        manifest,
    };
    let bytes = serde_json::to_vec(&document)?;
    let settings = RestoreSettings::new(60, bytes.len() + 1).map_err(ApiError::BadRequest)?;
    let staged = stage_restore(
        storage,
        &settings,
        RestoreStageRequest::new(
            RestoreInitiator::new(None, "test", "recovery-contract")?,
            StorageRestoreArtifact::from_reader(bytes.as_slice(), bytes.len())?,
        )?,
    )
    .await?;
    let capability = staged.restore_capability.unwrap();
    let id = RestoreJobID::new(staged.id)?;
    confirm_restore(
        storage,
        id,
        &RestoreConfirmRequest {
            restore_capability: capability.clone(),
            sha256: staged.sha256,
            confirmation: RESTORE_CONFIRMATION_PHRASE.to_string(),
        },
    )
    .await?;
    Ok((id, capability))
}

/// Prepare retained read-gate evidence through the real protected recovery
/// pipeline. This fixture never enables generic expiry or removes history.
pub async fn prepare_history_read_fixture(
    storage: &StorageHandle,
    required: HistoryLifecycleAuthority,
    directory: &std::path::Path,
    key: &std::path::Path,
) -> Result<(), ApiError> {
    crate::services::deletion_recovery::prepare_history_read_fixture(
        storage, required, directory, key,
    )
    .await
}

/// Provision one simple original/current history pair through the configured
/// opaque handle; integration tests never select native stores themselves.
pub async fn create_history_remapping_object(
    storage: &StorageHandle,
    group: hubuum_domain::GroupId,
    name: &str,
) -> Result<StorageObject, ApiError> {
    let event = EventContext::system();
    let collection = storage
        .collection_store()
        .create_collection(
            StorageCollectionCreate::new(format!("{name}_collection"), "remap", group, None),
            &event,
        )
        .await?
        .into_value();
    let class = storage
        .class_store()
        .create_class(
            StorageClassCreate::builder(format!("{name}_class"), collection.id(), "remap").build(),
            &event,
        )
        .await?
        .into_value();
    let resolved = storage
        .class_store()
        .resolve_class(StorageClassSelector::Id(class.id()))
        .await?;
    let object = storage
        .object_store()
        .create_object(
            &resolved,
            StorageObjectCreate::new(
                "original_member",
                collection.id(),
                class.id(),
                json!({"private_payload":true}),
                "private description",
            ),
            &event,
        )
        .await?
        .into_value();
    Ok(storage
        .object_store()
        .update_object(
            &storage.object_store().get_object(object.id()).await?,
            StorageObjectUpdate::builder()
                .name(Some("current_member".into()))
                .build(),
            &event,
        )
        .await?
        .into_value())
}

/// Exercise the configured application authorization service, never a backend
/// policy substitute, while preserving its caller's existing execution scope.
pub async fn history_population_as_of(
    context: &crate::permissions::AppContext,
    subject: &(impl crate::traits::AuthzSubject + ?Sized),
    query: StorageClassObjectsAsOfQuery,
) -> Result<(Vec<crate::models::HubuumObjectHistory>, i64), ApiError> {
    crate::services::history::class_objects_as_of(context, subject, None, query).await
}

/// Explicit configured policy composition for integration read-gate fixtures.
pub fn history_application_context(
    storage: StorageHandle,
    permissions: std::sync::Arc<dyn crate::permissions::PermissionBackend>,
) -> crate::permissions::AppContext {
    crate::permissions::AppContext::new(storage, permissions)
}
