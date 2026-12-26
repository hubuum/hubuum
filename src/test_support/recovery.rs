use chrono::{DateTime, Utc};
use hubuum_domain::{
    ClassId, ClassRelationId, CollectionId, ComputedFieldDefinitionId, PrincipalId, ResourceId,
    TaskId,
};
use hubuum_storage_core::*;
use hubuum_storage_postgres::test_support::{TestTaskCreate, assign_task_lease, create_task};
use hubuum_storage_postgres::{PostgresFaultController, PostgresFaultPoint, PostgresPool};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::errors::ApiError;
use crate::events::EventContext;
use crate::models::{
    BackupDocument, BackupHistory, BackupManifest, BackupRequest, BackupState,
    CURRENT_BACKUP_VERSION, RESTORE_CONFIRMATION_PHRASE, RestoreConfirmRequest, RestoreInitiator,
    RestoreJobID, RestoreJobStatus, RestoreStageRequest,
};
use crate::restores::{
    RestoreSettings, confirm_restore, execute_confirmed_restore, restore_status, stage_restore,
};
use crate::storage::{StorageBackendKind, StorageHandle};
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
    let token = uuid::Uuid::new_v4();
    let expires = Utc::now() + chrono::Duration::hours(1);
    assign_task_lease(
        pool,
        task.id(),
        StorageTaskStatus::Running,
        token,
        expires.naive_utc(),
    )
    .await
    .map_err(StorageError::from)?;
    let lease = StorageTaskLease::new(task.id(), StorageTaskClaimToken::new(token.to_string()));
    let artifact =
        StorageBackupTaskArtifact::try_new(serde_json::to_vec(&document)?, expires).unwrap();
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
    retired_class_id: ClassId,
    retired_definition_at: DateTime<Utc>,
    scope: TestScope,
    mutation: AtomicUsize,
    original: StorageBackupSnapshot,
}

impl RestoreContractFixture {
    pub async fn new(kind: StorageBackendKind, pool: PostgresPool) -> Result<Self, ApiError> {
        let storage = super::restore_contract_storage(kind, pool);
        let original = storage
            .capture_backup_replay(
                true,
                StorageBackupBudget::new(256 * 1024 * 1024, 1_000_000).unwrap(),
            )
            .await?
            .materialize()?;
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
        let _ = storage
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
        let _ = storage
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
        restore_snapshot(&self.storage, self.original.clone()).await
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

    pub async fn restore(&self, snapshot: StorageBackupSnapshot) -> Result<(), ApiError> {
        restore_snapshot(&self.storage, snapshot).await
    }

    pub async fn seed_terminal_artifact(
        &self,
        payload: StorageTaskCompletionPayload,
    ) -> Result<(), ApiError> {
        let task = self
            .storage
            .create_task(
                StorageTaskCreateRequest::builder(
                    payload.task_kind(),
                    self.actor_id,
                    json!({"input": "retained"}),
                    1,
                )
                .try_build(10)?,
            )
            .await?;
        let claim = self
            .storage
            .claim_next_task(StorageTaskLeaseDuration::from_milliseconds(60_000).unwrap())
            .await?
            .unwrap();
        assert_eq!(claim.task().id(), task.id());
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
        let (id, _) = stage_and_confirm_snapshot(&self.storage, snapshot.clone())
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
        let request = StorageRestoreReplayApply::at_restore_boundary(
            job_id,
            StorageRestoreDocumentMetadata::new(CURRENT_BACKUP_VERSION, Utc::now(), "test"),
            StorageBackupReplay::from_snapshot(
                snapshot,
                StorageBackupBudget::new(256 * 1024 * 1024, 1_000_000).unwrap(),
            )?,
            Utc::now(),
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
) -> Result<(), ApiError> {
    let (id, capability) = stage_and_confirm_snapshot(storage, snapshot).await?;
    if !execute_confirmed_restore(storage).await? {
        return Err(ApiError::InternalServerError(
            "restore did not execute".to_string(),
        ));
    }
    if restore_status(storage, id, &capability).await?.status != RestoreJobStatus::Succeeded {
        return Err(ApiError::InternalServerError(
            "restore did not succeed".to_string(),
        ));
    }
    Ok(())
}

async fn stage_and_confirm_snapshot(
    storage: &StorageHandle,
    snapshot: StorageBackupSnapshot,
) -> Result<(RestoreJobID, String), ApiError> {
    let (state, history) = snapshot.into_parts();
    let state = BackupState { sections: state };
    let history = history.map(|sections| BackupHistory { sections });
    let manifest = BackupManifest::from_sections(&state, history.as_ref());
    let document = BackupDocument {
        backup_version: CURRENT_BACKUP_VERSION,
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
