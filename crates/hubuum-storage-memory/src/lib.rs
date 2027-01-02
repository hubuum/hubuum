//! Independent, process-local storage adapter used to validate Hubuum's
//! backend-neutral storage contract.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Duration, Utc};
use hubuum_computed_fields::{
    Definition, EvaluationLimits, FieldKey, Operation, ResultType, evaluate,
};
use hubuum_domain::*;
use hubuum_events_core::*;
use hubuum_query::*;
use hubuum_storage_core::capabilities::{
    backend::*, common::*, events::*, identity::*, operational::*, queries::*, resources::*,
    workflows::*,
};
use hubuum_storage_core::{
    ApplicationControlState, ApplicationFence, RuntimeIsolationDomain, RuntimeOwner,
    StorageAuthenticationCredential, StorageIdentityEvidence, StorageTaskMetadata,
    StorageTokenDigest, StorageTokenFormat, StorageTokenHashAlgorithm, StorageTokenHashKeyId,
    StorageTokenMigrationOutcome, StorageValidationError, TaskMetadataDetails,
};
use uuid::Uuid;

const ROOT_COLLECTION_ID: i32 = 1;

tokio::task_local! {
    static MEMORY_EXECUTION_SCOPE: StorageExecutionScope;
}

#[derive(Clone)]
struct MemoryUserRecord {
    user: StorageUser,
    identity_scope_id: IdentityScopeId,
    name: String,
    provider_managed: bool,
    external_subject: Option<String>,
    last_sync_attempted_at: Option<DateTime<Utc>>,
    last_sync_success_at: Option<DateTime<Utc>>,
}

#[derive(Clone)]
struct MemoryTokenRecord {
    id: TokenId,
    principal_id: PrincipalId,
    token_hash: String,
    token_format: StorageTokenFormat,
    token_hash_algorithm: StorageTokenHashAlgorithm,
    token_hash_key_id: Option<StorageTokenHashKeyId>,
    name: Option<String>,
    description: Option<String>,
    issued: DateTime<Utc>,
    expires_at: Option<DateTime<Utc>>,
    last_used_at: Option<DateTime<Utc>>,
    revoked_at: Option<DateTime<Utc>>,
    scope: Option<StorageAuthenticationTokenScope>,
    revision: ResourceRevision,
}

#[derive(Clone)]
struct MemoryTaskRecord {
    receipt_admission: Option<task_retention::MemoryTaskAdmission>,
    retention_policy: Option<TaskRetentionPolicyRevision>,
    details_expires_at: Option<DateTime<Utc>>,
    recovery_unavailable: bool,
    invocation: Option<task_retention::MemoryTaskInvocation>,
    control: StorageTaskControl,
    checkpoint: Option<StorageTaskCheckpoint>,
    wait_token: Option<StorageTaskWaitToken>,
    archive_wait: Option<(task_waits::ArchiveWaitQueue, DateTime<Utc>)>,
    id: TaskId,
    kind: StorageTaskKind,
    status: StorageTaskStatus,
    submitted_by: Option<PrincipalId>,
    idempotency_key: Option<String>,
    request_hash: Option<String>,
    request_payload: Option<serde_json::Value>,
    metadata: Option<StorageTaskMetadata>,
    summary: Option<String>,
    progress: StorageTaskProgress,
    scope_snapshot: StorageTaskScopeSnapshot,
    request_redacted_at: Option<DateTime<Utc>>,
    started_at: Option<DateTime<Utc>>,
    finished_at: Option<DateTime<Utc>>,
    deleted_at: Option<DateTime<Utc>>,
    deleted_by: Option<PrincipalId>,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
    lease_expires_at: Option<DateTime<Utc>>,
    attempt_count: i32,
    initiator_principal_id: Option<PrincipalId>,
    trace_link: Option<TraceLink>,
    claim_token: Option<String>,
    execution_fence: Option<ApplicationFence>,
}

#[derive(Clone, Copy)]
enum MemoryImportReference {
    IdentityScope(IdentityScopeId),
    Group(GroupId),
    Principal(PrincipalId),
    Collection(CollectionId),
    Class(ClassId),
    Object(ObjectId),
    EventSink(EventSinkId),
}

#[derive(Clone)]
enum MemoryHistoryValue {
    Collection(StorageCollection),
    Class(StorageClass),
    Object(StorageObject),
    ExportTemplate(StorageExportTemplate),
    RemoteTarget(StorageRemoteTarget),
}

impl MemoryHistoryValue {
    fn entity_id(&self) -> i32 {
        match self {
            Self::Collection(value) => value.id().id(),
            Self::Class(value) => value.id().id(),
            Self::Object(value) => value.id().id(),
            Self::ExportTemplate(value) => value.metadata().id().id(),
            Self::RemoteTarget(value) => value.metadata().id().id(),
        }
    }

    fn collection_id(&self) -> CollectionId {
        match self {
            Self::Collection(value) => value.id(),
            Self::Class(value) => value.collection_id(),
            Self::Object(value) => value.collection_id(),
            Self::ExportTemplate(value) => value.collection_id(),
            Self::RemoteTarget(value) => value.collection_id(),
        }
    }

    fn revision(&self) -> ResourceRevision {
        match self {
            Self::Collection(value) => value.revision(),
            Self::Class(value) => value.revision(),
            Self::Object(value) => value.revision(),
            Self::ExportTemplate(value) => value.metadata().revision(),
            Self::RemoteTarget(value) => value.metadata().revision(),
        }
    }
}

// The resource snapshot is immutable. Clocks and identity evidence can change
// on close or restore and are measured from the current metadata on every scan.
#[derive(Clone, Copy)]
struct MemoryHistoryResourceSize {
    encoded: Option<u64>,
    logical: Option<HistoryLogicalBytes>,
}

#[derive(Clone)]
struct MemoryHistoryEntry {
    resource_size: MemoryHistoryResourceSize,
    // Ordinary history mixes native tables whose restored record IDs may overlap.
    scan_position: u64,
    logical_identity: StorageIdentityEvidence,
    id: HistoryRecordId,
    value: MemoryHistoryValue,
    operation: StorageHistoryOperation,
    valid_from: DateTime<Utc>,
    valid_to: Option<DateTime<Utc>>,
    actor_id: Option<PrincipalId>,
    actor_kind: Option<String>,
    initiator_principal_id: Option<PrincipalId>,
    task_id: Option<TaskId>,
}

#[derive(Clone)]
struct MemoryRestoreRecord {
    logical_identity: StorageIdentityEvidence,
    job: StorageRestoreArtifactJob,
    validation_summary: serde_json::Value,
}

struct MemoryEventAppend<'a> {
    entity_type: EntityType,
    entity_id: i32,
    entity_name: Option<&'a str>,
    collection_id: Option<CollectionId>,
    action: Action,
    context: &'a EventContext,
    document: AuditDocument,
    before_revision: Option<ResourceRevision>,
    after_revision: Option<ResourceRevision>,
}

struct MemoryScopedSimpleEventAppend<'a> {
    entity_type: EntityType,
    entity_id: i32,
    entity_name: Option<&'a str>,
    collection_id: Option<CollectionId>,
    action: Action,
    context: &'a EventContext,
    summary: String,
}

macro_rules! append_memory_event {
    ($state:expr, $entity_type:expr, $entity_id:expr, $entity_name:expr,
     $collection_id:expr, $action:expr, $context:expr, $document:expr,
     $before_revision:expr, $after_revision:expr $(,)?) => {
        $state.append_event_record(MemoryEventAppend {
            entity_type: $entity_type,
            entity_id: $entity_id,
            entity_name: $entity_name,
            collection_id: $collection_id,
            action: $action,
            context: $context,
            document: $document,
            before_revision: $before_revision,
            after_revision: $after_revision,
        })
    };
}

macro_rules! append_memory_scoped_simple_event {
    ($state:expr, $entity_type:expr, $entity_id:expr, $entity_name:expr,
     $collection_id:expr, $action:expr, $context:expr, $summary:expr $(,)?) => {
        $state.append_scoped_simple_event_record(MemoryScopedSimpleEventAppend {
            entity_type: $entity_type,
            entity_id: $entity_id,
            entity_name: $entity_name,
            collection_id: $collection_id.into(),
            action: $action,
            context: $context,
            summary: $summary.into(),
        })
    };
}

impl MemoryHistoryEntry {
    fn family(&self) -> StorageIdentityHistoryKind {
        match self.value {
            MemoryHistoryValue::Collection(_) => StorageIdentityHistoryKind::Collection,
            MemoryHistoryValue::Class(_) => StorageIdentityHistoryKind::Class,
            MemoryHistoryValue::Object(_) => StorageIdentityHistoryKind::Object,
            MemoryHistoryValue::ExportTemplate(_) => StorageIdentityHistoryKind::ExportTemplate,
            MemoryHistoryValue::RemoteTarget(_) => StorageIdentityHistoryKind::RemoteTarget,
        }
    }
    fn interval_metadata(&self) -> Result<StorageHistoryMetadata, StorageError> {
        StorageHistoryMetadata::try_new(
            self.operation,
            self.valid_from,
            self.valid_to,
            self.id,
            self.value.revision(),
        )
        .map(|metadata| metadata.with_logical_identity(self.logical_identity.clone()))
        .map_err(invalid_contract_value)
    }

    fn metadata(&self) -> Result<StorageHistoryMetadata, StorageError> {
        Ok(self
            .interval_metadata()?
            .actor(self.actor_id, self.actor_kind.clone())
            .initiator_principal_id(self.initiator_principal_id)
            .task_id(self.task_id))
    }
}

impl MemoryTaskRecord {
    fn discovery_metadata(&self) -> Option<StorageTaskMetadata> {
        let mut metadata = self.metadata.clone();
        if self.status.is_terminal()
            && let Some(metadata) = &mut metadata
        {
            metadata.record_terminal(self.progress.failed());
        }
        metadata
    }
    fn projection(&self) -> Result<StorageTask, StorageError> {
        if (self.status == StorageTaskStatus::Waiting) != self.wait_token.is_some() {
            return Err(StorageError::internal(
                "A task wait token must be present exactly while waiting",
            ));
        }
        StorageTask::builder(
            self.id,
            self.kind,
            self.status,
            self.created_at,
            self.updated_at,
        )
        .submitted_by(self.submitted_by)
        .control(self.control.clone())
        .checkpoint(self.checkpoint.clone())
        .idempotency_key(self.idempotency_key.clone())
        .request_hash(self.request_hash.clone())
        .request_payload(self.request_payload.clone())
        .metadata(self.discovery_metadata())
        .summary(self.summary.clone())
        .progress(self.progress)
        .scope_snapshot(self.scope_snapshot.clone())
        .request_redacted_at(self.request_redacted_at)
        .started_at(self.started_at)
        .finished_at(self.finished_at)
        .deletion(self.deleted_at, self.deleted_by)
        .lease_expires_at(self.lease_expires_at)
        .attempt_count(self.attempt_count)
        .initiator_principal_id(self.initiator_principal_id)
        .trace_link(self.trace_link.clone())
        .try_build()
        .map_err(invalid_contract_value)
    }

    fn lease_matches(&self, lease: &StorageTaskLease) -> bool {
        self.id == lease.task_id()
            && self.claim_token.as_deref() == Some(lease.token().adapter_value())
            && self.execution_fence == lease.execution_fence()
            && self
                .lease_expires_at
                .is_some_and(|expires_at| expires_at > Utc::now())
    }
}

impl MemoryTokenRecord {
    fn matches_credential(&self, credential: &StorageAuthenticationCredential) -> bool {
        let digest = credential.digest();
        if !digest.matches_lookup_value(&self.token_hash)
            || self.token_format != digest.format()
            || self.token_hash_algorithm != digest.algorithm()
        {
            return false;
        }
        match self.token_format {
            StorageTokenFormat::Version1 => self.token_hash_key_id.as_ref() == digest.key_id(),
            StorageTokenFormat::Legacy => {
                self.token_hash_key_id.is_none()
                    || digest.key_id().is_none()
                    || self.token_hash_key_id.as_ref() == digest.key_id()
            }
        }
    }

    fn migrate_legacy_digest(&mut self, target: StorageTokenDigest) {
        let (token_hash, token_format, token_hash_algorithm, token_hash_key_id) =
            target.into_parts();
        self.token_hash = token_hash;
        self.token_format = token_format;
        self.token_hash_algorithm = token_hash_algorithm;
        self.token_hash_key_id = token_hash_key_id;
    }

    fn metadata(
        &self,
        observation: StorageTokenObservation,
    ) -> Result<StorageTokenMetadata, StorageError> {
        let (observed_at, legacy_valid_after) = observation.into_parts();
        let expired = self
            .expires_at
            .is_some_and(|expires_at| expires_at <= observed_at)
            || (self.expires_at.is_none() && self.issued <= legacy_valid_after);
        StorageTokenMetadata::builder(self.id, self.principal_id, self.issued, self.revision)
            .name(self.name.clone())
            .description(self.description.clone())
            .expires_at(self.expires_at)
            .last_used_at(self.last_used_at)
            .revoked_at(self.revoked_at)
            .active(!expired && self.revoked_at.is_none())
            .expired(expired)
            .scope(self.scope.clone())
            .try_build()
            .map_err(invalid_contract_value)
    }
}

#[derive(Clone)]
struct MemoryRuntimeRegistration {
    history_protocol: HistoryRuntimeProtocol,
    ownership_token: Uuid,
    isolation: Option<RuntimeIsolationDomain>,
    drained: Option<ApplicationFence>,
}

#[derive(Clone)]
struct MemoryState {
    history_archive: history_archive::MemoryHistoryArchive,
    archive_waits: task_waits::ArchiveWaits,
    api_requests: api_request_admission::MemoryApiRequests,
    artifacts: artifacts::Artifacts,
    task_control: TaskControlState,
    task_reapplication: Option<TaskControlReapplication>,
    restore_repairs_pending: bool,
    task_purge_attempts: BTreeMap<TaskPurgeBatchId, u64>,
    next_task_purge_attempt: u64,
    deletion_control: DeletionControlState,
    history_lifecycle: HistoryLifecycleControl,
    history_publications: HistoryPublicationRegistry,
    application_control: ApplicationControlState,
    // Preserved by control recovery. Replacement data gets its own identity.
    archive_dataset: Uuid,
    // Local to this installation, even when a logical restore replaces the slots.
    lifecycle_baseline_incarnation: Uuid,
    pending_restore: bool,
    runtime_registrations: BTreeMap<Uuid, MemoryRuntimeRegistration>,
    task_capacity: task_capacity::MemoryTaskCapacity,
    logical_identities: logical_identity::MemoryLogicalIdentities,
    generation: Arc<()>,
    schema_history: Vec<StorageBackupRow>,
    schema_revisions: BTreeMap<(i32, i64), StorageSchemaRevision>,
    schema_active: BTreeMap<i32, SchemaRevision>,
    schema_epochs: BTreeMap<i32, u64>,
    schema_evidence: BTreeMap<i32, StorageSchemaEvidence>,
    schema_work: BTreeMap<i32, StorageSchemaWork>,
    schema_findings: BTreeMap<(i32, i32), StorageSchemaImpactFinding>,
    schema_repair_reports: BTreeMap<i32, StorageSchemaRepairReport>,
    collection_ids: IdSequence,
    class_ids: IdSequence,
    object_ids: IdSequence,
    class_relation_ids: IdSequence,
    object_relation_ids: IdSequence,
    event_sequences: IdSequence<i64>,
    identity_scope_ids: IdSequence,
    principal_ids: IdSequence,
    group_ids: IdSequence,
    token_ids: IdSequence,
    task_ids: IdSequence,
    computed_field_ids: IdSequence,
    export_template_ids: IdSequence,
    remote_target_ids: IdSequence,
    authorization_grant_ids: IdSequence,
    event_sink_ids: IdSequence,
    event_subscription_ids: IdSequence,
    delivery_ids: IdSequence<i64>,
    history_ids: IdSequence<i64>,
    restore_job_ids: IdSequence<i64>,
    fanout_event_cursor: i64,
    collections: BTreeMap<i32, StorageCollection>,
    classes: BTreeMap<i32, StorageClass>,
    objects: BTreeMap<i32, StorageObject>,
    class_relations: BTreeMap<i32, StorageClassRelation>,
    object_relations: BTreeMap<i32, StorageObjectRelation>,
    identity_scopes: BTreeMap<i32, StorageIdentityScope>,
    principals: BTreeMap<i32, StoragePrincipal>,
    users: BTreeMap<i32, MemoryUserRecord>,
    groups: BTreeMap<i32, StorageIdentityGroup>,
    memberships: BTreeMap<(i32, i32), StoragePrincipalGroup>,
    ldap_claims: BTreeMap<i32, (Uuid, DateTime<Utc>)>,
    external_memberships: BTreeSet<(i32, i32)>,
    membership_sources: Vec<StorageBackupRow>,
    authorization_revisions: BTreeMap<i32, ResourceRevision>,
    tokens: BTreeMap<i32, MemoryTokenRecord>,
    sessions: BTreeMap<Uuid, auth_sessions::MemorySession>,
    auth_interactions: BTreeMap<Uuid, hubuum_storage_core::StorageInteractionRecord>,
    upstream_sessions: BTreeMap<Uuid, hubuum_storage_core::StorageUpstreamSession>,
    credential_activity:
        BTreeMap<credential_activity::ActivityOwner, credential_activity::MemoryActivity>,
    credential_approvals: credential_approval::CredentialApprovals,
    service_accounts: BTreeMap<i32, StorageServiceAccount>,
    tasks: BTreeMap<i32, MemoryTaskRecord>,
    task_events: BTreeMap<i32, Vec<StorageTaskEvent>>,
    import_task_results: import_results::ImportResults,
    import_execution_receipts: BTreeSet<(i32, usize)>,
    schema_profile_outputs: BTreeMap<i32, hubuum_storage_core::StorageSchemaProfileArtifact>,
    export_outputs: BTreeMap<i32, StorageExportOutput>,
    backup_outputs: BTreeMap<i32, StorageBackupOutput>,
    export_templates: BTreeMap<i32, StorageExportTemplate>,
    remote_targets: BTreeMap<i32, StorageRemoteTarget>,
    computed_fields: BTreeMap<i32, StorageComputedFieldDefinition>,
    computed_history: Vec<StorageComputedFieldHistory>,
    query_usage: BTreeMap<i32, StorageQueryUsageDeclaration>,
    runtime_settings: runtime_settings::MemoryRuntimeSettings,
    query_usage_ids: IdSequence,
    computation_states: BTreeMap<i32, StorageClassComputationState>,
    computed_rebuild_tasks: BTreeMap<i32, ClassId>,
    authorization_grants: BTreeMap<(i32, i32), StorageAuthorizationGrant>,
    event_sinks: BTreeMap<i32, StorageEventSink>,
    event_sink_grants: BTreeSet<(i32, i32)>,
    event_subscriptions: BTreeMap<i32, StorageEventSubscription>,
    lifecycle_capacity: events::LifecycleCapacity,
    event_deliveries: EventDeliveries,
    event_sink_schedule: BTreeMap<i32, (DateTime<Utc>, DateTime<Utc>)>,
    event_retention: events::EventRetention,
    history: Vec<MemoryHistoryEntry>,
    relation_history: StorageBackupHistorySections,
    remote_call_results: Vec<StorageBackupRow>,
    export_output_ids: BTreeMap<i32, i32>,
    restore_jobs: BTreeMap<i64, MemoryRestoreRecord>,
    restore_receipts: BTreeMap<i64, MemoryRestoreRecord>,
    event_dispatched_at: BTreeMap<i64, DateTime<Utc>>,
    restore_coordinator: restore_coordinator::RestoreCoordinator,
    events: Vec<StorageRecordedEvent>,
}

impl MemoryState {
    fn ensure_audited_history_capacity(&self, entries: usize) -> Result<(), StorageError> {
        self.history_ids.after(entries)?;
        self.event_sequences.next()?;
        Ok(())
    }

    fn append_event_record(
        &mut self,
        request: MemoryEventAppend<'_>,
    ) -> Result<StorageAuditReceipt, StorageError> {
        let MemoryEventAppend {
            entity_type,
            entity_id,
            entity_name,
            collection_id,
            action,
            context,
            document,
            before_revision,
            after_revision,
        } = request;
        let sequence = EventSequence::new(self.event_sequences.next()?)
            .map_err(|error| StorageError::backend_failure(error.to_string()))?;
        let event_id = Uuid::new_v4();
        let actor_user_id = context.actor_user_id();
        let principal = |principal_id| ProvenancePrincipal {
            principal_id,
            name: None,
        };
        let provenance = Provenance {
            actor: ProvenanceActor {
                kind: Some(context.actor_kind().as_str().to_string()),
                principal: actor_user_id.map(principal),
            },
            initiator: context.initiator_user_id().map(principal),
            task_id: context.task_id(),
        };
        let envelope = EventEnvelope::builder()
            .id(sequence)
            .event_id(event_id)
            .occurred_at(Utc::now())
            .entity_type(entity_type)
            .entity_id(Some(EventEntityId::new(entity_id).map_err(|error| {
                StorageError::backend_failure(error.to_string())
            })?))
            .entity_name(entity_name.map(ToOwned::to_owned))
            .collection_id(collection_id)
            .action(action)
            .actor_user_id(actor_user_id)
            .actor_kind(context.actor_kind())
            .provenance(provenance)
            .request_id(context.request_id())
            .correlation_id(context.correlation_id().cloned())
            .trace_link(context.trace_link().cloned())
            .summary(document.summary_text().to_string())
            .before(document.before().cloned())
            .after(document.after().cloned())
            .metadata(document.metadata().clone())
            .schema_version(document.schema_version())
            .try_build()
            .map_err(|error| StorageError::backend_failure(error.to_string()))?;
        let identity = self
            .logical_identities
            .event(&envelope, before_revision, after_revision);
        self.index_task_event(&envelope, &identity)?;
        self.event_sequences.observe(sequence.get());
        let recorded = StorageRecordedEvent::new(envelope, before_revision, after_revision)
            .with_logical_identity(identity);
        let receipt = recorded.clone().into_audit_receipt();
        self.events.push(recorded);
        Ok(receipt)
    }

    fn append_simple_event(
        &mut self,
        entity_type: EntityType,
        entity_id: i32,
        entity_name: Option<&str>,
        action: Action,
        context: &EventContext,
        summary: impl Into<String>,
    ) -> Result<StorageAuditReceipt, StorageError> {
        let document = AuditDocument::try_new(summary, None, None, serde_json::json!({}))
            .map_err(|error| StorageError::internal(error.to_string()))?;
        append_memory_event!(
            self,
            entity_type,
            entity_id,
            entity_name,
            None,
            action,
            context,
            document,
            None,
            None,
        )
    }

    fn append_scoped_simple_event_record(
        &mut self,
        request: MemoryScopedSimpleEventAppend<'_>,
    ) -> Result<StorageAuditReceipt, StorageError> {
        let document = AuditDocument::try_new(request.summary, None, None, serde_json::json!({}))
            .map_err(|error| StorageError::internal(error.to_string()))?;
        append_memory_event!(
            self,
            request.entity_type,
            request.entity_id,
            request.entity_name,
            request.collection_id,
            request.action,
            request.context,
            document,
            None,
            None,
        )
    }

    fn append_history(
        &mut self,
        value: MemoryHistoryValue,
        operation: StorageHistoryOperation,
        context: &EventContext,
    ) -> Result<(), StorageError> {
        let resource_size = value.history_resource_size()?;
        let id = HistoryRecordId::new(self.history_ids.allocate()?)
            .map_err(|error| StorageError::internal(error.to_string()))?;
        match &value {
            MemoryHistoryValue::Class(class) if operation == StorageHistoryOperation::Delete => {
                self.schema_delete_class(class, context)?
            }
            MemoryHistoryValue::Object(object) => {
                let previous_class =
                    self.history
                        .iter()
                        .rev()
                        .find_map(|entry| match &entry.value {
                            MemoryHistoryValue::Object(previous)
                                if previous.id() == object.id() && entry.valid_to.is_none() =>
                            {
                                Some(previous.class_id())
                            }
                            _ => None,
                        });
                if let Some(previous_class) = previous_class.filter(|id| *id != object.class_id()) {
                    let epoch = self.schema_epochs.entry(previous_class.id()).or_default();
                    *epoch = epoch
                        .checked_add(1)
                        .ok_or_else(|| StorageError::internal("Class object epoch exhausted"))?;
                }
                self.schema_record_object(object, operation, context)?
            }
            _ => {}
        }
        let now = Utc::now();
        for previous in &mut self.history {
            if previous.valid_to.is_none()
                && previous.value.entity_id() == value.entity_id()
                && std::mem::discriminant(&previous.value) == std::mem::discriminant(&value)
            {
                previous.valid_to = Some(now);
            }
        }
        let logical_identity = self
            .logical_identities
            .history(&value, operation, Some(context));
        self.history.push(MemoryHistoryEntry {
            resource_size,
            scan_position: id.id() as u64,
            logical_identity,
            id,
            value,
            operation,
            valid_from: now,
            valid_to: (operation == StorageHistoryOperation::Delete).then_some(now),
            actor_id: context.actor_user_id(),
            actor_kind: Some(context.actor_kind().as_str().to_string()),
            initiator_principal_id: context.initiator_user_id(),
            task_id: context.task_id(),
        });
        Ok(())
    }

    fn identity_scope_by_name(&self, name: &str) -> Option<&StorageIdentityScope> {
        self.identity_scopes
            .values()
            .find(|scope| scope.name() == name)
    }

    fn user_list_item(
        &self,
        record: &MemoryUserRecord,
    ) -> Result<StorageUserListItem, StorageError> {
        let principal = self
            .principals
            .get(&record.user.clone().into_parts().id().id())
            .ok_or_else(|| StorageError::internal("user principal is missing"))?;
        let scope = self
            .identity_scopes
            .get(&record.identity_scope_id.id())
            .ok_or_else(|| StorageError::internal("user identity scope is missing"))?;
        StorageUserListItem::builder(
            record.user.clone(),
            scope.name(),
            scope.provider_kind(),
            record.name.clone(),
            principal.revision(),
        )
        .provider_managed(record.provider_managed)
        .last_sync_attempted_at(record.last_sync_attempted_at)
        .last_sync_success_at(record.last_sync_success_at)
        .try_build()
        .map_err(invalid_contract_value)
    }

    fn user_details(&self, record: &MemoryUserRecord) -> Result<StorageUserDetails, StorageError> {
        let parts = record.user.clone().into_parts();
        let principal = self
            .principals
            .get(&parts.id().id())
            .ok_or_else(|| StorageError::internal("user principal is missing"))?;
        StorageUserDetails::builder(
            parts.id(),
            parts.created_at(),
            parts.updated_at(),
            record.identity_scope_id,
            record.name.clone(),
            principal.revision(),
        )
        .proper_name(parts.proper_name().map(ToOwned::to_owned))
        .email(parts.email().map(ToOwned::to_owned))
        .provider_managed(record.provider_managed)
        .try_build()
        .map_err(invalid_contract_value)
    }

    fn append_task_event_record(
        &mut self,
        task_id: TaskId,
        input: StorageTaskEventInput,
    ) -> Result<(), StorageError> {
        self.append_task_event_record_with_context(task_id, input, None)
    }

    fn append_task_event_record_with_context(
        &mut self,
        task_id: TaskId,
        input: StorageTaskEventInput,
        actor: Option<&EventContext>,
    ) -> Result<(), StorageError> {
        self.settle_task_receipt(task_id)?;
        let (event_type, message, data) = input.into_parts();
        let action = Action::parse(&event_type).map_err(|_| {
            StorageError::internal(format!("Unknown task event type '{event_type}'"))
        })?;
        let task = self
            .tasks
            .get(&task_id.id())
            .ok_or_else(|| StorageError::internal("Task event is missing its task"))?;
        let default_context = EventContext::from_mutation(MutationProvenance::system_for_task(
            task.initiator_principal_id,
            task_id,
        ))
        .with_trace_link(task.trace_link.clone());
        let context = actor.unwrap_or(&default_context);
        let mut metadata = serde_json::json!({
            "task_id": task_id.id(),
            "task_kind": task.kind.as_str(),
        });
        if let Some(data) = data {
            metadata["data"] = data;
        }
        let document = AuditDocument::try_new(message, None, None, metadata)
            .map_err(|error| StorageError::internal(error.to_string()))?;
        append_memory_event!(
            self,
            EntityType::Task,
            task_id.id(),
            None,
            None,
            action,
            context,
            document,
            None,
            None,
        )?;
        Ok(())
    }

    fn index_task_event(
        &mut self,
        envelope: &EventEnvelope,
        identity: &StorageIdentityEvidence,
    ) -> Result<(), StorageError> {
        if envelope.entity_type() != EntityType::Task {
            return Ok(());
        }
        let task_id = envelope
            .entity_id()
            .ok_or_else(|| StorageError::internal("Task event is missing its task id"))?;
        let task_id = TaskId::new(task_id.get())
            .map_err(|error| StorageError::internal(error.to_string()))?;
        let event = StorageTaskEvent::builder(
            envelope.id(),
            task_id,
            envelope.action().as_str(),
            envelope.summary(),
            envelope.occurred_at(),
            envelope.actor_kind().as_str(),
        )
        .data(
            envelope
                .metadata()
                .get("data")
                .filter(|v| !v.is_null())
                .cloned(),
        )
        .logical_identity(identity.clone())
        .actor_principal_id(envelope.actor_user_id())
        .provenance(
            envelope
                .provenance()
                .initiator
                .as_ref()
                .map(|p| p.principal_id),
            envelope.provenance().task_id.or(Some(task_id)),
        )
        .build();
        self.task_events
            .entry(task_id.id())
            .or_default()
            .push(event);
        Ok(())
    }

    fn cancel_queued_tasks_for_principal(
        &mut self,
        principal_id: PrincipalId,
    ) -> Result<Vec<StorageTaskKind>, StorageError> {
        let now = Utc::now();
        let mut kinds = Vec::new();
        let mut archive_tasks = Vec::new();
        for task in self.tasks.values_mut() {
            if task.submitted_by == Some(principal_id)
                && matches!(
                    task.status,
                    StorageTaskStatus::Queued | StorageTaskStatus::Waiting
                )
            {
                task.status = StorageTaskStatus::Cancelled;
                task.summary = Some("Service account disabled".to_string());
                task.finished_at = Some(now);
                task.updated_at = now;
                task.request_payload = None;
                task.request_redacted_at = Some(now);
                task.lease_expires_at = None;
                task.claim_token = None;
                task.checkpoint = None;
                task.wait_token = None;
                kinds.push(task.kind);
                if task.kind == StorageTaskKind::ArchiveQuery {
                    archive_tasks.push(task.id);
                }
            }
        }
        for id in archive_tasks {
            self.withdraw_cancelled_archive_task(id);
        }
        kinds.sort_unstable_by_key(|kind| kind.as_str());
        kinds.dedup();
        Ok(kinds)
    }
}

/// Independent process-local implementation of the complete storage contract.
#[derive(Clone)]
pub struct MemoryStorage {
    schema_limits: JsonSchemaLimits,
    state: Arc<MemoryStateLock>,
}

impl MemoryStorage {
    /// Creates an empty in-memory adapter with Hubuum's required bootstrap records.
    #[must_use]
    pub fn new() -> Self {
        Self::with_schema_limits(JsonSchemaLimits::default())
    }

    /// Creates an independent adapter with immutable deployment budgets.
    #[must_use]
    pub fn with_schema_limits(schema_limits: JsonSchemaLimits) -> Self {
        Self {
            schema_limits,
            state: Arc::new(MemoryStateLock::new(MemoryState::new())),
        }
    }
}

impl MemoryStorage {
    /// Bind ordinary operations to the registered owner while retaining a
    /// separate unbound handle for trusted administration and fixtures.
    #[must_use]
    pub fn with_runtime_owner(mut self, owner: RuntimeOwner) -> Self {
        self.state = Arc::new(self.state.with_runtime_owner(owner));
        self
    }

    #[must_use]
    pub const fn schema_limits(&self) -> JsonSchemaLimits {
        self.schema_limits
    }
}

impl Default for MemoryStorage {
    fn default() -> Self {
        Self::new()
    }
}

pub mod regex_compiler;
mod support;
use support::*;

mod api_request_admission;
mod artifacts;
mod auth_interactions;
mod auth_sessions;
mod backup;
mod catalog;
mod computed_history;
mod credential_activity;
mod credential_approval;
mod deletion_control;
mod event_deliveries;
use event_deliveries::EventDeliveries;
mod events;
mod execution;
mod graph_page;
mod graph_walk;
mod history;
mod history_lifecycle;
mod id_sequence;
use id_sequence::IdSequence;
mod identity;
mod import_results;
mod imports;
mod logical_identity;
mod object_filters;
mod operational;
mod paging;
mod queries;
mod query_usage;
mod relation_page;
mod resources;
mod restore_coordinator;
mod runtime_settings;
mod schema_evolution;
mod state;
mod state_lock;
mod task_capacity;
mod task_control;
mod task_retention;
mod task_scheduling;
mod task_waits;
mod token_issuance;
use state_lock::MemoryStateLock;
mod visibility;
mod workflows;

mod history_archive;
