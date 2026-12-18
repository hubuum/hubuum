//! Memory-owned projection of the logical backup contract.

use super::*;
use crate::logical_identity::{Association, IdentityRecord};
use hubuum_storage_core::StorageIdentityTarget;
use serde_json::{Map, Value, json};

mod identity;
mod relation_history;
mod resources;
pub(super) use relation_history::list_relation_history;
mod schemas;
mod workflows;

#[cfg(test)]
mod tests;

pub(super) fn bounded_encoded_bytes(
    value: &impl serde::Serialize,
    limit: u64,
) -> Result<Option<u64>, StorageError> {
    // Reuse the existing bounded JSON writer without allocating a payload copy.
    // No valid JSON value can fit a zero-byte remainder.
    if limit == 0 {
        return Ok(None);
    }
    let budget = StorageBackupBudget::new(usize::try_from(limit).unwrap_or(usize::MAX), 1)
        .map_err(invalid_contract_value)?;
    match budget.serialize_into(value, std::io::sink()) {
        Ok(bytes) => Ok(Some(bytes as u64)),
        Err(error) if error.kind() == StorageErrorKind::InputTooLarge => Ok(None),
        Err(error) => Err(error),
    }
}

fn row(value: Value) -> Result<StorageBackupRow, StorageError> {
    StorageBackupRow::try_from_value(value).map_err(invalid_contract_value)
}

fn identified_row(
    state: &MemoryState,
    value: &impl IdentityRecord,
    snapshot: Result<StorageBackupRow, StorageError>,
) -> Result<StorageBackupRow, StorageError> {
    identity_row(snapshot, state.logical_identities.record(value.target())?)
}

fn identity_row(
    snapshot: Result<StorageBackupRow, StorageError>,
    evidence: StorageIdentityEvidence,
) -> Result<StorageBackupRow, StorageError> {
    let mut fields = snapshot?.fields().clone();
    fields.insert(
        "logical_identity".into(),
        serde_json::to_value(evidence).map_err(|_| invalid("logical_identity"))?,
    );
    row(Value::Object(fields))
}

fn associated_row(
    state: &MemoryState,
    key: Association,
    snapshot: Result<StorageBackupRow, StorageError>,
) -> Result<StorageBackupRow, StorageError> {
    identity_row(snapshot, state.logical_identities.association(key)?)
}

fn invalid(field: &str) -> StorageError {
    StorageError::backend_failure(format!("Invalid logical backup field '{field}'"))
}

struct Row<'a>(&'a StorageBackupRow);

impl Row<'_> {
    fn identity(&self) -> Result<StorageIdentityEvidence, StorageError> {
        serde_json::from_value(self.value("logical_identity")?.clone())
            .map_err(|_| invalid("logical_identity"))
    }
    fn value(&self, field: &str) -> Result<&Value, StorageError> {
        self.0.get(field).ok_or_else(|| invalid(field))
    }
    fn text(&self, field: &str) -> Result<&str, StorageError> {
        self.value(field)?.as_str().ok_or_else(|| invalid(field))
    }
    fn optional_text(&self, field: &str) -> Result<Option<String>, StorageError> {
        self.optional_value(field)
            .map(|v| {
                v.as_str()
                    .map(ToOwned::to_owned)
                    .ok_or_else(|| invalid(field))
            })
            .transpose()
    }
    fn optional_value(&self, field: &str) -> Option<&Value> {
        self.0.get(field).filter(|v| !v.is_null())
    }
    fn number(&self, field: &str) -> Result<i64, StorageError> {
        self.value(field)?.as_i64().ok_or_else(|| invalid(field))
    }
    fn integer(&self, field: &str) -> Result<i32, StorageError> {
        i32::try_from(self.number(field)?).map_err(|_| invalid(field))
    }
    fn optional_integer(&self, field: &str) -> Result<Option<i32>, StorageError> {
        self.optional_value(field)
            .map(|_| self.integer(field))
            .transpose()
    }
    fn boolean(&self, field: &str) -> Result<bool, StorageError> {
        self.value(field)?.as_bool().ok_or_else(|| invalid(field))
    }
    fn time(&self, field: &str) -> Result<DateTime<Utc>, StorageError> {
        DateTime::parse_from_rfc3339(self.text(field)?)
            .map(|t| t.to_utc())
            .map_err(|_| invalid(field))
    }
    fn optional_time(&self, field: &str) -> Result<Option<DateTime<Utc>>, StorageError> {
        self.optional_value(field)
            .map(|_| self.time(field))
            .transpose()
    }
    fn revision(&self) -> Result<ResourceRevision, StorageError> {
        ResourceRevision::new(self.number("revision")?).map_err(|_| invalid("revision"))
    }
    fn metadata(&self) -> Result<StorageRecordMetadata, StorageError> {
        StorageRecordMetadata::try_new(
            ResourceId::new(self.integer("id")?).map_err(|_| invalid("id"))?,
            self.time("created_at")?,
            self.time("updated_at")?,
            self.revision()?,
        )
        .map_err(invalid_contract_value)
    }
}

fn capture_row(
    progress: &mut StorageBackupCaptureProgress,
    row: Result<StorageBackupRow, StorageError>,
) -> Result<StorageBackupRow, StorageError> {
    progress.scan_row()?;
    retain_row(progress, row)
}

fn retain_row(
    progress: &mut StorageBackupCaptureProgress,
    row: Result<StorageBackupRow, StorageError>,
) -> Result<StorageBackupRow, StorageError> {
    crate::execution::task_execution_checkpoint()?;
    let row = row?;
    progress.retain_row(&row)?;
    Ok(row)
}

pub(super) fn capture(
    state: &MemoryState,
    include_history: bool,
    schema_limits: JsonSchemaLimits,
    budget: StorageBackupBudget,
) -> Result<StorageBackupSnapshot, StorageError> {
    let mut progress = StorageBackupCaptureProgress::new(budget);
    let mut sections = StorageBackupStateSections::new();
    resources::capture(state, &mut sections, &mut progress)?;
    schemas::capture(state, &mut sections, &mut progress)?;
    identity::capture(state, &mut sections, &mut progress)?;
    workflows::capture(state, &mut sections, &mut progress)?;
    let history = include_history
        .then(|| workflows::capture_history(state, &mut progress))
        .transpose()?;
    StorageBackupSnapshot::try_new_with_limits(sections, history, schema_limits)
        .map_err(invalid_contract_value)
}

#[cfg(test)]
pub(super) fn restore(
    snapshot: StorageBackupSnapshot,
    control: crate::task_capacity::MemoryTaskCapacity,
    artifacts: crate::artifacts::Artifacts,
) -> Result<MemoryState, StorageError> {
    let mut state = restore_without_repairs(
        crate::runtime_settings::MemoryRuntimeSettings::new(),
        snapshot,
        control,
        artifacts,
    )?;
    enqueue_restored_repairs(&mut state)?;
    Ok(state)
}

pub(super) fn restore_without_repairs(
    runtime_settings: crate::runtime_settings::MemoryRuntimeSettings,
    snapshot: StorageBackupSnapshot,
    control: crate::task_capacity::MemoryTaskCapacity,
    artifacts: crate::artifacts::Artifacts,
) -> Result<MemoryState, StorageError> {
    let schema_limits = snapshot.schema_limits();
    let (sections, history) = snapshot.into_parts();
    let mut state = MemoryState::new();
    state.task_capacity = control.restore_control()?;
    state.artifacts = artifacts;
    state.runtime_settings = runtime_settings;
    resources::restore(&sections, &mut state)?;
    schemas::restore(&sections, &mut state, schema_limits)?;
    identity::restore(&sections, &mut state)?;
    let local_only: Vec<_> = state
        .runtime_settings
        .authentication_assignment()
        .local_only_provider_names()
        .filter_map(|name| state.identity_scope_by_name(name).map(|scope| scope.id()))
        .collect();
    for scope in local_only {
        state.clear_provider_memberships(scope);
    }
    workflows::restore(&sections, &mut state)?;
    workflows::restore_history(
        history.ok_or_else(|| invalid("prepared history"))?,
        &mut state,
    )?;
    state.task_capacity = state.task_accounting_snapshot()?;
    Ok(state)
}

pub(super) fn enqueue_restored_repairs(state: &mut MemoryState) -> Result<(), StorageError> {
    enqueue_computed_rebuilds(state)?;
    schemas::enqueue_revalidation(state)?;
    state.task_capacity = state.task_accounting_snapshot()?;
    // Required repairs belong to restore reconciliation, including when their
    // registration waits for protected reapplication and exposure release.
    state.task_capacity.finish_restore();
    Ok(())
}

fn enqueue_computed_rebuilds(state: &mut MemoryState) -> Result<(), StorageError> {
    let classes = state
        .computed_fields
        .values()
        .filter(|definition| definition.visibility() == StorageComputedFieldVisibility::Shared)
        .map(StorageComputedFieldDefinition::class_id)
        .collect::<BTreeSet<_>>();
    for class_id in classes {
        let now = Utc::now();
        let id = TaskId::new(state.task_ids.allocate()?).map_err(|_| invalid("rebuild task id"))?;
        let record = MemoryTaskRecord {
            checkpoint: None,
            wait_token: None,
            archive_wait: None,
            control: StorageTaskControl::new(StorageTaskKind::Reindex),
            id,
            kind: StorageTaskKind::Reindex,
            status: StorageTaskStatus::Queued,
            submitted_by: None,
            idempotency_key: None,
            request_hash: None,
            metadata: Some(
                StorageTaskMetadata::new(TaskMetadataDetails::Reindex {
                    class_id: Some(class_id),
                    computation_revision: Some(1),
                })
                .map_err(invalid_contract_value)?,
            ),
            request_payload: Some(json!({"class_id": class_id.id()})),
            summary: None,
            progress: StorageTaskProgress::try_new(0, 0, 0, 0).map_err(invalid_contract_value)?,
            scope_snapshot: StorageTaskScopeSnapshot::unscoped(),
            request_redacted_at: None,
            started_at: None,
            finished_at: None,
            deleted_at: None,
            deleted_by: None,
            created_at: now,
            updated_at: now,
            lease_expires_at: None,
            attempt_count: 0,
            initiator_principal_id: None,
            trace_link: None,
            claim_token: None,
            execution_fence: None,
            receipt_admission: None,
            retention_policy: None,
            details_expires_at: None,
            recovery_unavailable: false,
            invocation: None,
        };
        record.projection()?;
        state.store_task(id.id(), record)?;
        state.computed_rebuild_tasks.insert(id.id(), class_id);
        state.computation_states.insert(
            class_id.id(),
            StorageClassComputationState::try_new(
                class_id,
                StorageComputationRevision::try_new(1).map_err(invalid_contract_value)?,
                StorageComputationRebuildState::Rebuilding { active_task_id: id },
                now,
                now,
            )
            .map_err(invalid_contract_value)?,
        );
    }
    Ok(())
}

pub(super) fn append_restore_event(
    state: &mut MemoryState,
    job: &MemoryRestoreRecord,
    metadata: StorageRestoreDocumentMetadata,
    includes_history: bool,
) -> Result<(), StorageError> {
    let (version, created_at, source_version) = metadata.into_parts();
    let (id, _, initiator, artifact, _, _) = job.job.summary().clone().into_parts();
    let initiator = initiator.into_parts();
    let approval = state.credential_approvals.consumed_for_restore(id);
    let document = AuditDocument::try_new("System restore completed", None, None, json!({
        "restore_job_id": id.id(), "backup_sha256": artifact.sha256(), "credential_approval": approval, "backup_version": version,
        "backup_source_version": source_version, "backup_created_at": created_at, "includes_history": includes_history,
        "initiated_by": {"principal_id": initiator.principal_id().map(PrincipalId::id), "identity_scope": initiator.identity_scope(), "name": initiator.name()}
    })).map_err(|_| invalid("restore provenance"))?;
    let envelope = EventEnvelope::builder()
        .id(EventSequence::new(state.event_sequences.next()?)
            .map_err(|_| invalid("event sequence"))?)
        .event_id(Uuid::new_v4())
        .occurred_at(Utc::now())
        .entity_type(EntityType::Restore)
        .entity_name(Some(artifact.sha256().to_string()))
        .action(Action::Succeeded)
        .actor_kind(ActorKind::System)
        .summary(document.summary_text().to_string())
        .metadata(document.metadata().clone())
        .schema_version(document.schema_version())
        .try_build()
        .map_err(|_| invalid("restore provenance"))?;
    state.event_sequences.observe(envelope.id().get());
    let identity = state.logical_identities.event(&envelope, None, None);
    let references = job
        .logical_identity
        .references()
        .get("/requested_by")
        .into_iter()
        .map(|reference| ("/metadata/initiated_by/principal_id".into(), *reference))
        .collect();
    let identity = StorageIdentityEvidence::try_new(identity.subject(), references)
        .map_err(invalid_contract_value)?;
    state
        .events
        .push(StorageRecordedEvent::new(envelope, None, None).with_logical_identity(identity));
    Ok(())
}

pub(super) fn record_class_relation_history(
    state: &mut MemoryState,
    value: &StorageClassRelation,
    operation: StorageHistoryOperation,
    context: &EventContext,
) -> Result<(), StorageError> {
    let identity = state
        .logical_identities
        .history(value, operation, Some(context));
    let mut snapshot = resources::classrelations(value)?.into_value();
    snapshot["logical_identity"] =
        serde_json::to_value(identity).map_err(|_| invalid("logical_identity"))?;
    record_relation_history(
        state,
        StorageBackupHistorySection::ClassRelationHistory,
        row(snapshot)?,
        operation,
        context,
    )
}

pub(super) fn record_object_relation_history(
    state: &mut MemoryState,
    value: &StorageObjectRelation,
    operation: StorageHistoryOperation,
    context: &EventContext,
) -> Result<(), StorageError> {
    let identity = state
        .logical_identities
        .history(value, operation, Some(context));
    let mut snapshot = resources::objectrelations(value)?.into_value();
    snapshot["logical_identity"] =
        serde_json::to_value(identity).map_err(|_| invalid("logical_identity"))?;
    record_relation_history(
        state,
        StorageBackupHistorySection::ObjectRelationHistory,
        row(snapshot)?,
        operation,
        context,
    )
}

fn record_relation_history(
    state: &mut MemoryState,
    section: StorageBackupHistorySection,
    snapshot: StorageBackupRow,
    operation: StorageHistoryOperation,
    context: &EventContext,
) -> Result<(), StorageError> {
    let now = Utc::now();
    let id = state.history_ids.next()?;
    let rows = state.relation_history.entry(section).or_default();
    for previous in rows.iter_mut() {
        if previous.get("id") == snapshot.get("id")
            && previous.get("valid_to").is_some_and(Value::is_null)
        {
            let mut fields = previous.fields().clone();
            fields.insert("valid_to".to_string(), json!(now));
            *previous = row(Value::Object(fields))?;
        }
    }
    let mut fields = snapshot.fields().clone();
    fields.extend(json!({"history_entry_id": id, "operation": operation.as_str(), "valid_from": now,
        "valid_to": (operation == StorageHistoryOperation::Delete).then_some(now), "actor_kind": context.actor_kind().as_str(),
        "actor_principal_id": context.actor_user_id().map(PrincipalId::id), "initiator_principal_id": context.initiator_user_id().map(PrincipalId::id), "task_id": context.task_id().map(TaskId::id)
    }).as_object().expect("literal object").clone());
    rows.push(row(Value::Object(fields))?);
    state.history_ids.observe(id);
    Ok(())
}
