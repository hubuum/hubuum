//! PostgreSQL implementation of the durable task-queue contract.
//!
//! This module owns every Diesel projection used by [`TaskQueueStorage`]. The
//! application receives only storage-core DTOs and never needs to translate a
//! PostgreSQL row or classify output-retention state.

use chrono::{DateTime, Duration, NaiveDateTime, Utc};
use diesel::dsl::sql;
use diesel::prelude::{ExpressionMethods, NullableExpressionMethods, OptionalExtension, QueryDsl};
use diesel::sql_types::{Bool, Jsonb};
use diesel::{Insertable, Queryable, Selectable, SelectableHelper};
use diesel_async::RunQueryDsl;
use hubuum_domain::{GroupId, ImportTaskResultId, PrincipalId, TaskId};
use hubuum_events_core::{
    Action, ActorKind, AuditDocument, EntityType, EventSequence, MutationProvenance, NewEvent,
};
use hubuum_query::{CursorValue, FilterField, QueryOptions};
use hubuum_storage_core::{
    HistoryArchiveCaptureRequest, HistoryArchiveExecutionPermit, StorageBackupOutput,
    StorageBackupOutputSummary, StorageExportOutput, StorageExportOutputSummary,
    StorageIdentityEvidence, StorageImportTaskResult, StoragePage, StorageTask, StorageTaskAccess,
    StorageTaskChildListQuery, StorageTaskCreateRequest, StorageTaskDurations, StorageTaskEvent,
    StorageTaskKind, StorageTaskListQuery, StorageTaskOutputLookup, StorageTaskReadTarget,
    StorageTaskReview, StorageTaskSearch, StorageTaskStatus, StorageTaskSubmissionOutcome,
    TaskReceiptActivation, TaskReceiptBinding, TaskSubmissionResolution,
};
use serde_json::{Value, json};

use crate::cursor::{CursorSqlField, CursorSqlType};
use crate::operations::event_record::append_event;
use crate::worker_notifications::notify_task_queue;
use crate::{PostgresConnection, PostgresRuntime, PostgresStorageError};

use super::task_retention::{self, KeyLookup, PendingTaskRow};
use super::task_rows::TaskRow;

const DEFAULT_PAGE_WITH_LOOKAHEAD: usize = 101;

#[derive(Insertable)]
#[diesel(table_name = crate::schema::tasks)]
struct NewTaskRow {
    kind: String,
    status: String,
    submitted_by: Option<i32>,
    idempotency_key: Option<String>,
    request_hash: Option<String>,
    request_payload: Option<Value>,
    discovery_metadata: Option<Value>,
    summary: Option<String>,
    total_items: i32,
    processed_items: i32,
    success_items: i32,
    failed_items: i32,
    submitted_token_id: Option<i32>,
    submitted_token_scoped: bool,
    submitted_token_scopes: Value,
    request_redacted_at: Option<NaiveDateTime>,
    started_at: Option<NaiveDateTime>,
    finished_at: Option<NaiveDateTime>,
    initiator_user_id: Option<i32>,
    trace_id: Option<String>,
    trace_span_id: Option<String>,
    trace_flags: Option<i16>,
    trace_context_version: Option<i16>,
}

impl NewTaskRow {
    fn from_request(request: &StorageTaskCreateRequest) -> Result<Self, PostgresStorageError> {
        let scope = request.scope_snapshot();
        Ok(Self {
            kind: request.kind().as_str().to_string(),
            status: StorageTaskStatus::Queued.as_str().to_string(),
            submitted_by: Some(request.submitted_by().id()),
            idempotency_key: request
                .idempotency_key()
                .map(|key| key.as_str().to_string()),
            request_hash: request.request_hash().map(str::to_string),
            request_payload: Some(request.request_payload().clone()),
            discovery_metadata: request.metadata().map(|metadata| metadata.to_value()),
            summary: None,
            total_items: request.total_items(),
            processed_items: 0,
            success_items: 0,
            failed_items: 0,
            submitted_token_id: scope.token_id().map(|id| id.id()),
            submitted_token_scoped: scope.scoped(),
            submitted_token_scopes: scope.scopes().clone(),
            request_redacted_at: None,
            started_at: None,
            finished_at: None,
            initiator_user_id: Some(request.submitted_by().id()),
            trace_id: request.trace_link().map(|link| link.trace_id().to_string()),
            trace_span_id: request.trace_link().map(|link| link.span_id().to_string()),
            trace_flags: request
                .trace_link()
                .map(|link| i16::from(link.trace_flags())),
            trace_context_version: request.trace_link().map(|link| i16::from(link.version())),
        })
    }
}

#[derive(Queryable)]
struct TaskEventRow {
    logical_identity: Option<Value>,
    id: i64,
    entity_id: Option<i32>,
    action: String,
    summary: String,
    metadata: Value,
    occurred_at: NaiveDateTime,
    actor_user_id: Option<i32>,
    actor_kind: String,
    initiator_user_id: Option<i32>,
    provenance_task_id: Option<i32>,
}

impl TaskEventRow {
    fn into_storage(self) -> Result<StorageTaskEvent, PostgresStorageError> {
        let task_id = self.entity_id.ok_or_else(|| {
            PostgresStorageError::database("Stored task event is missing its task id")
        })?;
        let data = match self.metadata.get("data") {
            Some(Value::Null) | None => None,
            Some(data) => Some(data.clone()),
        };
        Ok(StorageTaskEvent::builder(
            EventSequence::new(self.id)?,
            TaskId::new(task_id)?,
            self.action,
            self.summary,
            self.occurred_at.and_utc(),
            self.actor_kind,
        )
        .data(data)
        .logical_identity(super::history::history_identity(self.logical_identity)?)
        .actor_principal_id(self.actor_user_id.map(PrincipalId::new).transpose()?)
        .provenance(
            self.initiator_user_id.map(PrincipalId::new).transpose()?,
            self.provenance_task_id
                .or(Some(task_id))
                .map(TaskId::new)
                .transpose()?,
        )
        .build())
    }
}

#[derive(Queryable, Selectable)]
#[diesel(table_name = crate::schema::import_task_results)]
struct ImportTaskResultRow {
    id: i32,
    task_id: i32,
    item_ref: Option<String>,
    entity_kind: String,
    action: String,
    identifier: Option<String>,
    outcome: String,
    error: Option<String>,
    details: Option<Value>,
    created_at: NaiveDateTime,
}

impl ImportTaskResultRow {
    fn into_storage(self) -> Result<StorageImportTaskResult, PostgresStorageError> {
        Ok(StorageImportTaskResult::builder(
            ImportTaskResultId::new(self.id)?,
            TaskId::new(self.task_id)?,
            self.entity_kind,
            self.action,
            self.outcome,
            self.created_at.and_utc(),
        )
        .item_ref(self.item_ref)
        .identifier(self.identifier)
        .error(self.error)
        .details(self.details)
        .build())
    }
}

#[derive(Queryable, Selectable)]
#[diesel(table_name = crate::schema::export_task_outputs)]
struct ExportOutputRow {
    artifact_reference: Option<Value>,
    task_id: i32,
    template_name: Option<String>,
    content_type: String,
    json_output: Option<Value>,
    text_output: Option<String>,
    meta_json: Value,
    warnings_json: Value,
    warning_count: i32,
    truncated: bool,
    output_expires_at: NaiveDateTime,
    total_duration_ms: i32,
    query_duration_ms: i32,
    hydration_duration_ms: i32,
    render_duration_ms: i32,
    created_at: NaiveDateTime,
}

impl ExportOutputRow {
    fn into_storage(self) -> Result<StorageExportOutput, PostgresStorageError> {
        let durations = crate::validate_persisted(
            "export output durations",
            StorageTaskDurations::try_new(
                self.total_duration_ms,
                self.query_duration_ms,
                self.hydration_duration_ms,
                self.render_duration_ms,
            ),
        )?;
        crate::validate_persisted(
            "export output",
            StorageExportOutput::builder(
                TaskId::new(self.task_id)?,
                self.content_type,
                self.meta_json,
                self.warnings_json,
                self.output_expires_at.and_utc(),
                self.created_at.and_utc(),
            )
            .template_name(self.template_name)
            .output(self.json_output, self.text_output)
            .artifact_reference(
                self.artifact_reference
                    .map(serde_json::from_value)
                    .transpose()
                    .map_err(|error| PostgresStorageError::database(error.to_string()))?,
            )
            .warning_state(self.warning_count, self.truncated)
            .durations(durations)
            .try_build(),
        )
    }
}

#[derive(Clone, Queryable, Selectable)]
#[diesel(table_name = crate::schema::export_task_outputs)]
struct ExportOutputSummaryRow {
    task_id: i32,
    template_name: Option<String>,
    content_type: String,
    warning_count: i32,
    truncated: bool,
    output_expires_at: NaiveDateTime,
    total_duration_ms: i32,
    query_duration_ms: i32,
    hydration_duration_ms: i32,
    render_duration_ms: i32,
}

impl ExportOutputSummaryRow {
    fn into_storage(self) -> Result<StorageExportOutputSummary, PostgresStorageError> {
        let durations = crate::validate_persisted(
            "export output summary durations",
            StorageTaskDurations::try_new(
                self.total_duration_ms,
                self.query_duration_ms,
                self.hydration_duration_ms,
                self.render_duration_ms,
            ),
        )?;
        crate::validate_persisted(
            "export output summary",
            StorageExportOutputSummary::try_new(
                TaskId::new(self.task_id)?,
                self.template_name,
                self.content_type,
                self.warning_count,
                self.truncated,
                self.output_expires_at.and_utc(),
                durations,
            ),
        )
    }
}

#[derive(Queryable, Selectable)]
#[diesel(table_name = crate::schema::backup_task_outputs)]
struct BackupOutputRow {
    artifact_reference: Option<Value>,
    task_id: i32,
    document: Vec<u8>,
    byte_size: i64,
    sha256: String,
    output_expires_at: NaiveDateTime,
    created_at: NaiveDateTime,
}

impl BackupOutputRow {
    fn into_storage(self) -> Result<StorageBackupOutput, PostgresStorageError> {
        if let Some(reference) = self.artifact_reference {
            if !self.document.is_empty() {
                return Err(PostgresStorageError::database(
                    "Referenced backup contains inline bytes",
                ));
            }
            return crate::validate_persisted(
                "backup artifact reference",
                StorageBackupOutput::from_reference(
                    TaskId::new(self.task_id)?,
                    serde_json::from_value(reference)
                        .map_err(|error| PostgresStorageError::database(error.to_string()))?,
                    self.byte_size,
                    self.sha256,
                    self.output_expires_at.and_utc(),
                    self.created_at.and_utc(),
                ),
            );
        }
        crate::validate_persisted(
            "backup output",
            StorageBackupOutput::try_new(
                TaskId::new(self.task_id)?,
                self.document,
                self.byte_size,
                self.sha256,
                self.output_expires_at.and_utc(),
                self.created_at.and_utc(),
            ),
        )
    }
}

#[derive(Clone, Queryable, Selectable)]
#[diesel(table_name = crate::schema::backup_task_outputs)]
struct BackupOutputSummaryRow {
    task_id: i32,
    byte_size: i64,
    sha256: String,
    output_expires_at: NaiveDateTime,
}

impl BackupOutputSummaryRow {
    fn into_storage(self) -> Result<StorageBackupOutputSummary, PostgresStorageError> {
        crate::validate_persisted(
            "backup output summary",
            StorageBackupOutputSummary::try_new(
                TaskId::new(self.task_id)?,
                self.byte_size,
                self.sha256,
                self.output_expires_at.and_utc(),
            ),
        )
    }
}

pub async fn create_task(
    runtime: &PostgresRuntime,
    request: StorageTaskCreateRequest,
) -> Result<StorageTaskSubmissionOutcome, PostgresStorageError> {
    if request.kind() == StorageTaskKind::ArchiveQuery {
        return Err(PostgresStorageError::invalid_input(
            "Archive query admission requires an original source capture",
        ));
    }
    runtime
        .with_transaction(async move |connection| create_task_on(connection, request, None).await)
        .await
}

enum InsertedTask<'a> {
    Ready(Box<TaskRow>),
    Pending {
        task: PendingTaskRow,
        binding: &'a TaskReceiptBinding,
        evidence: StorageIdentityEvidence,
    },
}

impl InsertedTask<'_> {
    fn id(&self) -> i32 {
        match self {
            Self::Ready(task) => task.id,
            Self::Pending { task, .. } => task.id,
        }
    }
}

pub(crate) async fn create_task_on(
    connection: &mut PostgresConnection,
    request: StorageTaskCreateRequest,
    archive: Option<(HistoryArchiveCaptureRequest, &HistoryArchiveExecutionPermit)>,
) -> Result<StorageTaskSubmissionOutcome, PostgresStorageError> {
    let mut new_task = NewTaskRow::from_request(&request)?;
    let submitted_by = request.submitted_by().id();
    let kind = request.kind();
    let header = task_retention::lock_on(connection).await?;
    let receipts_enabled = !matches!(header.activation, TaskReceiptActivation::Disabled);
    let binding = request.receipt_binding().filter(|_| receipts_enabled);
    if let Some(binding) = binding {
        if header.activation.key_fingerprint() != Some(binding.key_fingerprint()) {
            return Err(PostgresStorageError::unavailable(
                "Task control signing key does not match",
            ));
        }
        match task_retention::resolve_on(
            connection,
            &header,
            binding.lookup(),
            KeyLookup::LockCapacityIfFresh,
        )
        .await?
        {
            TaskSubmissionResolution::Fresh => {}
            TaskSubmissionResolution::PendingProtection(ticket) => {
                return Ok(StorageTaskSubmissionOutcome::DuplicatePendingProtection(
                    ticket,
                ));
            }
            TaskSubmissionResolution::Available(task) => {
                return Ok(StorageTaskSubmissionOutcome::DuplicateAvailable(*task));
            }
            TaskSubmissionResolution::DetailsExpired(receipt) => {
                return Ok(StorageTaskSubmissionOutcome::DuplicateDetailsExpired(
                    receipt,
                ));
            }
            TaskSubmissionResolution::ExpiryProtectionRequired(receipt) => {
                return Ok(StorageTaskSubmissionOutcome::ExpiryProtectionRequired(
                    receipt,
                ));
            }
            TaskSubmissionResolution::LegacyUnverifiable(receipt) => {
                return Ok(StorageTaskSubmissionOutcome::LegacyUnverifiable(receipt));
            }
            TaskSubmissionResolution::ProtectionDisabled => {
                return Err(PostgresStorageError::conflict(
                    "Task receipt activation changed",
                ));
            }
        }
        new_task.idempotency_key = None;
    } else {
        if receipts_enabled && new_task.idempotency_key.is_some() {
            return Err(PostgresStorageError::unavailable(
                "Protected task submission requires a receipt binding",
            ));
        }
        diesel::sql_query("SELECT public.hubuum_task_capacity_lock()")
            .execute(connection)
            .await?;
    }
    // A concurrent matching submission may have committed while this
    // transaction waited. Reading it must not consume the approval again.
    if let Some(key) = new_task.idempotency_key.as_deref() {
        use crate::schema::tasks::dsl as stored;
        if let Some(existing) = stored::tasks
            .filter(stored::submitted_by.eq(Some(submitted_by)))
            .filter(stored::idempotency_key.eq(key))
            .select(TaskRow::as_select())
            .first::<TaskRow>(connection)
            .await
            .optional()?
        {
            if existing.kind != kind.as_str() || existing.request_hash != new_task.request_hash {
                let message = "Idempotency-Key is already in use for a different task submission";
                return Err(if kind == StorageTaskKind::ArchiveQuery {
                    PostgresStorageError::idempotency_conflict(message)
                } else {
                    PostgresStorageError::conflict(message)
                });
            }
            return Ok(StorageTaskSubmissionOutcome::DuplicateAvailable(
                existing.into_storage()?,
            ));
        }
    }
    use crate::schema::tasks::dsl as stored;
    let insert = diesel::insert_into(stored::tasks).values(new_task);
    let mut inserted = match binding {
        Some(binding) => {
            // The BEFORE trigger mints logical_identity. The retention lock
            // already protects application control, and receipt admission
            // rechecks the incarnation and exact task in the same transaction.
            let (task, identity) = insert
                .returning((
                    (
                        stored::id,
                        stored::created_at,
                        sql::<Jsonb>("public.hubuum_application_control_read()"),
                    ),
                    stored::logical_identity.assume_not_null(),
                ))
                .get_result::<(PendingTaskRow, Value)>(connection)
                .await?;
            InsertedTask::Pending {
                task,
                binding,
                evidence: task_retention::decode(identity)?,
            }
        }
        None => InsertedTask::Ready(Box::new(
            insert
                .returning(TaskRow::as_returning())
                .get_result::<TaskRow>(connection)
                .await?,
        )),
    };
    let task_id = inserted.id();
    let archive_scope = if let Some((capture, permit)) = archive {
        let ready_evidence;
        let evidence = match &inserted {
            InsertedTask::Pending { evidence, .. } => evidence,
            InsertedTask::Ready(_) => {
                ready_evidence =
                    task_retention::task_identity_evidence_on(connection, task_id).await?;
                &ready_evidence
            }
        };
        let (capture, saved) = crate::backend::history_archive::capture_on_admission(
            connection,
            capture,
            Some((TaskId::new(task_id)?, evidence)),
            permit,
        )
        .await?;
        if !saved {
            return Err(capture.staging_budget_error().into());
        }
        capture.receipt_scope()
    } else {
        None
    };
    if let Some(approval) = request.approval() {
        if kind != hubuum_storage_core::StorageTaskKind::Import
            || approval.claim().actor_id() != request.submitted_by()
        {
            return Err(PostgresStorageError::reauthentication_required());
        }
        super::credential_approval::consume(
            connection,
            Some(approval.claim()),
            hubuum_storage_core::StorageCredentialOperation::ImportCredentials,
            None,
            &approval
                .context()
                .clone()
                .with_task_id(TaskId::new(task_id)?),
        )
        .await?;
    }
    if let Some(invocation) = request.remote_invocation() {
        let identity =
            task_retention::capture_invocation_on(connection, task_id, invocation).await?;
        // Capturing the invocation updates the task and runs the identity
        // trigger again. Validate the final evidence when issuing a receipt.
        if let InsertedTask::Pending { evidence, .. } = &mut inserted {
            *evidence = task_retention::decode(identity)?;
        }
    }
    match inserted {
        InsertedTask::Pending {
            task,
            binding,
            evidence,
        } => {
            let ticket = task_retention::record_admission_on(
                connection,
                &header,
                task,
                &evidence,
                binding,
                archive_scope,
            )
            .await?;
            Ok(StorageTaskSubmissionOutcome::PendingProtection(ticket))
        }
        InsertedTask::Ready(task) => {
            emit_queued_on(connection, &task).await?;
            task_retention::emit_invocation_on(connection, task.id).await?;
            log_task_queued(&task);
            Ok(StorageTaskSubmissionOutcome::CreatedReady(
                task.into_storage()?,
            ))
        }
    }
}

pub async fn get_task_access(
    runtime: &PostgresRuntime,
    task_id: i32,
) -> Result<StorageTaskAccess, PostgresStorageError> {
    validate_positive_task_id(task_id)?;
    let (task, owner_group_id) = runtime
        .with_connection(async move |connection| {
            use crate::schema::service_accounts::dsl as accounts;
            use crate::schema::tasks::dsl as stored;

            let task = stored::tasks
                .filter(stored::id.eq(task_id))
                .filter(sql::<Bool>("public.hubuum_task_details_visible(tasks.id)"))
                .select(TaskRow::as_select())
                .first::<TaskRow>(connection)
                .await?;
            let owner_group_id = match task.submitted_by {
                Some(submitter_id) => accounts::service_accounts
                    .filter(accounts::id.eq(submitter_id))
                    .select(accounts::owner_group_id)
                    .first::<i32>(connection)
                    .await
                    .optional()?,
                None => None,
            };
            let mut task = task.into_storage()?;
            super::task_discovery::enrich(connection, std::slice::from_mut(&mut task)).await?;
            Ok::<_, PostgresStorageError>((task, owner_group_id))
        })
        .await?;
    Ok(StorageTaskAccess::new(
        task,
        owner_group_id.map(GroupId::new).transpose()?,
    ))
}

pub async fn task_review_cutoff(
    runtime: &PostgresRuntime,
) -> Result<DateTime<Utc>, PostgresStorageError> {
    runtime
        .with_connection(async |connection| super::task_execution::review_cutoff(connection).await)
        .await
        .map(|now| now.and_utc())
}

pub async fn acknowledge_tasks(
    runtime: &PostgresRuntime,
    mut targets: Vec<StorageTaskReview>,
) -> Result<(), PostgresStorageError> {
    use crate::schema::tasks::dsl as stored;
    use diesel::sql_types::{Nullable, Timestamp};

    // Collapse identical targets only. Conflicting facts for one ID must fail.
    targets.sort_unstable_by_key(|target| target.id().id());
    targets.dedup();
    runtime
        .with_transaction(async move |connection| {
            // Lock in a stable order for overlapping reviews. Recheck the facts
            // used to authorize the batch before changing any rows.
            let ids: Vec<_> = targets.iter().map(|target| target.id().id()).collect();
            let rows = stored::tasks
                .filter(stored::id.eq_any(&ids))
                .filter(stored::deleted_at.is_null())
                .filter(sql::<Bool>("public.hubuum_task_details_visible(tasks.id)"))
                .order(stored::id)
                .for_no_key_update()
                .select((
                    stored::id,
                    super::task_rows::identity_expression(),
                    stored::submitted_by,
                    stored::kind,
                    stored::finished_at,
                ))
                .load::<(
                    i32,
                    Option<String>,
                    Option<i32>,
                    String,
                    Option<NaiveDateTime>,
                )>(connection)
                .await?;
            if rows.len() != targets.len()
                || rows.into_iter().zip(targets).any(
                    |((id, identity, owner, kind, finished), target)| {
                        target.id().id() != id
                            || target.identity().map(|identity| identity.to_string()) != identity
                            || target.submitted_by().map(PrincipalId::id) != owner
                            || target.kind().as_str() != kind
                            || Some(target.finished_at().naive_utc()) != finished
                    },
                )
            {
                return Err(PostgresStorageError::conflict("Task changed during review"));
            }
            diesel::update(
                stored::tasks
                    .filter(stored::id.eq_any(ids))
                    .filter(stored::acknowledged_at.is_null()),
            )
            .set(stored::acknowledged_at.eq(sql::<Nullable<Timestamp>>(
                "clock_timestamp() AT TIME ZONE 'UTC'",
            )))
            .execute(connection)
            .await?;
            Ok(())
        })
        .await
}

pub async fn list_tasks(
    runtime: &PostgresRuntime,
    query: StorageTaskListQuery,
) -> Result<StoragePage<StorageTask>, PostgresStorageError> {
    let search = query.search().cloned().unwrap_or_default();
    let excluded_kind = query.excluded_kind();
    let (submitted_by, kind, status, options) = query.into_parts();
    let submitted_by = submitted_by.map(PrincipalId::id);
    reject_query_filters(&options, "tasks")?;
    let options = crate::cursor::normalize_query_options(options, FilterField::Id, false)?;
    if options.include_total() {
        runtime
            .with_read_only_snapshot(async |connection| {
                list_tasks_on(
                    connection,
                    submitted_by,
                    kind,
                    status,
                    excluded_kind,
                    &search,
                    &options,
                )
                .await
            })
            .await
    } else {
        runtime
            .with_connection(async |connection| {
                list_tasks_on(
                    connection,
                    submitted_by,
                    kind,
                    status,
                    excluded_kind,
                    &search,
                    &options,
                )
                .await
            })
            .await
    }
}

// The target check and the full child page, including any total, must use
// the same snapshot even when a restore can replace the numeric ID.
async fn require_read_target(
    connection: &mut PostgresConnection,
    target: StorageTaskReadTarget,
) -> Result<(), PostgresStorageError> {
    let Some(identity) = target.identity() else {
        return Ok(());
    };
    use crate::schema::tasks::dsl as tasks;
    tasks::tasks
        .filter(tasks::id.eq(target.id().id()))
        .filter(tasks::deleted_at.is_null())
        .filter(super::task_rows::identity_expression().eq(identity.to_string()))
        .select(tasks::id)
        .first::<i32>(connection)
        .await?;
    Ok(())
}

pub async fn list_task_events(
    runtime: &PostgresRuntime,
    query: StorageTaskChildListQuery,
) -> Result<StoragePage<StorageTaskEvent>, PostgresStorageError> {
    let (target, options) = query.into_parts();
    let task_id = target.id().id();
    let options = normalize_task_child_page_options(options, "task events")?;
    if options.include_total() || target.identity().is_some() {
        runtime
            .with_read_only_snapshot(async |connection| {
                require_read_target(connection, target).await?;
                list_task_events_on(connection, task_id, &options).await
            })
            .await
    } else {
        runtime
            .with_connection(async |connection| {
                list_task_events_on(connection, task_id, &options).await
            })
            .await
    }
}

pub async fn list_import_task_results(
    runtime: &PostgresRuntime,
    query: StorageTaskChildListQuery,
) -> Result<StoragePage<StorageImportTaskResult>, PostgresStorageError> {
    let (target, options) = query.into_parts();
    let task_id = target.id().id();
    let options = normalize_task_child_page_options(options, "import task results")?;
    if options.include_total() || target.identity().is_some() {
        runtime
            .with_read_only_snapshot(async |connection| {
                require_read_target(connection, target).await?;
                list_import_task_results_on(connection, task_id, &options).await
            })
            .await
    } else {
        runtime
            .with_connection(async |connection| {
                list_import_task_results_on(connection, task_id, &options).await
            })
            .await
    }
}

pub async fn list_export_output_summaries(
    runtime: &PostgresRuntime,
    task_ids: Vec<i32>,
) -> Result<Vec<StorageExportOutputSummary>, PostgresStorageError> {
    if task_ids.is_empty() {
        return Ok(Vec::new());
    }
    runtime
        .with_connection(async move |connection| {
            use crate::schema::export_task_outputs::dsl as outputs;
            outputs::export_task_outputs
                .filter(outputs::task_id.eq_any(task_ids))
                .filter(sql::<Bool>("public.hubuum_task_outputs_visible(task_id)"))
                .select(ExportOutputSummaryRow::as_select())
                .load::<ExportOutputSummaryRow>(connection)
                .await
        })
        .await
        .and_then(|rows| {
            rows.into_iter()
                .map(ExportOutputSummaryRow::into_storage)
                .collect()
        })
}

pub async fn list_backup_output_summaries(
    runtime: &PostgresRuntime,
    task_ids: Vec<i32>,
) -> Result<Vec<StorageBackupOutputSummary>, PostgresStorageError> {
    if task_ids.is_empty() {
        return Ok(Vec::new());
    }
    runtime
        .with_connection(async move |connection| {
            use crate::schema::backup_task_outputs::dsl as outputs;
            outputs::backup_task_outputs
                .filter(outputs::task_id.eq_any(task_ids))
                .filter(sql::<Bool>("public.hubuum_task_outputs_visible(task_id)"))
                .select(BackupOutputSummaryRow::as_select())
                .load::<BackupOutputSummaryRow>(connection)
                .await
        })
        .await
        .and_then(|rows| {
            rows.into_iter()
                .map(BackupOutputSummaryRow::into_storage)
                .collect()
        })
}

pub async fn get_export_output_summary(
    runtime: &PostgresRuntime,
    task_id: i32,
) -> Result<StorageTaskOutputLookup<StorageExportOutputSummary>, PostgresStorageError> {
    validate_positive_task_id(task_id)?;
    let row = runtime
        .with_connection(async move |connection| {
            use crate::schema::export_task_outputs::dsl as outputs;
            outputs::export_task_outputs
                .filter(outputs::task_id.eq(task_id))
                .filter(sql::<Bool>("public.hubuum_task_outputs_visible(task_id)"))
                .select(ExportOutputSummaryRow::as_select())
                .first::<ExportOutputSummaryRow>(connection)
                .await
                .optional()
        })
        .await?;
    classify_output(row, |row| row.output_expires_at, |row| row.into_storage())
}

pub async fn get_backup_output_summary(
    runtime: &PostgresRuntime,
    task_id: i32,
) -> Result<StorageTaskOutputLookup<StorageBackupOutputSummary>, PostgresStorageError> {
    validate_positive_task_id(task_id)?;
    let row = runtime
        .with_connection(async move |connection| {
            use crate::schema::backup_task_outputs::dsl as outputs;
            outputs::backup_task_outputs
                .filter(outputs::task_id.eq(task_id))
                .filter(sql::<Bool>("public.hubuum_task_outputs_visible(task_id)"))
                .select(BackupOutputSummaryRow::as_select())
                .first::<BackupOutputSummaryRow>(connection)
                .await
                .optional()
        })
        .await?;
    classify_output(row, |row| row.output_expires_at, |row| row.into_storage())
}

pub async fn get_export_output(
    runtime: &PostgresRuntime,
    target: StorageTaskReadTarget,
) -> Result<StorageTaskOutputLookup<StorageExportOutput>, PostgresStorageError> {
    let task_id = target.id().id();
    let row = runtime
        .with_connection(async move |connection| {
            use crate::schema::export_task_outputs::dsl as outputs;
            let mut query = outputs::export_task_outputs
                .filter(outputs::task_id.eq(task_id))
                .filter(sql::<Bool>("public.hubuum_task_outputs_visible(task_id)"))
                .into_boxed();
            if let Some(identity) = target.identity() {
                use crate::schema::tasks::dsl as tasks;
                let owner = tasks::tasks
                    .filter(tasks::id.eq(task_id))
                    .filter(tasks::deleted_at.is_null())
                    .filter(super::task_rows::identity_expression().eq(identity.to_string()))
                    .select(tasks::id);
                query = query.filter(outputs::task_id.eq_any(owner));
            }
            query
                .select(ExportOutputRow::as_select())
                .first::<ExportOutputRow>(connection)
                .await
                .optional()
        })
        .await?;
    classify_output(row, |row| row.output_expires_at, |row| row.into_storage())
}

pub async fn get_backup_output(
    runtime: &PostgresRuntime,
    target: StorageTaskReadTarget,
) -> Result<StorageTaskOutputLookup<StorageBackupOutput>, PostgresStorageError> {
    let task_id = target.id().id();
    let row = runtime
        .with_connection(async move |connection| {
            use crate::schema::backup_task_outputs::dsl as outputs;
            let mut query = outputs::backup_task_outputs
                .filter(outputs::task_id.eq(task_id))
                .filter(sql::<Bool>("public.hubuum_task_outputs_visible(task_id)"))
                .into_boxed();
            if let Some(identity) = target.identity() {
                use crate::schema::tasks::dsl as tasks;
                let owner = tasks::tasks
                    .filter(tasks::id.eq(task_id))
                    .filter(tasks::deleted_at.is_null())
                    .filter(super::task_rows::identity_expression().eq(identity.to_string()))
                    .select(tasks::id);
                query = query.filter(outputs::task_id.eq_any(owner));
            }
            query
                .select(BackupOutputRow::as_select())
                .first::<BackupOutputRow>(connection)
                .await
                .optional()
        })
        .await?;
    classify_output(row, |row| row.output_expires_at, |row| row.into_storage())
}

fn build_task_query(
    submitted_by: Option<i32>,
    kind: Option<StorageTaskKind>,
    status: Option<StorageTaskStatus>,
    excluded_kind: Option<StorageTaskKind>,
    search: &StorageTaskSearch,
) -> crate::schema::tasks::BoxedQuery<'static, diesel::pg::Pg> {
    use crate::schema::tasks::dsl as stored;
    let mut query = stored::tasks
        .filter(sql::<Bool>("public.hubuum_task_details_visible(tasks.id)"))
        .into_boxed();
    if let Some(identity) = search.identity() {
        query = query.filter(super::task_rows::identity_expression().eq(identity.to_string()));
    }
    if let Some(submitted_by) = submitted_by {
        query = query.filter(stored::submitted_by.eq(Some(submitted_by)));
    }
    if let Some(kind) = kind {
        query = query.filter(stored::kind.eq(kind.as_str()));
    }
    if let Some(status) = status {
        query = query.filter(stored::status.eq(status.as_str()));
    }
    if let Some(excluded_kind) = excluded_kind {
        query = query.filter(stored::kind.ne(excluded_kind.as_str()));
    }
    if let Some(values) = search.kinds() {
        query = query
            .filter(stored::kind.eq_any(values.iter().map(|v| v.as_str()).collect::<Vec<_>>()));
    }
    if let Some(values) = search.statuses() {
        query = query
            .filter(stored::status.eq_any(values.iter().map(|v| v.as_str()).collect::<Vec<_>>()));
    }
    if let Some(value) = search.acknowledged() {
        query = if value {
            query.filter(stored::acknowledged_at.is_not_null())
        } else {
            query.filter(stored::acknowledged_at.is_null())
        };
    }
    if let Some(value) = search.cancel_requested() {
        if value {
            query = query.filter(stored::cancel_requested_at.is_not_null());
        } else {
            query = query.filter(stored::cancel_requested_at.is_null());
        }
    }
    if let Some(value) = search.terminal_reason() {
        query = query.filter(stored::terminal_reason.eq(value.as_str()));
    }
    if let Some(value) = search.trace_id() {
        query = query.filter(stored::trace_id.eq(value.to_owned()));
    }
    if let Some(value) = search.created().after() {
        query = match task_search_timestamp(value) {
            Some(value) => query.filter(stored::created_at.ge(value)),
            None => query.filter(sql::<Bool>("FALSE")),
        };
    }
    if let Some(value) = search.created().before() {
        query = match task_search_timestamp(value) {
            Some(value) => query.filter(stored::created_at.lt(value)),
            None => query.filter(stored::created_at.is_not_null()),
        };
    }
    if let Some(value) = search.started().after() {
        query = match task_search_timestamp(value) {
            Some(value) => query.filter(stored::started_at.ge(value)),
            None => query.filter(sql::<Bool>("FALSE")),
        };
    }
    if let Some(value) = search.started().before() {
        query = match task_search_timestamp(value) {
            Some(value) => query.filter(stored::started_at.lt(value)),
            None => query.filter(stored::started_at.is_not_null()),
        };
    }
    if let Some(value) = search.finished().after() {
        query = match task_search_timestamp(value) {
            Some(value) => query.filter(stored::finished_at.ge(value)),
            None => query.filter(sql::<Bool>("FALSE")),
        };
    }
    if let Some(value) = search.finished().before() {
        query = match task_search_timestamp(value) {
            Some(value) => query.filter(stored::finished_at.lt(value)),
            None => query.filter(stored::finished_at.is_not_null()),
        };
    }
    if let Some(discovery) = search.discovery() {
        for predicate in discovery.predicates() {
            if let Some((expression, value)) =
                super::task_discovery::predicate_expression(predicate)
            {
                query = query.filter(
                    sql::<Bool>(&format!("({expression}) = "))
                        .bind::<diesel::sql_types::Text, _>(value),
                );
            } else if let hubuum_storage_core::TaskDiscoveryPredicate::OutputState(state) =
                predicate
            {
                let state = match state {
                    hubuum_storage_core::TaskOutputState::Available => "available",
                    hubuum_storage_core::TaskOutputState::Expired => "expired",
                    hubuum_storage_core::TaskOutputState::NotProduced => "not_produced",
                    hubuum_storage_core::TaskOutputState::Unknown => "unknown",
                };
                query = query.filter(sql::<Bool>("(CASE WHEN tasks.discovery_metadata->'data'->'output'->>'state' = 'produced' THEN CASE WHEN (tasks.discovery_metadata->'data'->'output'->>'expires_at')::timestamptz > ")
                    .bind::<diesel::sql_types::Timestamptz,_>(discovery.evaluated_at())
                    .sql(" AND (EXISTS (SELECT 1 FROM export_task_outputs e WHERE e.task_id = tasks.id) OR EXISTS (SELECT 1 FROM schema_profile_outputs p WHERE p.task_id = tasks.id) OR EXISTS (SELECT 1 FROM backup_task_outputs b WHERE b.task_id = tasks.id)
         OR (tasks.kind='archive_query' AND tasks.status='succeeded' AND public.hubuum_task_outputs_visible(tasks.id) AND EXISTS (SELECT 1 FROM artifact_task_owners o WHERE o.task_id=tasks.id AND o.task_identity=(tasks.logical_identity #>> '{subject,identity,identity}')::uuid AND o.archive_ready_at IS NOT NULL))) THEN 'available' ELSE 'expired' END WHEN tasks.discovery_metadata->'data'->'output'->>'state' = 'not_produced' THEN 'not_produced' ELSE 'unknown' END) = ")
                    .bind::<diesel::sql_types::Text,_>(state.to_string()));
            }
        }
    }
    query
}

// PostgreSQL stores microseconds. Both >= lower and < upper need a ceiling,
// otherwise Diesel's truncation would change nanosecond boundary semantics.
fn task_search_timestamp(value: DateTime<Utc>) -> Option<NaiveDateTime> {
    let remainder = value.timestamp_subsec_nanos() % 1_000;
    let adjustment = (1_000 - remainder) % 1_000;
    value
        .checked_add_signed(Duration::nanoseconds(i64::from(adjustment)))
        .map(|value| value.naive_utc())
}

async fn list_tasks_on(
    connection: &mut PostgresConnection,
    submitted_by: Option<i32>,
    kind: Option<StorageTaskKind>,
    status: Option<StorageTaskStatus>,
    excluded_kind: Option<StorageTaskKind>,
    search: &StorageTaskSearch,
    options: &QueryOptions,
) -> Result<StoragePage<StorageTask>, PostgresStorageError> {
    let total = if options.include_total() {
        let total = build_task_query(submitted_by, kind, status, excluded_kind, search)
            .count()
            .get_result::<i64>(connection)
            .await?;
        crate::reach_fault_point(crate::PostgresFaultPoint::PageAfterCount, Some(connection))
            .await?;
        Some(total)
    } else {
        None
    };
    let mut storage_query = build_task_query(submitted_by, kind, status, excluded_kind, search);
    let sql_fields = task_cursor_fields(options)?;
    crate::apply_query_options_with_fields!(
        storage_query,
        options,
        sql_fields,
        crate::cursor::CursorTieBreaker::new(
            FilterField::Id,
            false,
            task_cursor_field(&FilterField::Id)?,
        )
    );
    let mut tasks = storage_query
        .select(TaskRow::as_select())
        .load::<TaskRow>(connection)
        .await?
        .into_iter()
        .map(TaskRow::into_storage)
        .collect::<Result<Vec<_>, _>>()?;
    super::task_discovery::enrich(connection, &mut tasks).await?;
    crate::persisted_page(tasks, total)
}

fn task_cursor_fields(options: &QueryOptions) -> Result<Vec<CursorSqlField>, PostgresStorageError> {
    options
        .sort()
        .iter()
        .map(|sort| task_cursor_field(&sort.field))
        .collect()
}

fn task_cursor_field(field: &FilterField) -> Result<CursorSqlField, PostgresStorageError> {
    Ok(match field {
        FilterField::Id => CursorSqlField {
            column: "tasks.id",
            sql_type: CursorSqlType::Integer,
            nullable: false,
        },
        FilterField::Kind => CursorSqlField {
            column: "tasks.kind",
            sql_type: CursorSqlType::String,
            nullable: false,
        },
        FilterField::Status => CursorSqlField {
            column: "tasks.status",
            sql_type: CursorSqlType::String,
            nullable: false,
        },
        FilterField::SubmittedBy => CursorSqlField {
            column: "tasks.submitted_by",
            sql_type: CursorSqlType::Integer,
            nullable: true,
        },
        FilterField::CreatedAt => CursorSqlField {
            column: "tasks.created_at",
            sql_type: CursorSqlType::DateTime,
            nullable: false,
        },
        FilterField::StartedAt => CursorSqlField {
            column: "tasks.started_at",
            sql_type: CursorSqlType::DateTime,
            nullable: true,
        },
        FilterField::FinishedAt => CursorSqlField {
            column: "tasks.finished_at",
            sql_type: CursorSqlType::DateTime,
            nullable: true,
        },
        field => {
            return Err(PostgresStorageError::invalid_input(format!(
                "Field '{field}' is not orderable for tasks"
            )));
        }
    })
}

pub(super) async fn emit_queued_on(
    connection: &mut PostgresConnection,
    task: &TaskRow,
) -> Result<(), PostgresStorageError> {
    let actor_user_id = task.submitted_by.ok_or_else(|| {
        PostgresStorageError::database("Newly queued task is missing its submitter")
    })?;
    let provenance = MutationProvenance::user_for_task(
        PrincipalId::new(actor_user_id)?,
        task.initiator_user_id.map(PrincipalId::new).transpose()?,
        TaskId::new(task.id)?,
    )
    .with_trace_link(task.trace_link()?);
    let document = AuditDocument::try_new(
        "Task queued",
        None,
        None,
        json!({
            "task_id": task.id,
            "task_kind": task.kind,
        }),
    )?;
    let event =
        NewEvent::from_document(EntityType::Task, Action::Queued, ActorKind::User, document)
            .map_err(|error| PostgresStorageError::internal(error.to_string()))?
            .with_entity_id(hubuum_events_core::EventEntityId::new(task.id)?)
            .with_mutation_provenance(&provenance);
    append_event(connection, &event).await?;
    if task.kind == StorageTaskKind::ArchiveQuery.as_str() {
        let evidence =
            super::task_retention::task_identity_evidence_on(connection, task.id).await?;
        let at = super::database_now(connection).await?.and_utc();
        super::event_record::append_archive_request_event(
            connection,
            evidence.archive_request_accepted_event(at)?,
        )
        .await?;
    }
    notify_task_queue(connection, task.id).await?;
    Ok(())
}

fn log_task_queued(task: &TaskRow) {
    tracing::info!(
        message = "Task queued",
        backend = "postgresql",
        task_id = task.id,
        task_kind = task.kind,
        status = task.status,
        submitted_by = ?task.submitted_by,
        total_items = task.total_items,
        idempotency_key_present = task.idempotency_key.is_some(),
    );
}

async fn list_task_events_on(
    connection: &mut PostgresConnection,
    task_id: i32,
    options: &QueryOptions,
) -> Result<StoragePage<StorageTaskEvent>, PostgresStorageError> {
    let total = if options.include_total() {
        use crate::schema::events::dsl as stored;
        let total = stored::events
            .filter(stored::entity_type.eq(EntityType::Task.as_str()))
            .filter(stored::entity_id.eq(Some(task_id)))
        .filter(sql::<Bool>("public.hubuum_task_details_visible(events.entity_id) AND events.logical_identity #>> '{references,/entity_id,reference,identity}' = (SELECT t.logical_identity #>> '{subject,identity,identity}' FROM tasks t WHERE t.id=events.entity_id)"))
            .count()
            .get_result::<i64>(connection)
            .await?;
        crate::reach_fault_point(crate::PostgresFaultPoint::PageAfterCount, Some(connection))
            .await?;
        Some(total)
    } else {
        None
    };
    let events = load_task_events(connection, task_id, options).await?;
    let events = events
        .into_iter()
        .map(TaskEventRow::into_storage)
        .collect::<Result<Vec<_>, _>>()?;
    crate::persisted_page(events, total)
}

async fn load_task_events(
    connection: &mut PostgresConnection,
    task_id: i32,
    options: &QueryOptions,
) -> Result<Vec<TaskEventRow>, PostgresStorageError> {
    let cursor_id = decode_i64_page_cursor(options, "task events")?;
    let descending = page_descending(options);
    let limit = page_limit(options)?;
    use crate::schema::events::dsl as stored;
    let mut query = stored::events
        .filter(stored::entity_type.eq(EntityType::Task.as_str()))
        .filter(stored::entity_id.eq(Some(task_id)))
        .filter(sql::<Bool>("public.hubuum_task_details_visible(events.entity_id) AND events.logical_identity #>> '{references,/entity_id,reference,identity}' = (SELECT t.logical_identity #>> '{subject,identity,identity}' FROM tasks t WHERE t.id=events.entity_id)"))
        .into_boxed();
    if let Some(cursor_id) = cursor_id {
        query = if descending {
            query.filter(stored::id.lt(cursor_id))
        } else {
            query.filter(stored::id.gt(cursor_id))
        };
    }
    let selection = (
        stored::logical_identity,
        stored::id,
        stored::entity_id,
        stored::action,
        stored::summary,
        stored::metadata,
        stored::occurred_at,
        stored::actor_user_id,
        stored::actor_kind,
        stored::initiator_user_id,
        stored::task_id,
    );
    if descending {
        Ok(query
            .order(stored::id.desc())
            .limit(limit)
            .select(selection)
            .load::<TaskEventRow>(connection)
            .await?)
    } else {
        Ok(query
            .order(stored::id.asc())
            .limit(limit)
            .select(selection)
            .load::<TaskEventRow>(connection)
            .await?)
    }
}

async fn list_import_task_results_on(
    connection: &mut PostgresConnection,
    task_id: i32,
    options: &QueryOptions,
) -> Result<StoragePage<StorageImportTaskResult>, PostgresStorageError> {
    use crate::schema::import_task_results::dsl as stored;
    let total = if options.include_total() {
        let total = stored::import_task_results
            .filter(stored::task_id.eq(task_id))
            .filter(sql::<Bool>("public.hubuum_task_details_visible(task_id)"))
            .count()
            .get_result::<i64>(connection)
            .await?;
        crate::reach_fault_point(crate::PostgresFaultPoint::PageAfterCount, Some(connection))
            .await?;
        Some(total)
    } else {
        None
    };
    let cursor_id = decode_i32_page_cursor(options, "import task results")?;
    let descending = page_descending(options);
    let limit = page_limit(options)?;
    let mut storage_query = stored::import_task_results
        .filter(stored::task_id.eq(task_id))
        .filter(sql::<Bool>("public.hubuum_task_details_visible(task_id)"))
        .into_boxed();
    if let Some(cursor_id) = cursor_id {
        storage_query = if descending {
            storage_query.filter(stored::id.lt(cursor_id))
        } else {
            storage_query.filter(stored::id.gt(cursor_id))
        };
    }
    let results = if descending {
        storage_query
            .order(stored::id.desc())
            .limit(limit)
            .select(ImportTaskResultRow::as_select())
            .load::<ImportTaskResultRow>(connection)
            .await?
    } else {
        storage_query
            .order(stored::id.asc())
            .limit(limit)
            .select(ImportTaskResultRow::as_select())
            .load::<ImportTaskResultRow>(connection)
            .await?
    };
    let results = results
        .into_iter()
        .map(ImportTaskResultRow::into_storage)
        .collect::<Result<Vec<_>, _>>()?;
    crate::persisted_page(results, total)
}

fn normalize_task_child_page_options(
    options: QueryOptions,
    resource: &str,
) -> Result<QueryOptions, PostgresStorageError> {
    reject_query_filters(&options, resource)?;
    let options = crate::cursor::normalize_query_options(options, FilterField::Id, false)?;
    if options
        .sort()
        .iter()
        .any(|sort| sort.field != FilterField::Id)
    {
        return Err(PostgresStorageError::invalid_input(format!(
            "Only the id field is orderable for {resource}"
        )));
    }
    Ok(options)
}

fn reject_query_filters(
    options: &QueryOptions,
    resource: &str,
) -> Result<(), PostgresStorageError> {
    if options.filters().is_empty() {
        return Ok(());
    }
    Err(PostgresStorageError::invalid_input(format!(
        "QueryOptions filters are not supported for {resource}; use the typed query scope"
    )))
}

fn decode_i64_page_cursor(
    options: &QueryOptions,
    resource: &str,
) -> Result<Option<i64>, PostgresStorageError> {
    let Some(values) = options
        .cursor_values(options.sort())
        .map_err(|error| PostgresStorageError::invalid_input(error.to_string()))?
    else {
        return Ok(None);
    };
    match values.as_ref() {
        [CursorValue::Integer(value)] => Ok(Some(*value)),
        _ => Err(PostgresStorageError::invalid_input(format!(
            "{resource} cursor does not match the current sort order"
        ))),
    }
}

fn decode_i32_page_cursor(
    options: &QueryOptions,
    resource: &str,
) -> Result<Option<i32>, PostgresStorageError> {
    decode_i64_page_cursor(options, resource)?
        .map(|value| {
            i32::try_from(value)
                .map_err(|_| PostgresStorageError::invalid_input("cursor id is out of range"))
        })
        .transpose()
}

fn page_descending(options: &QueryOptions) -> bool {
    options
        .sort()
        .as_slice()
        .first()
        .is_some_and(|sort| sort.descending)
}

fn page_limit(options: &QueryOptions) -> Result<i64, PostgresStorageError> {
    Ok(crate::cursor::validated_query_limit(options.limit())?
        .unwrap_or(DEFAULT_PAGE_WITH_LOOKAHEAD as i64))
}

fn classify_output<T, U>(
    row: Option<T>,
    expires_at: impl FnOnce(&T) -> NaiveDateTime,
    convert: impl FnOnce(T) -> Result<U, PostgresStorageError>,
) -> Result<StorageTaskOutputLookup<U>, PostgresStorageError> {
    Ok(match row {
        Some(row) => {
            let expires_at = expires_at(&row);
            if expires_at > Utc::now().naive_utc() {
                StorageTaskOutputLookup::Available(convert(row)?)
            } else {
                StorageTaskOutputLookup::Expired {
                    expires_at: expires_at.and_utc(),
                }
            }
        }
        None => StorageTaskOutputLookup::Missing,
    })
}

fn validate_positive_task_id(task_id: i32) -> Result<(), PostgresStorageError> {
    if task_id > 0 {
        Ok(())
    } else {
        Err(PostgresStorageError::invalid_input(
            "task id must be positive",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hubuum_query::{ParsedQueryParam, SearchOperator, SortParam};
    use hubuum_storage_core::StorageErrorKind;

    #[test]
    fn task_cursor_mapping_covers_the_public_sort_contract() {
        let options = QueryOptions::new(
            Vec::new(),
            [
                FilterField::Id,
                FilterField::Kind,
                FilterField::Status,
                FilterField::SubmittedBy,
                FilterField::CreatedAt,
                FilterField::StartedAt,
                FilterField::FinishedAt,
            ]
            .into_iter()
            .map(|field| SortParam {
                field,
                descending: false,
            })
            .collect::<Vec<_>>(),
            None,
            None,
            false,
        )
        .unwrap();

        assert_eq!(task_cursor_fields(&options).unwrap().len(), 7);
    }

    #[test]
    fn task_pages_reject_untyped_query_filters() {
        let options = QueryOptions::new(
            vec![
                ParsedQueryParam::from_parts(
                    FilterField::Status,
                    SearchOperator::Equals { is_negated: false },
                    "queued",
                )
                .unwrap(),
            ],
            Vec::new(),
            None,
            None,
            false,
        )
        .unwrap();

        let error = reject_query_filters(&options, "tasks").unwrap_err();

        assert_eq!(error.kind(), StorageErrorKind::InvalidInput);
    }

    #[test]
    fn task_child_pages_reject_query_filters() {
        let options = QueryOptions::new(
            vec![
                ParsedQueryParam::from_parts(
                    FilterField::Id,
                    SearchOperator::Equals { is_negated: false },
                    "1",
                )
                .unwrap(),
            ],
            Vec::new(),
            None,
            None,
            false,
        )
        .unwrap();

        let error = normalize_task_child_page_options(options, "task events").unwrap_err();

        assert_eq!(error.kind(), StorageErrorKind::InvalidInput);
    }

    #[test]
    fn invalid_persisted_export_output_is_a_backend_failure() {
        let timestamp = chrono::DateTime::from_timestamp(1_700_000_000, 0)
            .unwrap()
            .naive_utc();
        let row = ExportOutputRow {
            artifact_reference: None,
            task_id: 1,
            template_name: None,
            content_type: "application/json".to_string(),
            json_output: Some(serde_json::json!({})),
            text_output: None,
            meta_json: serde_json::json!({}),
            warnings_json: serde_json::json!([]),
            warning_count: -1,
            truncated: false,
            output_expires_at: timestamp,
            total_duration_ms: 0,
            query_duration_ms: 0,
            hydration_duration_ms: 0,
            render_duration_ms: 0,
            created_at: timestamp,
        };

        let error = row
            .into_storage()
            .err()
            .expect("invalid persisted export output must fail conversion");

        assert_eq!(error.kind(), StorageErrorKind::Backend);
    }

    #[test]
    fn invalid_persisted_backup_output_is_a_backend_failure() {
        let timestamp = chrono::DateTime::from_timestamp(1_700_000_000, 0)
            .unwrap()
            .naive_utc();
        let row = BackupOutputRow {
            artifact_reference: None,
            task_id: 1,
            document: b"{}".to_vec(),
            byte_size: 3,
            sha256: "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a".to_string(),
            output_expires_at: timestamp,
            created_at: timestamp,
        };

        let error = row
            .into_storage()
            .err()
            .expect("invalid persisted backup output must fail conversion");

        assert_eq!(error.kind(), StorageErrorKind::Backend);
    }
}
