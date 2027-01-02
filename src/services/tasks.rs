mod fingerprints;
pub(crate) use fingerprints::{TaskSubmissionOperation, legacy_task_fingerprint};
mod submission;
pub(crate) use submission::{
    AuthorizedExpiredTaskSubmission, TaskSubmissionAttempt, authorize_receipt,
};

use crate::models::task::task_kind_from_db;
use hubuum_domain::{GroupId, PrincipalId};
use hubuum_storage_core::{
    HistoryArchiveExecutionPermit, HistoryArchiveRetrievalAttempt, HistoryArchiveStorage,
    HistoryArchiveTaskReview, StorageTaskClaimRequest,
};
use hubuum_task_core::IdempotencyKey;
use std::ops::Deref;
use std::time::Duration;
use tracing::{Instrument, field, info_span};

use crate::errors::ApiError;
use crate::extractors::{Authenticated, ExpectedTaskIdentity};
use crate::models::search::QueryOptions;
use crate::models::{
    BackupOutputLookup, BackupTaskOutput, BackupTaskOutputSummary, ExportOutputLookup,
    ExportTaskOutput, ExportTaskOutputSummary, ImportTaskResultRecord, NewTaskEventRecord,
    PrincipalID, TaskEventRecord, TaskEventResponse, TaskID, TaskKind, TaskRecord,
    TaskResultCounts, TaskStatus, TokenID, TokenScope,
};
use crate::observability::tracing as telemetry;
use crate::pagination::{SKIPPED_TOTAL_COUNT, finalize_page, prepare_db_pagination};
use crate::permissions::AppContext;
use crate::permissions::visibility::filter_authorized_cursor_page_from_storage;
use crate::permissions::{
    AuthorizationContext, AuthorizationMode, PermissionDecision, PrincipalRef, ResourceRef,
};

use crate::storage::{
    AuthenticationStorage, ComputedFieldStorage, ExecutionStorage, StorageBackupOutput,
    StorageBackupOutputSummary, StorageContext, StorageExecutionScope, StorageExportOutput,
    StorageExportOutputSummary, StorageImportTaskResult, StorageTask, StorageTaskActiveStatus,
    StorageTaskActiveUpdate, StorageTaskChildListQuery, StorageTaskClaim, StorageTaskCompletion,
    StorageTaskCompletionPayload, StorageTaskCreateRequest, StorageTaskEvent,
    StorageTaskEventAppend, StorageTaskEventInput, StorageTaskFailure, StorageTaskKind,
    StorageTaskLease, StorageTaskLeaseDuration, StorageTaskListQuery, StorageTaskOutputLookup,
    StorageTaskResultCounts, StorageTaskScopeSnapshot, StorageTaskStatus,
    StorageTaskTerminalStatus, StorageTaskTerminalUpdate, TaskExecutionStorage, TaskQueueStorage,
    storage_handle,
};
use crate::traits::AuthzSubject;
use hubuum_storage_core::{
    StorageTaskRemoteInvocation, StorageTaskSearch, StorageTaskSubmissionOutcome,
    TaskReceiptBinding,
};

pub(crate) struct TaskSubmission {
    approval: Option<hubuum_storage_core::StorageCredentialUse>,
    kind: TaskKind,
    submitted_by: PrincipalID,
    payload: serde_json::Value,
    total_items: i32,
    idempotency_key: Option<IdempotencyKey>,
    request_hash: Option<String>,
    scope_snapshot: StorageTaskScopeSnapshot,
    receipt_binding: Option<TaskReceiptBinding>,
    remote_invocation: Option<StorageTaskRemoteInvocation>,
}

/// Application-owned task projection paired with an opaque backend claim.
#[doc(hidden)]
pub struct ClaimedTask {
    task: TaskRecord,
    lease: StorageTaskLease,
}

impl ClaimedTask {
    pub(crate) fn from_storage(claim: StorageTaskClaim) -> Result<Self, ApiError> {
        let (task, lease) = claim.into_parts();
        Ok(Self {
            task: task_from_storage(task)?,
            lease,
        })
    }

    pub(crate) const fn lease(&self) -> &StorageTaskLease {
        &self.lease
    }
}

impl Deref for ClaimedTask {
    type Target = TaskRecord;

    fn deref(&self) -> &Self::Target {
        &self.task
    }
}

pub(crate) struct TaskStateChange {
    status: TaskStatus,
    counts: TaskResultCounts,
    summary: Option<String>,
    started_at: Option<chrono::NaiveDateTime>,
}

impl TaskStateChange {
    pub(crate) const fn new(status: TaskStatus, counts: TaskResultCounts) -> Self {
        Self {
            status,
            counts,
            summary: None,
            started_at: None,
        }
    }

    pub(crate) fn summary(mut self, summary: impl Into<String>) -> Self {
        self.summary = Some(summary.into());
        self
    }

    pub(crate) const fn started_at(mut self, started_at: Option<chrono::NaiveDateTime>) -> Self {
        self.started_at = started_at;
        self
    }
}

fn storage_lease_duration(duration: Duration) -> Result<StorageTaskLeaseDuration, ApiError> {
    let milliseconds = i64::try_from(duration.as_millis()).map_err(|_| {
        ApiError::BadRequest("Task lease duration is too large for storage".to_string())
    })?;
    StorageTaskLeaseDuration::from_milliseconds(milliseconds).ok_or_else(|| {
        ApiError::BadRequest("Task lease duration must be greater than zero".to_string())
    })
}

fn storage_task_state_update(
    task: &ClaimedTask,
    change: TaskStateChange,
) -> Result<StorageTaskActiveUpdate, ApiError> {
    let (processed, succeeded, failed) = change.counts.into();
    Ok(StorageTaskActiveUpdate::new(
        task.lease.clone(),
        StorageTaskActiveStatus::try_from_status(task_status_to_storage(change.status))
            .map_err(|error| ApiError::from(error.into_request_error()))?,
        StorageTaskResultCounts::try_new(processed, succeeded, failed)
            .map_err(|error| ApiError::from(error.into_request_error()))?,
    )
    .summary(change.summary)
    .started_at(change.started_at.map(|timestamp| timestamp.and_utc())))
}

fn storage_task_terminal_update(
    task: &ClaimedTask,
    change: TaskStateChange,
) -> Result<StorageTaskTerminalUpdate, ApiError> {
    let (processed, succeeded, failed) = change.counts.into();
    Ok(StorageTaskTerminalUpdate::new(
        task.lease.clone(),
        StorageTaskTerminalStatus::try_from_status(task_status_to_storage(change.status))
            .map_err(|error| ApiError::from(error.into_request_error()))?,
        StorageTaskResultCounts::try_new(processed, succeeded, failed)
            .map_err(|error| ApiError::from(error.into_request_error()))?,
    )
    .summary(change.summary)
    .started_at(change.started_at.map(|timestamp| timestamp.and_utc())))
}

fn storage_task_event(event: NewTaskEventRecord) -> StorageTaskEventInput {
    StorageTaskEventInput::new(event.event_type, event.message).with_data(event.data)
}

pub(crate) async fn claim_next_task(
    backend: &impl StorageContext,
    request: StorageTaskClaimRequest,
) -> Result<Option<ClaimedTask>, ApiError> {
    storage_handle(backend)
        .claim_next_task(request)
        .await?
        .map(ClaimedTask::from_storage)
        .transpose()
}

pub(crate) async fn renew_task_lease(
    backend: &impl StorageContext,
    lease: StorageTaskLease,
    lease_duration: Duration,
) -> Result<bool, ApiError> {
    storage_handle(backend)
        .renew_task_lease(lease, storage_lease_duration(lease_duration)?)
        .await
        .map_err(ApiError::from)
}

#[doc(hidden)]
pub async fn recover_expired_task_leases(
    backend: &impl StorageContext,
    batch_size: usize,
) -> Result<Vec<TaskRecord>, ApiError> {
    let storage = storage_handle(backend);
    crate::tasks::history::retry_control(&storage, || async {
        storage
            .recover_expired_task_leases(batch_size)
            .await?
            .into_iter()
            .map(|task| {
                crate::observability::metrics::task_stop_acknowledged(&task);
                task_from_storage(task)
            })
            .collect()
    })
    .await
}

pub(crate) async fn append_task_event(
    backend: &impl StorageContext,
    task: &ClaimedTask,
    event: NewTaskEventRecord,
) -> Result<(), ApiError> {
    storage_handle(backend)
        .append_task_event(StorageTaskEventAppend::new(
            task.lease.clone(),
            storage_task_event(event),
        ))
        .await
        .map_err(ApiError::from)
}

pub(crate) async fn update_task_state(
    backend: &impl StorageContext,
    task: &ClaimedTask,
    change: TaskStateChange,
) -> Result<TaskRecord, ApiError> {
    storage_handle(backend)
        .update_task_state(storage_task_state_update(task, change)?)
        .await
        .map_err(ApiError::from)
        .and_then(task_from_storage)
}

pub(crate) async fn complete_task(
    backend: &impl StorageContext,
    task: &ClaimedTask,
    change: TaskStateChange,
    event: NewTaskEventRecord,
    payload: StorageTaskCompletionPayload,
) -> Result<TaskRecord, ApiError> {
    let completion = StorageTaskCompletion::new(
        storage_task_terminal_update(task, change)?,
        storage_task_event(event),
        payload,
    );
    let storage = storage_handle(backend);
    // Publication-bound completion must retain the original supervised task.
    // Unowned terminal reconciliation keeps its existing deadline exemption.
    let scope = if storage
        .current_execution_scope()
        .history_read_override()
        .is_some()
    {
        StorageExecutionScope::default()
    } else {
        StorageExecutionScope::default().with_task_execution(None)
    };
    crate::storage::with_storage_execution_scope(backend, scope, storage.complete_task(completion))
        .await
        .map_err(ApiError::from)
        .and_then(|task| {
            crate::observability::metrics::task_stop_acknowledged(&task);
            task_from_storage(task)
        })
}

pub(crate) async fn acknowledge_task_stop(
    backend: &impl StorageContext,
    task: &ClaimedTask,
) -> Result<TaskRecord, ApiError> {
    let finished = storage_handle(backend)
        .acknowledge_task_stop(task.lease.clone())
        .await?;
    crate::observability::metrics::task_stop_acknowledged(&finished);
    let duration = finished
        .started_at()
        .zip(finished.finished_at())
        .and_then(|(start, end)| (end - start).to_std().ok());
    crate::observability::metrics::task_completed(
        finished.kind().as_str(),
        finished.status().as_str(),
        duration,
    );
    task_from_storage(finished)
}

pub(crate) async fn fail_task(
    backend: &impl StorageContext,
    task: &ClaimedTask,
    summary: impl Into<String>,
    event: NewTaskEventRecord,
) -> Result<TaskRecord, ApiError> {
    let summary = summary.into();
    storage_handle(backend)
        .fail_task(StorageTaskFailure::new(
            task.lease.clone(),
            summary,
            storage_task_event(event),
        ))
        .await
        .map_err(ApiError::from)
        .and_then(|task| {
            crate::observability::metrics::task_stop_acknowledged(&task);
            task_from_storage(task)
        })
}

pub(crate) async fn purge_expired_export_outputs(
    backend: &impl StorageContext,
) -> Result<usize, ApiError> {
    storage_handle(backend)
        .purge_expired_export_outputs()
        .await
        .map_err(ApiError::from)
}

pub(crate) async fn purge_expired_backup_outputs(
    backend: &impl StorageContext,
) -> Result<usize, ApiError> {
    storage_handle(backend)
        .purge_expired_backup_outputs()
        .await
        .map_err(ApiError::from)
}

#[doc(hidden)]
pub async fn execute_computed_field_rebuild(
    backend: &impl StorageContext,
    task: &ClaimedTask,
) -> Result<TaskRecord, ApiError> {
    storage_handle(backend)
        .execute_computed_field_rebuild(task.lease.clone())
        .await
        .map_err(ApiError::from)
        .and_then(task_from_storage)
}

impl TaskSubmission {
    pub(crate) fn approval(
        mut self,
        approval: Option<hubuum_storage_core::StorageCredentialUse>,
    ) -> Self {
        self.approval = approval;
        self
    }

    pub(crate) fn new(
        kind: TaskKind,
        submitted_by: PrincipalID,
        payload: serde_json::Value,
        total_items: i32,
    ) -> Self {
        Self {
            approval: None,
            receipt_binding: None,
            remote_invocation: None,
            kind,
            submitted_by,
            payload,
            total_items,
            idempotency_key: None,
            request_hash: None,
            scope_snapshot: StorageTaskScopeSnapshot::unscoped(),
        }
    }

    pub(crate) fn receipt_binding(mut self, binding: Option<TaskReceiptBinding>) -> Self {
        self.receipt_binding = binding;
        self
    }

    pub(crate) fn remote_invocation(mut self, invocation: StorageTaskRemoteInvocation) -> Self {
        self.remote_invocation = Some(invocation);
        self
    }

    pub(crate) fn idempotency_key(mut self, idempotency_key: Option<IdempotencyKey>) -> Self {
        self.idempotency_key = idempotency_key;
        self
    }

    pub(crate) fn request_hash(mut self, request_hash: Option<String>) -> Self {
        self.request_hash = request_hash;
        self
    }

    pub(crate) fn scope_snapshot(mut self, scope_snapshot: StorageTaskScopeSnapshot) -> Self {
        self.scope_snapshot = scope_snapshot;
        self
    }
}

pub(crate) fn task_scope_snapshot(
    token_id: Option<TokenID>,
    scopes: Option<&TokenScope>,
) -> StorageTaskScopeSnapshot {
    StorageTaskScopeSnapshot::new(
        token_id,
        scopes.is_some(),
        scopes
            .map(TokenScope::snapshot_json)
            .unwrap_or_else(|| serde_json::json!([])),
    )
}

async fn submit_task(
    backend: &impl StorageContext,
    submission: TaskSubmission,
    archive: Option<(HistoryArchiveTaskReview, &HistoryArchiveExecutionPermit)>,
) -> Result<
    (
        StorageTaskSubmissionOutcome,
        Vec<HistoryArchiveRetrievalAttempt>,
    ),
    ApiError,
> {
    let approval_actor = submission
        .approval
        .as_ref()
        .map(|approval| approval.claim().actor_id().id());
    let task_kind = task_kind_to_storage(submission.kind);
    let span = info_span!(
        "task.admission",
        otel.kind = "producer",
        task.kind = task_kind.as_str(),
        task.outcome = field::Empty,
    );
    let metadata = super::task_discovery::capture(task_kind, &submission.payload)?;
    let request = StorageTaskCreateRequest::builder(
        task_kind,
        submission.submitted_by,
        submission.payload,
        submission.total_items,
    )
    .metadata(Some(metadata))
    .idempotency_key(submission.idempotency_key)
    .request_hash(submission.request_hash)
    .receipt_binding(submission.receipt_binding)
    .remote_invocation(submission.remote_invocation)
    .scope_snapshot(submission.scope_snapshot)
    .trace_link(telemetry::trace_link_from_span(&span))
    .try_build()?
    .with_approval(submission.approval);
    async move {
        let storage = storage_handle(backend);
        let result = match archive {
            Some((review, permit)) => storage
                .admit_history_archive_task(review.into_admission(request)?, permit)
                .await
                .map(|outcome| outcome.into_parts()),
            None => storage
                .create_task(request)
                .await
                .map(|task| (task, Vec::new())),
        }
        .map_err(ApiError::from);
        if let Some(actor_id) = approval_actor {
            match &result {
                Ok(_) => tracing::info!(message = "Credential-approved import admitted", actor_id,),
                Err(error) => tracing::warn!(
                    message = "Credential-approved import admission rejected",
                    actor_id,
                    reason = error.class()
                ),
            }
        }
        tracing::Span::current().record(
            "task.outcome",
            if result.is_ok() {
                "accepted"
            } else {
                "rejected"
            },
        );
        result
    }
    .instrument(span)
    .await
}

pub(crate) async fn find_task(
    backend: &impl StorageContext,
    task_id: TaskID,
) -> Result<TaskRecord, ApiError> {
    let (task, _) = storage_handle(backend)
        .get_task_access(task_id)
        .await?
        .into_parts();
    task_from_storage(task)
}

pub(crate) async fn load_authorized_task<S>(
    backend: &impl AuthorizationContext,
    requestor: &S,
    task_id: TaskID,
    scopes: Option<&TokenScope>,
) -> Result<TaskRecord, ApiError>
where
    S: AuthzSubject + ?Sized,
{
    load_authorized_task_of_kind(backend, requestor, task_id, None, "Task", false, scopes).await
}

/// Authorize the exact task captured by duplicate resolution. Looking up its
/// integer ID again could cross a concurrent purge and later ID reuse.
async fn authorize_submission_task<S: AuthzSubject + ?Sized>(
    backend: &impl AuthorizationContext,
    requestor: &S,
    stored: StorageTask,
    scoped: bool,
) -> Result<TaskRecord, ApiError> {
    authorize_task_record(
        backend,
        requestor,
        task_from_storage(stored)?,
        None,
        "Task",
        false,
        scoped,
    )
    .await
}

pub(crate) async fn load_authorized_import<S>(
    backend: &impl AuthorizationContext,
    requestor: &S,
    task_id: TaskID,
    scopes: Option<&TokenScope>,
) -> Result<TaskRecord, ApiError>
where
    S: AuthzSubject + ?Sized,
{
    load_authorized_task_of_kind(
        backend,
        requestor,
        task_id,
        Some(TaskKind::Import),
        "Import task",
        true,
        scopes,
    )
    .await
}

pub(crate) async fn load_authorized_export<S>(
    backend: &impl AuthorizationContext,
    requestor: &S,
    task_id: TaskID,
    scopes: Option<&TokenScope>,
) -> Result<TaskRecord, ApiError>
where
    S: AuthzSubject + ?Sized,
{
    load_authorized_task_of_kind(
        backend,
        requestor,
        task_id,
        Some(TaskKind::Export),
        "Export task",
        true,
        scopes,
    )
    .await
}

pub(crate) async fn load_authorized_backup<S>(
    backend: &impl AuthorizationContext,
    requestor: &S,
    task_id: TaskID,
    scopes: Option<&TokenScope>,
) -> Result<TaskRecord, ApiError>
where
    S: AuthzSubject + ?Sized,
{
    load_authorized_task_of_kind(
        backend,
        requestor,
        task_id,
        Some(TaskKind::Backup),
        "Backup task",
        true,
        scopes,
    )
    .await
}

async fn load_authorized_task_of_kind<S>(
    backend: &impl AuthorizationContext,
    requestor: &S,
    task_id: TaskID,
    required_kind: Option<TaskKind>,
    label: &str,
    hide_external_denial: bool,
    scopes: Option<&TokenScope>,
) -> Result<TaskRecord, ApiError>
where
    S: AuthzSubject + ?Sized,
{
    let (stored, submitter_owner_group_id) = storage_handle(backend)
        .get_task_access(task_id)
        .await?
        .into_parts();
    let task = task_from_storage(stored)?;
    if required_kind.is_some_and(|kind| task.kind != kind.as_str()) {
        return Err(ApiError::NotFound(format!(
            "{label} {} not found",
            task_id.id()
        )));
    }

    authorize_task_record(
        backend,
        requestor,
        task,
        submitter_owner_group_id,
        label,
        hide_external_denial,
        scopes.is_some(),
    )
    .await
}

async fn authorize_task_record<S: AuthzSubject + ?Sized>(
    backend: &impl AuthorizationContext,
    requestor: &S,
    task: TaskRecord,
    submitter_owner_group_id: Option<GroupId>,
    label: &str,
    hide_external_denial: bool,
    scoped: bool,
) -> Result<TaskRecord, ApiError> {
    let is_schema_validation = task.kind == TaskKind::SchemaValidation.as_str();
    if scoped && (is_schema_validation || task.submitted_by != Some(requestor.principal_id())) {
        return Err(ApiError::NotFound(format!("{label} not found")));
    }
    let principal = PrincipalRef::load(backend, requestor).await?;
    let authorization_mode = backend.authorization_mode();
    if is_schema_validation {
        let is_admin = match &authorization_mode {
            AuthorizationMode::LocalStorage => requestor.is_admin(backend).await?,
            AuthorizationMode::Delegated(permission_backend) => {
                permission_backend.is_admin(&principal).await?
            }
        };
        if !is_admin {
            return Err(ApiError::NotFound(format!("{label} not found")));
        }
    }
    let local = matches!(authorization_mode, AuthorizationMode::LocalStorage);
    let allowed = match authorization_mode {
        AuthorizationMode::LocalStorage => {
            let (identity, _) = storage_handle(backend)
                .get_authentication_identity(requestor.validated_principal_id()?)
                .await?
                .into_parts();
            task.submitted_by == Some(principal.user_id)
                || (!scoped && requestor.is_admin(backend).await?)
                || (identity.is_human()
                    && submitter_owner_group_id
                        .is_some_and(|group_id| principal.group_ids.contains(&group_id.id())))
        }
        AuthorizationMode::Delegated(permission_backend) => {
            permission_backend
                .authorize_task(&principal, &task_resource(&task))
                .await?
                == PermissionDecision::Allow
        }
    };
    if allowed {
        Ok(task)
    } else if local || hide_external_denial {
        Err(ApiError::NotFound(format!("{label} not found")))
    } else {
        Err(ApiError::Forbidden("Permission denied".to_string()))
    }
}

pub(crate) struct TaskListFilters {
    pub(crate) search: StorageTaskSearch,
    pub(crate) submitted_by: Option<i32>,
}

impl TaskListFilters {
    pub(crate) async fn visible_page(
        &self,
        context: &AppContext,
        requestor: &Authenticated,
        params: &QueryOptions,
    ) -> Result<(Vec<TaskRecord>, i64), ApiError> {
        let search_params = prepare_db_pagination::<TaskRecord>(params)?;
        let backend = context.permission_backend();
        let principal = PrincipalRef::load(context, &requestor.principal).await?;
        // A scoped token never inherits an administrator's task-wide visibility.
        let is_admin = requestor.scopes().is_none() && backend.is_admin(&principal).await?;
        let excluded_kind = (!is_admin).then_some(TaskKind::SchemaValidation);
        let submitted_by_filter = if is_admin {
            self.submitted_by
        } else if requestor.scopes().is_some() || backend.supports_storage_visibility_filtering() {
            Some(requestor.principal.id().id())
        } else {
            None
        };
        // Filtering on retained import details reveals them through matches, cursors
        // and totals. Apply the reader's scope before forming the visible page.
        let import_reader = requestor.scopes().filter(|_| {
            self.search.discovery().is_some_and(|search| {
                search.predicates().iter().any(|predicate| {
                    predicate
                        .applicable_kinds()
                        .contains(&StorageTaskKind::Import)
                })
            })
        });
        if backend.supports_storage_visibility_filtering() && import_reader.is_none() {
            list_tasks(
                context,
                submitted_by_filter,
                self.search.clone(),
                excluded_kind,
                search_params,
            )
            .await
        } else {
            let page = filter_authorized_cursor_page_from_storage(
                backend,
                params,
                |options| async {
                    list_tasks(
                        context,
                        submitted_by_filter,
                        self.search.clone(),
                        excluded_kind,
                        options,
                    )
                    .await
                    .map(|page| page.0)
                },
                |mut candidates: Vec<TaskRecord>| {
                    let principal = &principal;
                    async move {
                        if let Some(reader) = import_reader {
                            candidates.retain(|task| {
                                task.kind != TaskKind::Import.as_str()
                                    || task.require_artifact_scope(Some(reader)).is_ok()
                            });
                        }
                        if backend.supports_storage_visibility_filtering() || candidates.is_empty()
                        {
                            return Ok(candidates);
                        }
                        let resources = candidates.iter().map(task_resource).collect::<Vec<_>>();
                        let decisions = backend.authorize_tasks(principal, &resources).await?;
                        if decisions.len() != candidates.len() {
                            return Err(ApiError::InternalServerError(
                                "Permission backend returned an unexpected number of task decisions"
                                    .to_string(),
                            ));
                        }
                        Ok(candidates
                            .into_iter()
                            .zip(decisions)
                            .filter_map(|(task, decision)| {
                                (decision == PermissionDecision::Allow).then_some(task)
                            })
                            .collect())
                    }
                },
            )
            .await?;
            Ok((page.rows, page.total_count))
        }
    }

    /// Process a bounded page at a time, using the same scope and policy
    /// decisions as task discovery. Seek by ID even as reviewed rows disappear.
    pub(crate) async fn acknowledge_failures(
        mut self,
        context: &AppContext,
        requestor: &Authenticated,
        mut params: QueryOptions,
    ) -> Result<(), ApiError> {
        if self.search.acknowledged() == Some(true)
            || !self.search.statuses().is_some_and(|statuses| {
                statuses.iter().all(|status| {
                    matches!(
                        status,
                        StorageTaskStatus::Failed | StorageTaskStatus::PartiallySucceeded
                    )
                })
            })
        {
            return Err(ApiError::BadRequest(
                "Select unacknowledged failed or partially_succeeded tasks".into(),
            ));
        }
        let now = context.backend().task_review_cutoff().await?;
        if self
            .search
            .finished()
            .before()
            .is_none_or(|before| before > now)
        {
            return Err(ApiError::BadRequest(
                "Supply finished_before from X-Task-Review-Before".into(),
            ));
        }
        self.search = self.search.with_acknowledged(Some(false));
        params.set_include_total(false);
        loop {
            let (tasks, _) = self.visible_page(context, requestor, &params).await?;
            let page = finalize_page(tasks, &params)?;
            let targets = page
                .items
                .into_iter()
                // A submitter filter ignored for non-admin list reads must never
                // broaden a write beyond the requested submitter.
                .filter(|task| {
                    self.submitted_by
                        .is_none_or(|id| task.submitted_by == Some(id))
                })
                .map(|task| {
                    task.review_target.ok_or_else(|| {
                        ApiError::InternalServerError("Failure has no completion timestamp".into())
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            if !targets.is_empty() {
                context.backend().acknowledge_tasks(targets).await?;
            }
            let Some(cursor) = page.next_cursor else {
                break;
            };
            params.set_cursor(Some(cursor))?;
        }
        Ok(())
    }
}

async fn list_tasks(
    backend: &impl StorageContext,
    submitted_by: Option<i32>,
    search: StorageTaskSearch,
    excluded_kind: Option<TaskKind>,
    options: QueryOptions,
) -> Result<(Vec<TaskRecord>, i64), ApiError> {
    let (tasks, total) = storage_handle(backend)
        .list_tasks(
            StorageTaskListQuery::new(
                submitted_by.map(PrincipalId::new).transpose()?,
                None,
                None,
                options,
            )
            .excluding_kind(excluded_kind.map(task_kind_to_storage))
            .searching(search),
        )
        .await?
        .into_parts();
    Ok((
        tasks
            .into_iter()
            .map(task_from_storage)
            .collect::<Result<_, _>>()?,
        total.unwrap_or(SKIPPED_TOTAL_COUNT),
    ))
}

pub(crate) async fn list_task_events(
    backend: &impl StorageContext,
    task: &TaskRecord,
    options: QueryOptions,
) -> Result<(Vec<TaskEventResponse>, i64), ApiError> {
    let (events, total) = storage_handle(backend)
        .list_task_events(StorageTaskChildListQuery::for_target(
            task.read_target()?,
            options,
        ))
        .await?
        .into_parts();
    let records = events
        .into_iter()
        .map(task_event_from_storage)
        .collect::<Vec<_>>();
    let principal_ids = records
        .iter()
        .flat_map(|record| {
            ["/actor_principal_id", "/initiator_principal_id"].map(|path| {
                record
                    .logical_identity
                    .as_ref()
                    .and_then(|identity| identity.principal_reference(path))
            })
        })
        .flatten()
        .collect();
    let principal_names =
        crate::services::history::resolve_principal_names(backend, principal_ids).await?;
    Ok((
        records
            .into_iter()
            .map(|mut record| {
                let evidence = record.logical_identity.take();
                let mut response = TaskEventResponse::from(record);
                response.provenance =
                    principal_names.enrich(evidence.as_ref(), response.provenance);
                response
            })
            .collect(),
        total.unwrap_or(SKIPPED_TOTAL_COUNT),
    ))
}

pub(crate) async fn list_import_results(
    backend: &impl StorageContext,
    task: &TaskRecord,
    scopes: Option<&TokenScope>,
    options: QueryOptions,
) -> Result<(Vec<ImportTaskResultRecord>, i64), ApiError> {
    task.require_artifact_scope(scopes)?;
    let (results, total) = storage_handle(backend)
        .list_import_task_results(StorageTaskChildListQuery::for_target(
            task.read_target()?,
            options,
        ))
        .await?
        .into_parts();
    Ok((
        results
            .into_iter()
            .map(import_result_from_storage)
            .collect(),
        total.unwrap_or(SKIPPED_TOTAL_COUNT),
    ))
}

pub(crate) async fn list_export_output_summaries(
    backend: &impl StorageContext,
    task_ids: Vec<i32>,
) -> Result<Vec<ExportTaskOutputSummary>, ApiError> {
    Ok(storage_handle(backend)
        .list_export_output_summaries(
            task_ids
                .into_iter()
                .map(|id| TaskID::new(id).expect("validated task id must be positive"))
                .collect(),
        )
        .await?
        .into_iter()
        .map(export_summary_from_storage)
        .collect())
}

pub(crate) async fn list_backup_output_summaries(
    backend: &impl StorageContext,
    task_ids: Vec<i32>,
) -> Result<Vec<BackupTaskOutputSummary>, ApiError> {
    Ok(storage_handle(backend)
        .list_backup_output_summaries(
            task_ids
                .into_iter()
                .map(|id| TaskID::new(id).expect("validated task id must be positive"))
                .collect(),
        )
        .await?
        .into_iter()
        .map(backup_summary_from_storage)
        .collect())
}

pub(crate) async fn export_output_summary(
    backend: &impl StorageContext,
    task_id: TaskID,
) -> Result<ExportOutputLookup<ExportTaskOutputSummary>, ApiError> {
    Ok(map_export_lookup(
        storage_handle(backend)
            .get_export_output_summary(task_id)
            .await?,
        export_summary_from_storage,
    ))
}

pub(crate) async fn backup_output_summary(
    backend: &impl StorageContext,
    task_id: TaskID,
) -> Result<BackupOutputLookup<BackupTaskOutputSummary>, ApiError> {
    Ok(map_backup_lookup(
        storage_handle(backend)
            .get_backup_output_summary(task_id)
            .await?,
        backup_summary_from_storage,
    ))
}

pub(crate) async fn export_output(
    backend: &impl StorageContext,
    task: &TaskRecord,
    scopes: Option<&TokenScope>,
) -> Result<ExportOutputLookup<ExportTaskOutput>, ApiError> {
    task.require_artifact_scope(scopes)?;
    Ok(map_export_lookup(
        storage_handle(backend)
            .get_export_output(task.read_target()?)
            .await?,
        export_output_from_storage,
    ))
}

pub(crate) async fn backup_output(
    backend: &impl StorageContext,
    task: &TaskRecord,
) -> Result<BackupOutputLookup<BackupTaskOutput>, ApiError> {
    Ok(map_backup_lookup(
        storage_handle(backend)
            .get_backup_output(task.read_target()?)
            .await?,
        backup_output_from_storage,
    ))
}

pub(crate) fn task_resource(task: &TaskRecord) -> ResourceRef {
    ResourceRef::task(task.id, task.submitted_by)
}

fn task_kind_to_storage(kind: TaskKind) -> StorageTaskKind {
    match kind {
        TaskKind::Import => StorageTaskKind::Import,
        TaskKind::Export => StorageTaskKind::Export,
        TaskKind::Backup => StorageTaskKind::Backup,
        TaskKind::Reindex => StorageTaskKind::Reindex,
        TaskKind::RemoteCall => StorageTaskKind::RemoteCall,
        TaskKind::SchemaValidation => StorageTaskKind::SchemaValidation,
        TaskKind::SchemaProfiling => StorageTaskKind::SchemaProfiling,
        TaskKind::HistoryExpiry => StorageTaskKind::HistoryExpiry,
        TaskKind::ArchiveQuery => StorageTaskKind::ArchiveQuery,
    }
}

fn task_status_to_storage(status: TaskStatus) -> StorageTaskStatus {
    match status {
        TaskStatus::Queued => StorageTaskStatus::Queued,
        TaskStatus::Validating => StorageTaskStatus::Validating,
        TaskStatus::Running => StorageTaskStatus::Running,
        TaskStatus::Waiting => StorageTaskStatus::Waiting,
        TaskStatus::Succeeded => StorageTaskStatus::Succeeded,
        TaskStatus::Failed => StorageTaskStatus::Failed,
        TaskStatus::PartiallySucceeded => StorageTaskStatus::PartiallySucceeded,
        TaskStatus::Cancelled => StorageTaskStatus::Cancelled,
    }
}

pub(crate) fn task_from_storage(task: StorageTask) -> Result<TaskRecord, ApiError> {
    let kind = task_kind_from_db(task.kind().as_str())?;
    let status = TaskStatus::from_db(task.status().as_str())?;
    let scope = task.scope_snapshot();
    let progress = task.progress();
    Ok(TaskRecord {
        identity: task.identity(),
        review_target: task.review_target(),
        discovery_metadata: task.metadata().cloned(),
        discovery_state: task.discovery_state().clone(),
        discovery_authorized: true,
        control: task.control().clone(),
        checkpoint: task.checkpoint().cloned(),
        id: task.id().id(),
        kind: kind.as_str().to_string(),
        status: status.as_str().to_string(),
        submitted_by: task.submitted_by().map(|id| id.id()),
        idempotency_key: task.idempotency_key().map(str::to_string),
        request_hash: task.request_hash().map(str::to_string),
        request_payload: task.request_payload().cloned(),
        summary: task.summary().map(str::to_string),
        total_items: progress.total(),
        processed_items: progress.processed(),
        success_items: progress.succeeded(),
        failed_items: progress.failed(),
        submitted_token_id: scope.token_id().map(|id| id.id()),
        submitted_token_scoped: scope.scoped(),
        submitted_token_scopes: scope.scopes().clone(),
        request_redacted_at: task
            .request_redacted_at()
            .map(|timestamp| timestamp.naive_utc()),
        started_at: task.started_at().map(|timestamp| timestamp.naive_utc()),
        finished_at: task.finished_at().map(|timestamp| timestamp.naive_utc()),
        deleted_at: task.deleted_at().map(|timestamp| timestamp.naive_utc()),
        deleted_by: task.deleted_by().map(|id| id.id()),
        created_at: task.created_at().naive_utc(),
        updated_at: task.updated_at().naive_utc(),
        lease_expires_at: task
            .lease_expires_at()
            .map(|timestamp| timestamp.naive_utc()),
        attempt_count: task.attempt_count(),
        initiator_user_id: task.initiator_principal_id().map(|id| id.id()),
        trace_link: task.trace_link().cloned(),
    })
}

fn task_event_from_storage(event: StorageTaskEvent) -> TaskEventRecord {
    TaskEventRecord {
        logical_identity: event.logical_identity().cloned(),
        id: event.id().get(),
        task_id: event.task_id().id(),
        event_type: event.event_type().to_string(),
        message: event.message().to_string(),
        data: event.data().cloned(),
        created_at: event.created_at().naive_utc(),
        actor_user_id: event.actor_principal_id().map(|id| id.id()),
        actor_kind: event.actor_kind().to_string(),
        initiator_user_id: event.initiator_principal_id().map(|id| id.id()),
        provenance_task_id: event.provenance_task_id().map(|id| id.id()),
    }
}

fn import_result_from_storage(result: StorageImportTaskResult) -> ImportTaskResultRecord {
    ImportTaskResultRecord {
        id: result.id().id(),
        task_id: result.task_id().id(),
        item_ref: result.item_ref().map(str::to_string),
        entity_kind: result.entity_kind().to_string(),
        action: result.action().to_string(),
        identifier: result.identifier().map(str::to_string),
        outcome: result.outcome().to_string(),
        error: result.error().map(str::to_string),
        details: result.details().cloned(),
        created_at: result.created_at().naive_utc(),
    }
}

fn export_summary_from_storage(output: StorageExportOutputSummary) -> ExportTaskOutputSummary {
    let durations = output.durations();
    ExportTaskOutputSummary {
        task_id: output.task_id().id(),
        template_name: output.template_name().map(str::to_string),
        content_type: output.content_type().to_string(),
        warning_count: output.warning_count(),
        truncated: output.truncated(),
        output_expires_at: output.output_expires_at().naive_utc(),
        total_duration_ms: durations.total_ms(),
        query_duration_ms: durations.query_ms(),
        hydration_duration_ms: durations.hydration_ms(),
        render_duration_ms: durations.render_ms(),
    }
}

fn backup_summary_from_storage(output: StorageBackupOutputSummary) -> BackupTaskOutputSummary {
    BackupTaskOutputSummary {
        task_id: output.task_id().id(),
        byte_size: output.byte_size(),
        sha256: output.sha256().to_string(),
        output_expires_at: output.output_expires_at().naive_utc(),
    }
}

fn export_output_from_storage(output: StorageExportOutput) -> ExportTaskOutput {
    ExportTaskOutput {
        artifact_reference: output.artifact_reference().cloned(),
        content_type: output.content_type().to_string(),
        json_output: output.json_output().cloned(),
        text_output: output.text_output().map(str::to_string),
        meta_json: output.metadata().clone(),
        warnings_json: output.warnings().clone(),
        truncated: output.truncated(),
    }
}

fn backup_output_from_storage(output: StorageBackupOutput) -> BackupTaskOutput {
    BackupTaskOutput {
        artifact_reference: output.artifact_reference().cloned(),
        byte_size: output.byte_size(),
        document: output.document().map(<[u8]>::to_vec),
        sha256: output.sha256().to_string(),
    }
}

fn map_export_lookup<T, U>(
    lookup: StorageTaskOutputLookup<T>,
    map: impl FnOnce(T) -> U,
) -> ExportOutputLookup<U> {
    match lookup {
        StorageTaskOutputLookup::Available(value) => ExportOutputLookup::Available(map(value)),
        StorageTaskOutputLookup::Expired { expires_at } => ExportOutputLookup::Expired {
            expires_at: expires_at.naive_utc(),
        },
        StorageTaskOutputLookup::Missing => ExportOutputLookup::Missing,
    }
}

fn map_backup_lookup<T, U>(
    lookup: StorageTaskOutputLookup<T>,
    map: impl FnOnce(T) -> U,
) -> BackupOutputLookup<U> {
    match lookup {
        StorageTaskOutputLookup::Available(value) => BackupOutputLookup::Available(map(value)),
        StorageTaskOutputLookup::Expired { expires_at } => BackupOutputLookup::Expired {
            expires_at: expires_at.naive_utc(),
        },
        StorageTaskOutputLookup::Missing => BackupOutputLookup::Missing,
    }
}

/// Resume schema validation in bounded adapter-owned batches under the existing lease.
pub async fn execute_schema_validation(
    backend: &impl StorageContext,
    task: &ClaimedTask,
) -> Result<crate::models::TaskStatus, ApiError> {
    use hubuum_storage_core::{
        SchemaEvolutionStorage, StorageSchemaBatchLimits, StorageSchemaWorkStatus,
    };
    let limits =
        StorageSchemaBatchLimits::for_schema_limits(storage_handle(backend).schema_limits());
    let mut previous = storage_handle(backend)
        .get_schema_work(task.lease.task_id())
        .await?;
    let status = loop {
        let work = storage_handle(backend)
            .process_schema_work(task.lease.clone(), limits)
            .await?;
        crate::observability::metrics::schema_work_progress(&previous, &work);
        previous = work.clone();
        match work.status() {
            StorageSchemaWorkStatus::Running => tokio::task::yield_now().await,
            StorageSchemaWorkStatus::Complete => break TaskStatus::Succeeded,
            StorageSchemaWorkStatus::Failed => break TaskStatus::Failed,
            StorageSchemaWorkStatus::Cancelled | StorageSchemaWorkStatus::Superseded => {
                break TaskStatus::Cancelled;
            }
        }
    };
    // The adapter commits the checkpoint and terminal task together. Observe the
    // persisted result here so every backend records the same completion metrics.
    let (finished, _) = storage_handle(backend)
        .get_task_access(task.lease.task_id())
        .await?
        .into_parts();
    let execution = finished
        .started_at()
        .zip(finished.finished_at())
        .and_then(|(started, ended)| ended.signed_duration_since(started).to_std().ok());
    crate::observability::metrics::task_completed(
        finished.kind().as_str(),
        finished.status().as_str(),
        execution,
    );
    Ok(status)
}

/// Authorize a cancellation independently from task visibility. Scoped tokens
/// may withdraw only work submitted with that exact token; they gain no owner-
/// group or administrator authority over another credential's work.
pub(crate) async fn cancel_task(
    backend: &AppContext,
    requestor: &Authenticated,
    task_id: TaskID,
    expected: ExpectedTaskIdentity,
    request: crate::models::TaskCancelRequest,
    event: hubuum_events_core::EventContext,
) -> Result<TaskRecord, ApiError> {
    use crate::models::Permissions;
    use crate::traits::{SelfAccessors, UserPermissions};

    use hubuum_storage_core::{SchemaEvolutionStorage, StorageTaskCancellationRequest};

    let (stored, owner_group) = storage_handle(backend)
        .get_task_access(task_id)
        .await?
        .into_parts();
    let principal = PrincipalRef::load(backend, &requestor.principal).await?;
    let is_admin = requestor.scopes().is_none() && backend.is_admin(&requestor.principal).await?;
    let is_owner = stored
        .submitted_by()
        .is_some_and(|id| id.id() == principal.user_id);
    let internal = matches!(
        stored.kind(),
        StorageTaskKind::Reindex
            | StorageTaskKind::SchemaValidation
            | StorageTaskKind::HistoryExpiry
    );
    if requestor.scopes().is_some()
        && (!is_owner || stored.scope_snapshot().token_id() != Some(requestor.token_meta.id()))
    {
        if !is_owner {
            return Err(ApiError::NotFound("Task not found".into()));
        }
        return Err(ApiError::Forbidden(
            "A scoped token may cancel only tasks submitted with that token".into(),
        ));
    }
    let allowed = match backend.authorization_mode() {
        AuthorizationMode::LocalStorage => {
            let (identity, _) = storage_handle(backend)
                .get_authentication_identity(requestor.principal.id())
                .await?
                .into_parts();
            is_admin
                || is_owner
                || (requestor.scopes().is_none()
                    && identity.is_human()
                    && owner_group.is_some_and(|id| principal.group_ids.contains(&id.id())))
        }
        AuthorizationMode::Delegated(policy) => {
            policy
                .authorize_task_cancellation(
                    &principal,
                    &ResourceRef::task(task_id.id(), stored.submitted_by().map(|id| id.id())),
                )
                .await?
                == PermissionDecision::Allow
        }
    };
    if !allowed {
        return Err(ApiError::NotFound("Task not found".into()));
    }
    if internal && !is_admin {
        return Err(ApiError::Forbidden(
            "Reindex and schema work cancellation requires an unscoped administrator".into(),
        ));
    }
    if stored.kind() == StorageTaskKind::SchemaValidation {
        let work = storage_handle(backend).get_schema_work(task_id).await?;
        let class = work.target().class_id().instance(backend).await?;
        crate::can!(
            backend,
            &requestor.principal,
            requestor.scopes(),
            [Permissions::UpdateClass],
            class
        );
    }
    expected.check(stored.identity())?;
    let outcome = storage_handle(backend)
        .request_task_cancellation(
            StorageTaskCancellationRequest::new(&stored, event)
                .reason(request.reason())
                .expected_status(request.expected_status().map(task_status_to_storage)),
        )
        .await?;
    crate::observability::metrics::task_cancellation_requested(&outcome);
    let task = find_task(backend, outcome.task().id()).await?;
    expected.check(task.identity)?;
    Ok(task)
}

#[cfg(test)]
mod lease_recovery_publication_tests {
    use super::*;
    use hubuum_storage_core::{DeletionControlStorage, HistoryLifecycleStorage};

    #[actix_web::test]
    async fn lease_recovery_admits_and_retires_its_online_publication() {
        let raw = crate::storage::StorageHandle::memory();
        let registration = raw.register_history_runtime(None).await.unwrap();
        let storage = raw.clone().with_runtime_owner(registration.owner());
        let recovered = recover_expired_task_leases(&storage, 100).await;
        raw.unregister_runtime(registration).await.unwrap();
        assert!(recovered.unwrap().is_empty());
    }
}
