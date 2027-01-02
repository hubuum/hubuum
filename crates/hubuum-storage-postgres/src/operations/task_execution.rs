//! PostgreSQL-owned task worker state machine.
use hubuum_storage_core::artifacts::VerifiedArtifact;
use hubuum_storage_core::{
    HistoryArchiveReadyResult, HistoryArchiveRetrievalAccess, HistoryArchiveRetrievalPoll,
    HistoryArchiveTaskResultPublication,
};
use hubuum_storage_core::{StorageBackupTaskContent, TaskOutputMetadata};

use std::ops::ControlFlow;
use std::time::Duration;

use chrono::{DateTime, NaiveDateTime, Utc};
use diesel::dsl::sql;
use diesel::prelude::{BoolExpressionMethods, ExpressionMethods, OptionalExtension, QueryDsl};
use diesel::result::Error as DieselError;
use diesel::sql_types::{
    Array, BigInt, Bool, Integer, Jsonb, Nullable, Text, Timestamp, Uuid as SqlUuid,
};
use diesel::{Insertable, QueryableByName, SelectableHelper};
use diesel_async::RunQueryDsl;
use hubuum_domain::{PrincipalId, TaskId};
use hubuum_events_core::{
    Action, AuditDocument, EntityType, MutationProvenance, NewEvent, TraceLink,
};
use hubuum_storage_core::{
    ApplicationFence, StorageBackupTaskArtifact, StorageExportTaskArtifact,
    StorageRemoteCallTaskArtifact, StorageSchemaProfileArtifact, StorageTask,
    StorageTaskActiveUpdate, StorageTaskClaim, StorageTaskClaimRequest, StorageTaskClaimToken,
    StorageTaskCompletion, StorageTaskCompletionPayload, StorageTaskEventAppend,
    StorageTaskEventInput, StorageTaskFailure, StorageTaskKind, StorageTaskLease,
    StorageTaskLeaseDuration, StorageTaskOutputLookup, StorageTaskResultCounts, StorageTaskStatus,
    StorageTaskTerminalUpdate, TaskReceiptActivation,
};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::operations::event_record::{append_event, append_task_claim_event};
use crate::{PostgresConnection, PostgresRuntime, PostgresStorageError};

use super::database_now;
use super::schema_evolution::mark_schema_work_failed_on;
use super::task_control::WAITING_ARCHIVE;
use super::task_retention::{self, LockedSettlement};
use super::task_rows::TaskRow;

const DATABASE_UTC_NOW_SQL: &str = "clock_timestamp() AT TIME ZONE 'UTC'";
const DATABASE_UTC_LEASE_EXPIRY_SQL_PREFIX: &str = "((clock_timestamp() AT TIME ZONE 'UTC') + (";
const DATABASE_LEASE_EXPIRY_SQL_SUFFIX: &str = " * INTERVAL '1 millisecond'))";
const LEASE_EXPIRED_MESSAGE: &str =
    "Task worker lease expired; task failed without automatic replay";

#[derive(Clone, Copy)]
pub(super) struct ClaimedTask {
    pub(super) id: i32,
    pub(super) token: Uuid,
    execution_fence: Option<ApplicationFence>,
}

pub(super) async fn persist_remote_dispatch(
    connection: &mut PostgresConnection,
    task_id: i32,
    target: hubuum_storage_core::StorageRemoteCallArtifactTarget,
) -> Result<(), PostgresStorageError> {
    let artifact = StorageRemoteCallTaskArtifact::new(
        target,
        hubuum_storage_core::StorageRemoteCallArtifactResponse::new(None, None, None),
        hubuum_storage_core::StorageRemoteCallArtifactOutcome::new(
            0,
            false,
            Some("Remote dispatch admitted; outcome is not yet known".to_string()),
        ),
    );
    upsert_remote_call_result(connection, remote_call_artifact(task_id, artifact)).await?;
    diesel::update(
        crate::schema::remote_call_results::table
            .filter(crate::schema::remote_call_results::task_id.eq(task_id)),
    )
    .set(crate::schema::remote_call_results::side_effect_state.eq("possibly_sent"))
    .execute(connection)
    .await?;
    Ok(())
}

#[derive(Clone)]
struct TaskStateUpdate {
    status: StorageTaskStatus,
    summary: Option<String>,
    counts: StorageTaskResultCounts,
    started_at: Option<NaiveDateTime>,
}

#[derive(Insertable)]
#[diesel(table_name = crate::schema::export_task_outputs)]
struct NewExportOutputRow {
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
}

#[derive(Insertable)]
#[diesel(table_name = crate::schema::backup_task_outputs)]
struct NewBackupOutputRow {
    artifact_reference: Option<Value>,
    task_id: i32,
    document: Vec<u8>,
    byte_size: i64,
    sha256: String,
    output_expires_at: NaiveDateTime,
}

#[derive(Insertable)]
#[diesel(table_name = crate::schema::remote_call_results)]
struct NewRemoteCallResultRow {
    task_id: i32,
    target_id: Option<i32>,
    subject_type: String,
    subject_id: i32,
    method: String,
    rendered_url: String,
    response_status: Option<i32>,
    response_headers: Option<Value>,
    response_body_preview: Option<String>,
    duration_ms: i32,
    success: bool,
    error: Option<String>,
}

#[derive(QueryableByName)]
struct DatabaseTimeRow {
    #[diesel(sql_type = Timestamp)]
    now: NaiveDateTime,
}

pub async fn claim_next_task(
    runtime: &PostgresRuntime,
    request: StorageTaskClaimRequest,
) -> Result<Option<StorageTaskClaim>, PostgresStorageError> {
    let lease_milliseconds = validate_lease_duration(request.lease_duration())?;
    // Finish a lease-only transaction before retrying with the stronger
    // coordinator. Never upgrade while holding capacity or a task row.
    let claim = match try_lease(runtime, request, lease_milliseconds).await? {
        ControlFlow::Break(result) => result,
        ControlFlow::Continue(()) => {
            runtime
                .with_transaction(async move |connection| {
                    super::task_retention::lock_on(connection).await?;
                    let Some(poll_at) = lock_claim_capacity(connection).await? else {
                        return Ok(None);
                    };
                    // Maintenance may have started while capacity was busy.
                    // Recheck before a wake can settle a stopped task.
                    if !maintenance_is_normal(connection).await? {
                        return Ok(None);
                    }
                    if request.kinds().contains(StorageTaskKind::ArchiveQuery) {
                        super::task_control::resume_due_archive_wait(connection, poll_at).await?;
                    }
                    schedule_and_lease(connection, request, lease_milliseconds, None)
                        .await?
                        .break_value()
                        .ok_or_else(|| {
                            PostgresStorageError::database(
                                "Unexpected archive retry under the full coordinator",
                            )
                        })
                })
                .await?
        }
    };

    if let Some(claim) = &claim {
        let task = claim.task();
        tracing::info!(
            message = "Task claimed for validation",
            backend = "postgresql",
            task_id = task.id().id(),
            task_kind = task.kind().as_str(),
            previous_status = StorageTaskStatus::Queued.as_str(),
            status = task.status().as_str(),
            submitted_by = ?task.submitted_by().map(PrincipalId::id),
            total_items = task.progress().total(),
        );
    }
    Ok(claim)
}

/// A normal poll can only lease a queued row. Resuming a due wait can
/// instead terminalize a task and change its receipt. History workers
/// also restore continuations, so they always use the full coordinator.
async fn try_lease(
    runtime: &PostgresRuntime,
    request: StorageTaskClaimRequest,
    lease_milliseconds: i64,
) -> Result<ControlFlow<Option<StorageTaskClaim>>, PostgresStorageError> {
    if request.kinds().contains(StorageTaskKind::HistoryExpiry) {
        return Ok(ControlFlow::Continue(()));
    }
    runtime
        .with_transaction(async move |connection| {
            super::task_retention::lock_claim_on(connection).await?;
            let Some(poll_at) = lock_claim_capacity(connection).await? else {
                return Ok(ControlFlow::Break(None));
            };
            let archive_cutoff = request
                .kinds()
                .contains(StorageTaskKind::ArchiveQuery)
                .then(|| poll_at - HistoryArchiveRetrievalPoll::RECHECK_INTERVAL);
            schedule_and_lease(connection, request, lease_milliseconds, archive_cutoff).await
        })
        .await
}

async fn schedule_and_lease(
    connection: &mut PostgresConnection,
    request: StorageTaskClaimRequest,
    lease_milliseconds: i64,
    archive_cutoff: Option<NaiveDateTime>,
) -> Result<ControlFlow<Option<StorageTaskClaim>>, PostgresStorageError> {
    let worker = Uuid::parse_str(&request.worker().as_string()).expect("typed worker identity");
    let supported: Vec<_> = request
        .kinds()
        .iter()
        .map(StorageTaskKind::as_str)
        .collect();
    // Older workers leave this unset. Each poll advertises the destination
    // opened by this process, including an empty value for hot-only workers.
    if request.kinds().contains(StorageTaskKind::HistoryExpiry) {
        if let Some(destination) = request.warm_archive_destination() {
            super::task_control::resume_due_warm_wait(connection, destination).await?;
        }
        diesel::sql_query(
            "SELECT set_config('hubuum.history_warm_archive_destination',$1,true),
                set_config('hubuum.history_warm_migration_source',$2,true)",
        )
        .bind::<Text, _>(
            request
                .warm_archive_destination()
                .map(String::from)
                .unwrap_or_default(),
        )
        .bind::<Text, _>(
            request
                .warm_migration_source()
                .map(String::from)
                .unwrap_or_default(),
        )
        .execute(connection)
        .await?;
    }
    #[derive(QueryableByName)]
    struct Selection {
        #[diesel(sql_type = Bool)]
        resume_archive: bool,
        #[diesel(sql_type = Nullable<Integer>)]
        scheduled_id: Option<i32>,
        #[diesel(embed)]
        task: Option<TaskRow>,
    }

    let claim_token = Uuid::new_v4();
    // Use a fresh statement after the capacity wait. A due archive might
    // settle a receipt, so a lease-only transaction must finish without
    // invoking the scheduler and retry under the full coordinator.
    // Materialize its decision once, including registration on an idle
    // queue. A NULL cutoff means there is no archive wait to check.
    let selection = diesel::sql_query(format!(
        "WITH poll AS MATERIALIZED (
             SELECT state='normal' AS normal,
                    $5::timestamp IS NOT NULL AND EXISTS (
                        SELECT FROM public.tasks WHERE {WAITING_ARCHIVE}
                        AND archive_wait_started_at <= $5
                    ) AS due
             FROM public.system_maintenance WHERE id=1
         ), candidate AS MATERIALIZED (
             SELECT normal AND due AS resume_archive,
                    CASE WHEN normal AND NOT due THEN public.hubuum_schedule_task($1,$2,$3) END AS scheduled_id
             FROM poll
         ), leased AS (
             UPDATE public.tasks AS task SET status='validating',
                 started_at=coalesce(task.started_at,statement_timestamp() AT TIME ZONE 'UTC'),
                 lease_token=$4,
                 lease_expires_at=(clock_timestamp() AT TIME ZONE 'UTC')+$3*interval '1 millisecond',
                 attempt_count=task.attempt_count+1, updated_at=statement_timestamp() AT TIME ZONE 'UTC'
             FROM candidate WHERE task.id=candidate.scheduled_id RETURNING task.*,
                 task.logical_identity #>> '{{subject,identity,identity}}' AS stable_identity
         )
         SELECT candidate.resume_archive, candidate.scheduled_id, leased.*
         FROM candidate LEFT JOIN leased ON true"
    ))
    .bind::<SqlUuid, _>(worker)
    .bind::<Array<Text>, _>(supported)
    .bind::<BigInt, _>(lease_milliseconds)
    .bind::<SqlUuid, _>(claim_token)
    .bind::<Nullable<Timestamp>, _>(archive_cutoff)
    .get_result::<Selection>(connection)
    .await?;
    // A failed projection of a scheduled row must not commit as an idle poll.
    let row = match (
        selection.resume_archive,
        selection.scheduled_id,
        selection.task,
    ) {
        (true, None, None) => return Ok(ControlFlow::Continue(())),
        (false, None, None) => return Ok(ControlFlow::Break(None)),
        (false, Some(id), Some(task)) if task.id == id => task,
        _ => {
            return Err(PostgresStorageError::database(
                "Inconsistent scheduled task lease",
            ));
        }
    };
    let claim = finish_task_claim(connection, row, claim_token).await?;
    Ok(ControlFlow::Break(Some(claim)))
}

async fn finish_task_claim(
    connection: &mut PostgresConnection,
    row: TaskRow,
    claim_token: Uuid,
) -> Result<StorageTaskClaim, PostgresStorageError> {
    let (row, retired) = if stored_task_kind(&row)? == StorageTaskKind::HistoryExpiry {
        // Reader validation shares the claim transaction. Corrupt or
        // unsupported continuation cannot become a failed task whose
        // terminal cleanup would discard the original checkpoint.
        super::history_expiry_task::claim_continuation(connection, row, claim_token).await?
    } else {
        (row, None)
    };
    let event = task_lifecycle_event(
        &row,
        StorageTaskEventInput::new(
            StorageTaskStatus::Validating.as_str(),
            "Task claimed for validation",
        ),
        &worker_provenance(&row)?,
    )?;
    let material = append_task_claim_event(connection, &event, claim_token).await?;
    let fence = decode_claim_fence(material)?;
    // A malformed projection must roll back the scheduler turn, event,
    // fence and lease together. No worker can renew a rejected claim.
    let token = row.lease_token.ok_or_else(|| {
        PostgresStorageError::database("Claimed task did not include a backend claim token")
    })?;
    let task = row.into_storage()?;
    let lease = StorageTaskLease::new(task.id(), StorageTaskClaimToken::new(token.to_string()))
        .with_execution_fence(fence);
    let lease = match retired {
        Some(source) => lease.with_retired_warm_source(source),
        None => lease,
    };
    crate::validate_persisted("task claim", StorageTaskClaim::try_new(task, lease))
}

/// Integration fixtures can claim one exact task without a scheduler event.
#[cfg(feature = "integration-test-support")]
pub(crate) async fn record_task_execution_claim(
    connection: &mut PostgresConnection,
    task_id: i32,
    token: Uuid,
) -> Result<ApplicationFence, PostgresStorageError> {
    let material = diesel::select(super::event_record::persist_task_claim(task_id, token))
        .get_result::<Value>(connection)
        .await?;
    decode_claim_fence(material)
}

fn decode_claim_fence(material: Value) -> Result<ApplicationFence, PostgresStorageError> {
    let incarnation = serde_json::from_value(material["incarnation"].clone())
        .map_err(|_| PostgresStorageError::database("Invalid task claim incarnation"))?;
    let revision = material["revision"]
        .as_i64()
        .ok_or_else(|| PostgresStorageError::database("Invalid task claim generation"))?;
    Ok(ApplicationFence::new(incarnation, revision)?)
}

pub async fn renew_task_lease(
    runtime: &PostgresRuntime,
    lease: StorageTaskLease,
    lease_duration: StorageTaskLeaseDuration,
) -> Result<bool, PostgresStorageError> {
    let claimed = claimed_task(&lease)?;
    let lease_milliseconds = validate_lease_duration(lease_duration)?;
    let updated = runtime
        .with_task_lease_connection(async move |connection| {
            crate::reach_fault_point(
                crate::PostgresFaultPoint::TaskLeaseBeforeRenewal,
                Some(connection),
            )
            .await?;
            use crate::schema::tasks::dsl as tasks;
            Ok::<_, PostgresStorageError>(
                diesel::update(
                    tasks::tasks
                        .filter(tasks::id.eq(claimed.id))
                        .filter(tasks::lease_token.eq(Some(claimed.token)))
                        .filter(
                            tasks::lease_expires_at
                                .gt(sql::<Nullable<Timestamp>>(DATABASE_UTC_NOW_SQL)),
                        )
                        .filter(tasks::status.eq_any(active_statuses())),
                )
                .set((
                    tasks::lease_expires_at.eq(sql::<Nullable<Timestamp>>(
                        DATABASE_UTC_LEASE_EXPIRY_SQL_PREFIX,
                    )
                    .bind::<BigInt, _>(lease_milliseconds)
                    .sql(DATABASE_LEASE_EXPIRY_SQL_SUFFIX)),
                    tasks::updated_at.eq(sql::<Timestamp>(DATABASE_UTC_NOW_SQL)),
                ))
                .execute(connection)
                .await?,
            )
        })
        .await?;
    Ok(updated == 1)
}

pub async fn recover_expired_task_leases(
    runtime: &PostgresRuntime,
    batch_size: usize,
) -> Result<Vec<StorageTask>, PostgresStorageError> {
    let batch_size = i64::try_from(batch_size.min(1000)).map_err(|_| {
        PostgresStorageError::invalid_input("Task recovery batch size is too large")
    })?;
    let recovered = runtime
        .with_transaction(async move |connection| {
            super::task_retention::lock_on(connection).await?;
            use crate::schema::tasks::dsl as tasks;
            let now = database_now(connection).await?;
            // Select the same ordered prefix before applying the byte budget.
            // Size and lock only tasks that still need a settlement.
            let terminal = tasks::tasks.filter(tasks::receipt_generation.is_not_null())
                .filter(tasks::status.eq_any(StorageTaskStatus::TERMINAL.map(StorageTaskStatus::as_str)))
                .filter(sql::<Bool>("id IN (WITH candidates AS MATERIALIZED (
                    SELECT t.id, octet_length(to_jsonb(t)::text)::bigint AS bytes
                    FROM public.hubuum_pending_task_receipt_settlements(")
                    .bind::<BigInt,_>(batch_size)
                    .sql(") pending JOIN public.tasks t ON t.id=pending.task_id
                ), bounded AS (
                    SELECT id, bytes, sum(CASE WHEN bytes<=16777216 THEN bytes ELSE 0 END)
                        OVER (ORDER BY id) AS total FROM candidates
                ) SELECT id FROM bounded WHERE bytes<=16777216 AND total<=16777216)"))
                .order((tasks::finished_at.asc(),tasks::id.asc())).limit(batch_size)
                .for_update().skip_locked().select(TaskRow::as_select()).load::<TaskRow>(connection).await?;
            let terminal_ids=terminal.iter().map(|task|task.id).collect::<Vec<_>>();
            let used_bytes = if terminal_ids.is_empty() {
                0
            } else {
                diesel::select(sql::<BigInt>(
                    "(SELECT COALESCE(sum(octet_length(to_jsonb(t)::text)),0)::bigint FROM public.tasks t WHERE id=ANY(")
                    .bind::<Array<Integer>,_>(terminal_ids).sql("))"))
                    .get_result::<i64>(connection).await?
            };
            for task in &terminal { super::task_retention::settle_on(connection,task).await?; }
            let remaining=batch_size-terminal.len() as i64;
            let remaining_bytes=16_777_216-used_bytes;
            if remaining==0 || remaining_bytes<=0 { return Ok::<_,PostgresStorageError>(terminal); }
            let stale = tasks::tasks
                .filter(tasks::deleted_at.is_null())
                .filter(sql::<Bool>("id IN (WITH candidates AS MATERIALIZED (SELECT t.id,octet_length(to_jsonb(t)::text)::bigint AS bytes FROM public.tasks t WHERE deleted_at IS NULL AND ((status IN ('validating','running') AND (lease_expires_at IS NULL OR lease_expires_at<=").bind::<Timestamp,_>(now)
                    .sql(")) OR (status IN ('queued','waiting') AND (execution_deadline_at<=").bind::<Timestamp,_>(now)
                    .sql(" OR (receipt_generation IS NOT NULL AND receipt_checkpoint IS NULL AND receipt_protection_deadline<=").bind::<Timestamp,_>(now)
                    .sql(")))) ORDER BY id LIMIT ").bind::<BigInt,_>(remaining)
                    .sql("), bounded AS (SELECT id,bytes,sum(CASE WHEN bytes<=").bind::<BigInt,_>(remaining_bytes)
                    .sql(" THEN bytes ELSE 0 END) OVER (ORDER BY id) AS total FROM candidates) SELECT id FROM bounded WHERE bytes<=").bind::<BigInt,_>(remaining_bytes)
                    .sql(" AND total<=").bind::<BigInt,_>(remaining_bytes).sql(")"))
                .filter(
                    tasks::status.eq_any(active_statuses()).and(tasks::lease_expires_at.is_null().or(tasks::lease_expires_at.le(now)))
                    .or(tasks::status.eq_any(["queued", "waiting"]).and(tasks::execution_deadline_at.le(now)).or(tasks::status.eq("queued").and(tasks::receipt_generation.is_not_null().and(tasks::receipt_checkpoint.is_null()).and(tasks::receipt_protection_deadline.le(now))))),
                )
                .order(tasks::id.asc())
                .limit(remaining)
                .select(TaskRow::as_select())
                .load::<TaskRow>(connection)
                .await?;
            super::task_control::lock_reindex_cleanup(connection, &stale.iter().map(|task| task.id).collect::<Vec<_>>()).await?;
            let mut recovered = terminal;
            recovered.reserve(stale.len());
            for candidate in stale {
                let stale_task = tasks::tasks.filter(tasks::id.eq(candidate.id))
                    .filter(tasks::deleted_at.is_null())
                    .filter(tasks::status.eq_any(active_statuses()).and(tasks::lease_expires_at.is_null().or(tasks::lease_expires_at.le(now)))
                        .or(tasks::status.eq_any(["queued", "waiting"]).and(tasks::execution_deadline_at.le(now)).or(tasks::status.eq("queued").and(tasks::receipt_generation.is_not_null().and(tasks::receipt_checkpoint.is_null()).and(tasks::receipt_protection_deadline.le(now))))))
                    .for_update().skip_locked().select(TaskRow::as_select()).first::<TaskRow>(connection).await.optional()?;
                let Some(stale_task) = stale_task else { continue; };
                let kind = stored_task_kind(&stale_task)?;
                if let Some(reason) = stale_task.control(kind)?.stop_reason(now.and_utc()) {
                    let provenance = system_provenance(&stale_task)?;
                    recovered.push(super::task_control::finish_stopped_on(connection, stale_task, reason, &provenance).await?);
                    continue;
                }
                if stale_task.status != "queued" && (matches!(kind, StorageTaskKind::HistoryExpiry | StorageTaskKind::ArchiveQuery) || (kind == StorageTaskKind::SchemaValidation && diesel::select(diesel::dsl::exists(crate::schema::schema_validation_work::table.filter(crate::schema::schema_validation_work::task_id.eq(stale_task.id)))).get_result::<bool>(connection).await?)) {
                    append_task_lifecycle_event(connection, &stale_task,
                        StorageTaskEventInput::new("queued", "Work requeued after lease expiry using its durable task state"),
                        &system_provenance(&stale_task)?).await?;
                    let row = diesel::update(tasks::tasks.filter(tasks::id.eq(stale_task.id))).set((
                        tasks::status.eq("queued"), tasks::lease_token.eq::<Option<Uuid>>(None),
                        tasks::lease_expires_at.eq::<Option<NaiveDateTime>>(None), tasks::updated_at.eq(now),
                    )).returning(TaskRow::as_returning()).get_result::<TaskRow>(connection).await?;
                    recovered.push(row);
                    continue;
                }
                if stale_task.status != "queued" && super::computed_fields::read_repair::is_read_repair(&stale_task) {
                    append_task_lifecycle_event(connection, &stale_task,
                        StorageTaskEventInput::new("queued", "Computed read repair resumed from its durable identity queue after lease expiry"),
                        &system_provenance(&stale_task)?).await?;
                    let row = diesel::update(tasks::tasks.filter(tasks::id.eq(stale_task.id))).set((
                        tasks::status.eq("queued"), tasks::lease_token.eq::<Option<Uuid>>(None),
                        tasks::lease_expires_at.eq::<Option<NaiveDateTime>>(None), tasks::updated_at.eq(now),
                    )).returning(TaskRow::as_returning()).get_result::<TaskRow>(connection).await?;
                    recovered.push(row);
                    continue;
                }
                let counts = recovered_counts(connection, &stale_task, kind).await?;
                // Atomic import receipts prove all effects/results committed even
                // if the worker died before updating the task's terminal state.
                let completed_import = kind == StorageTaskKind::Import
                    && counts.processed() > 0 && counts.processed() == stale_task.total_items;
                let recovered_status = if completed_import && counts.failed() == 0 {
                    StorageTaskStatus::Succeeded
                } else if completed_import && counts.succeeded() > 0 {
                    StorageTaskStatus::PartiallySucceeded
                } else { StorageTaskStatus::Failed };
                let summary = if completed_import { "Recovered completed import from durable item results" } else if stale_task.status == "queued" { "Task admission protection deadline expired before activation" } else { LEASE_EXPIRED_MESSAGE };
                if kind == StorageTaskKind::Reindex {
                    mark_recovered_reindex_failed_on_connection(
                        connection,
                        stale_task.id,
                        LEASE_EXPIRED_MESSAGE,
                    )
                    .await?;
                }
                append_task_lifecycle_event(
                    connection,
                    &stale_task,
                    StorageTaskEventInput::new(recovered_status.as_str(), summary)
                        .with_data(Some(json!({
                            "previous_status": stale_task.status,
                            "lease_expires_at": stale_task.lease_expires_at,
                            "attempt_count": stale_task.attempt_count,
                            "operator_action": "inspect task history and submit a new task if replay is safe",
                        }))),
                    &system_provenance(&stale_task)?,
                )
                .await?;
                let now = terminal_task_time(connection).await?;
                let row = diesel::update(tasks::tasks.filter(tasks::id.eq(stale_task.id)))
                    .set((
                        tasks::status.eq(recovered_status.as_str()),
                        tasks::summary.eq(Some(summary.to_string())),
                        tasks::processed_items.eq(counts.processed()),
                        tasks::success_items.eq(counts.succeeded()),
                        tasks::failed_items.eq(counts.failed()),
                        tasks::finished_at.eq(Some(now)),
                        tasks::request_payload.eq::<Option<Value>>(None),
                        tasks::request_redacted_at.eq(Some(now)),
                        tasks::lease_token.eq::<Option<Uuid>>(None),
                        tasks::lease_expires_at.eq::<Option<NaiveDateTime>>(None),
                        tasks::updated_at.eq(now),
                    ))
                    .returning(TaskRow::as_returning())
                    .get_result::<TaskRow>(connection)
                    .await?;
                super::task_retention::settle_on(connection, &row).await?;
                recovered.push(row);
            }
            Ok::<_, PostgresStorageError>(recovered)
        })
        .await?;
    recovered
        .into_iter()
        .map(|row| {
            if StorageTaskStatus::from_persisted(&row.status)
                .is_some_and(StorageTaskStatus::is_terminal)
            {
                record_task_terminal(runtime, &row);
            }
            row.into_storage()
        })
        .collect()
}

pub async fn append_task_event(
    runtime: &PostgresRuntime,
    request: StorageTaskEventAppend,
) -> Result<(), PostgresStorageError> {
    let (lease, event) = request.into_parts();
    let claimed = claimed_task(&lease)?;
    runtime
        .with_transaction(async move |connection| {
            require_claimed_execution(connection, claimed).await?;
            let row = live_claimed_task(connection, claimed).await?;
            append_task_lifecycle_event(connection, &row, event, &worker_provenance(&row)?)
                .await
                .map(|_| ())
        })
        .await
}

pub async fn update_task_state(
    runtime: &PostgresRuntime,
    request: StorageTaskActiveUpdate,
) -> Result<StorageTask, PostgresStorageError> {
    let (claimed, update) = state_update(request)?;
    let row = update_task_state_row(runtime, claimed, update).await?;
    row.into_storage()
}

pub async fn complete_task(
    runtime: &PostgresRuntime,
    completion: StorageTaskCompletion,
) -> Result<StorageTask, PostgresStorageError> {
    let (update, event, payload) = completion.into_parts();
    let expected_kind = payload.task_kind();
    let (claimed, update) = terminal_state_update(update)?;
    let stored = find_task(runtime, claimed.id).await?;
    let stored_kind = stored_task_kind(&stored)?;
    if stored_kind != expected_kind {
        return Err(PostgresStorageError::invalid_input(format!(
            "Task completion kind '{}' does not match stored task kind '{}'",
            expected_kind.as_str(),
            stored_kind.as_str()
        )));
    }
    let row = finalize_task(runtime, claimed, update, event, payload).await?;
    record_task_terminal(runtime, &row);
    row.into_storage()
}

pub(super) async fn complete_task_on_connection(
    connection: &mut PostgresConnection,
    update: StorageTaskTerminalUpdate,
    event: StorageTaskEventInput,
) -> Result<TaskRow, PostgresStorageError> {
    let (claimed, update) = terminal_state_update(update)?;
    require_claimed_execution(connection, claimed).await?;
    finalize_task_connection(connection, claimed, update, event, None).await
}

pub async fn fail_task(
    runtime: &PostgresRuntime,
    failure: StorageTaskFailure,
) -> Result<StorageTask, PostgresStorageError> {
    let (lease, summary, event) = failure.into_parts();
    let claimed = claimed_task(&lease)?;
    let stored = runtime
        .with_control_connection(async |connection| {
            use crate::schema::tasks::dsl as tasks;
            tasks::tasks
                .filter(tasks::id.eq(claimed.id))
                .select(TaskRow::as_select())
                .first::<TaskRow>(connection)
                .await
        })
        .await?;
    let kind = stored_task_kind(&stored)?;
    let counts = match kind {
        StorageTaskKind::Import => {
            runtime
                .with_control_connection(async |connection| {
                    import_result_counts_connection(connection, claimed.id).await
                })
                .await?
        }
        StorageTaskKind::SchemaProfiling
        | StorageTaskKind::Export
        | StorageTaskKind::Backup
        | StorageTaskKind::ArchiveQuery
        | StorageTaskKind::RemoteCall => validated_counts(1, 0, 1)?,
        StorageTaskKind::HistoryExpiry => validated_counts(
            stored.processed_items,
            stored.success_items,
            stored.failed_items,
        )?,
        StorageTaskKind::Reindex | StorageTaskKind::SchemaValidation => {
            validated_counts(stored.processed_items, stored.success_items, 1)?
        }
    };
    let update = TaskStateUpdate {
        status: StorageTaskStatus::Failed,
        summary: Some(summary.clone()),
        counts,
        started_at: stored.started_at,
    };
    let row = if kind == StorageTaskKind::Reindex {
        let row = runtime
            .with_control_transaction(async move |connection| {
                super::task_retention::lock_on(connection).await?;
                super::task_control::lock_reindex_cleanup(connection, &[claimed.id]).await?;
                live_claimed_task(connection, claimed).await?;
                mark_reindex_failed(connection, &stored, &summary).await?;
                finalize_task_connection(connection, claimed, update, event, None).await
            })
            .await?;
        runtime.record_computed_rebuild_finished("failed", Duration::ZERO);
        row
    } else if kind == StorageTaskKind::SchemaValidation {
        runtime
            .with_control_transaction(async move |connection| {
                super::task_retention::lock_on(connection).await?;
                super::task_control::lock_reindex_cleanup(connection, &[claimed.id]).await?;
                live_claimed_task(connection, claimed).await?;
                mark_schema_work_failed_on(connection, TaskId::new(claimed.id)?).await?;
                finalize_task_connection(connection, claimed, update, event, None).await
            })
            .await?
    } else {
        // Failure settlement publishes no artifact and remains available while
        // quarantine blocks productive completion.
        runtime
            .with_control_transaction(async move |connection| {
                super::task_retention::lock_on(connection).await?;
                finalize_task_connection(connection, claimed, update, event, None).await
            })
            .await?
    };
    record_task_terminal(runtime, &row);
    row.into_storage()
}

pub async fn purge_expired_export_outputs(
    runtime: &PostgresRuntime,
) -> Result<usize, PostgresStorageError> {
    purge_expired_outputs(runtime, OutputTable::Export).await
}

pub async fn purge_expired_backup_outputs(
    runtime: &PostgresRuntime,
) -> Result<usize, PostgresStorageError> {
    purge_expired_outputs(runtime, OutputTable::Backup).await
}

enum TaskArtifact {
    ArchiveQuery(Box<HistoryArchiveTaskResultPublication>),
    SchemaProfiling(i32, StorageSchemaProfileArtifact),
    Export(StorageExportTaskArtifact),
    Backup(StorageBackupTaskArtifact),
    RemoteCall(NewRemoteCallResultRow),
}

async fn finalize_task(
    runtime: &PostgresRuntime,
    claimed: ClaimedTask,
    update: TaskStateUpdate,
    event: StorageTaskEventInput,
    payload: StorageTaskCompletionPayload,
) -> Result<TaskRow, PostgresStorageError> {
    let artifact = match payload {
        StorageTaskCompletionPayload::Import => {
            return runtime
                .with_transaction(async move |connection| {
                    let locked = lock_import_completion(connection, claimed).await?;
                    finalize_locked_task(connection, locked, update, event, None).await
                })
                .await;
        }
        StorageTaskCompletionPayload::ArchiveQuery(output) => {
            if update.status != StorageTaskStatus::Succeeded {
                return Err(PostgresStorageError::invalid_input(
                    "Only a successful archive task can publish a result",
                ));
            }
            Some(TaskArtifact::ArchiveQuery(output))
        }
        StorageTaskCompletionPayload::HistoryExpiry
        | StorageTaskCompletionPayload::Reindex
        | StorageTaskCompletionPayload::SchemaValidation => None,
        StorageTaskCompletionPayload::SchemaProfiling(output) => {
            Some(TaskArtifact::SchemaProfiling(claimed.id, output))
        }
        StorageTaskCompletionPayload::Export(output) => Some(TaskArtifact::Export(output)),
        StorageTaskCompletionPayload::Backup(output) => Some(TaskArtifact::Backup(output)),
        StorageTaskCompletionPayload::RemoteCall(output) => Some(TaskArtifact::RemoteCall(
            remote_call_artifact(claimed.id, output),
        )),
    };
    let archive_permit = match &artifact {
        Some(TaskArtifact::ArchiveQuery(output)) => Some(output.permit().clone()),
        _ => None,
    };
    let publishes_archive = archive_permit.is_some();
    let finish = async move |connection: &mut PostgresConnection| {
        task_retention::lock_on(connection).await?;
        require_claimed_execution(connection, claimed).await?;
        super::task_control::lock_reindex_cleanup(connection, &[claimed.id]).await?;
        // Finalization locks the live task and checks for a stop. Only artifact
        // writes need an additional check before staging their output.
        let publication = if let Some(artifact) = artifact {
            let row = live_claimed_task(connection, claimed).await?;
            if let Some(reason) = row
                .control(stored_task_kind(&row)?)?
                .stop_reason(database_now(connection).await?.and_utc())
            {
                // A received remote response is useful reconciliation evidence,
                // even if cancellation won the terminal-state race.
                if let TaskArtifact::RemoteCall(output) = artifact {
                    upsert_remote_call_result(connection, output).await?;
                }
                let provenance = worker_provenance(&row)?;
                return super::task_control::finish_stopped_on(
                    connection,
                    row,
                    reason,
                    &provenance,
                )
                .await;
            }
            persist_artifact(connection, claimed, artifact).await?
        } else {
            None
        };
        let finalized =
            finalize_task_connection(connection, claimed, update, event, publication).await?;
        if publishes_archive && finalized.status != StorageTaskStatus::Succeeded.as_str() {
            return Err(PostgresStorageError::conflict(
                "Archive execution stopped during publication",
            ));
        }
        Ok(finalized)
    };
    match archive_permit {
        Some(permit) => {
            runtime
                .with_history_archive_transaction(&permit, finish)
                .await
        }
        None => runtime.with_transaction(finish).await,
    }
}

async fn publish_archive_result_on(
    connection: &mut PostgresConnection,
    claimed: ClaimedTask,
    output: &HistoryArchiveTaskResultPublication,
) -> Result<(), PostgresStorageError> {
    use crate::schema::artifact_task_owners::dsl as owners;
    let snapshot = crate::backend::history_archive::resume_on(
        connection,
        output.capture(),
        output.actor(),
        HistoryArchiveRetrievalAccess::Inspect,
        output.permit(),
    )
    .await?
    .ok_or_else(|| PostgresStorageError::conflict("Archive source is no longer available"))?;

    let proof = output.artifact();
    // Acquire the artifact and reservation locks while staging is still valid.
    // The download window starts only after the bytes have been published.
    crate::artifacts::publish_for_task(
        connection,
        claimed.id,
        &claimed.token,
        proof,
        output.source_until(),
    )
    .await?;
    let ready_at = database_now(connection).await?.and_utc();
    let expires = output.expires_at_publication(TaskId::new(claimed.id)?, &snapshot, ready_at)?;
    let id = Uuid::from_bytes(*proof.manifest().identity().artifact().as_bytes());
    let scope = serde_json::to_value(output.scope())
        .map_err(|e| PostgresStorageError::invalid_input(e.to_string()))?;
    let changed = diesel::update(
        owners::artifact_task_owners
            .filter(owners::artifact_id.eq(id))
            .filter(owners::archive_resource.is_not_null())
            .filter(owners::archive_ready_at.is_null())
            .filter(
                owners::output_expires_at
                    .gt(sql::<diesel::sql_types::Timestamptz>("clock_timestamp()")),
            ),
    )
    .set((
        owners::archive_ready_at.eq(ready_at),
        owners::archive_scope.eq(scope),
        owners::output_expires_at.eq(expires),
    ))
    .execute(connection)
    .await?;
    if changed != 1 {
        return Err(PostgresStorageError::conflict(
            "Archive result reservation changed or expired",
        ));
    }
    let metadata = serde_json::to_value(TaskOutputMetadata::Produced {
        expires_at: expires,
    })
    .map_err(|e| PostgresStorageError::invalid_input(e.to_string()))?;
    let changed = diesel::sql_query(
        "UPDATE tasks SET discovery_metadata=jsonb_set(discovery_metadata,'{data,output}',$3)
          WHERE id=$1 AND lease_token=$2 AND discovery_metadata #>> '{data,target,type}'='collection'",
    )
    .bind::<Integer,_>(claimed.id)
    .bind::<SqlUuid,_>(claimed.token)
    .bind::<Jsonb,_>(metadata)
    .execute(connection).await?;
    if changed != 1 {
        return Err(PostgresStorageError::conflict(
            "Archive discovery metadata changed",
        ));
    }
    let ready = HistoryArchiveReadyResult::from_published(
        TaskId::new(claimed.id)?,
        output.scope(),
        proof.reference(),
        ready_at,
        expires,
    )?;
    let window = ready.audit_window(snapshot.capture())?;
    for event in window.publication_events(output.outcome())? {
        super::event_record::append_archive_request_event(connection, event).await?;
    }
    Ok(())
}

// Exports and backups promise their full availability window from task completion.
// Sample the terminal clock under the review fence once and use it for both the
// output deadline and the terminal row in this transaction.
struct PublishedOutputTime(NaiveDateTime);

async fn persist_artifact(
    connection: &mut PostgresConnection,
    claimed: ClaimedTask,
    artifact: TaskArtifact,
) -> Result<Option<PublishedOutputTime>, PostgresStorageError> {
    match artifact {
        TaskArtifact::ArchiveQuery(output) => {
            publish_archive_result_on(connection, claimed, &output).await?;
        }
        TaskArtifact::SchemaProfiling(task_id, artifact) => {
            use crate::schema::schema_profile_outputs::dsl as outputs;
            diesel::insert_into(outputs::schema_profile_outputs)
                .values((
                    outputs::task_id.eq(task_id),
                    outputs::report.eq(artifact.report()),
                    outputs::output_expires_at.eq(artifact.expires_at().naive_utc()),
                ))
                .execute(connection)
                .await?;
        }
        TaskArtifact::Export(artifact) => {
            let ready_at = terminal_task_time(connection).await?;
            let (output, proof) = export_artifact(claimed.id, artifact, ready_at.and_utc())?;
            if let Some(proof) = proof {
                crate::artifacts::publish_for_task(
                    connection,
                    claimed.id,
                    &claimed.token,
                    &proof,
                    output.output_expires_at.and_utc(),
                )
                .await?;
            }
            use crate::schema::export_task_outputs::dsl as outputs;
            diesel::insert_into(outputs::export_task_outputs)
                .values(output)
                .on_conflict(outputs::task_id)
                .do_nothing()
                .execute(connection)
                .await?;
            return Ok(Some(PublishedOutputTime(ready_at)));
        }
        TaskArtifact::Backup(artifact) => {
            let ready_at = terminal_task_time(connection).await?;
            let (output, proof) = backup_artifact(claimed.id, artifact, ready_at.and_utc())?;
            if let Some(proof) = proof {
                crate::artifacts::publish_for_task(
                    connection,
                    claimed.id,
                    &claimed.token,
                    &proof,
                    output.output_expires_at.and_utc(),
                )
                .await?;
            }
            use crate::schema::backup_task_outputs::dsl as outputs;
            diesel::insert_into(outputs::backup_task_outputs)
                .values(output)
                .on_conflict(outputs::task_id)
                .do_nothing()
                .execute(connection)
                .await?;
            return Ok(Some(PublishedOutputTime(ready_at)));
        }
        TaskArtifact::RemoteCall(output) => upsert_remote_call_result(connection, output).await?,
    }
    Ok(None)
}

struct LockedCompletion {
    claimed: ClaimedTask,
    row: TaskRow,
    checked_at: NaiveDateTime,
    settlement: Option<LockedSettlement>,
}

/// Imports have no artifact publication or reindex cleanup. Check the kind
/// again under the task lock before using the single-settlement revision.
async fn lock_import_completion(
    connection: &mut PostgresConnection,
    claimed: ClaimedTask,
) -> Result<LockedCompletion, PostgresStorageError> {
    #[derive(QueryableByName)]
    struct ImportRow {
        #[diesel(embed)]
        execution: ExecutionCheck,
        #[diesel(embed)]
        task: Option<TaskRow>,
        #[diesel(sql_type = Timestamp)]
        checked_at: NaiveDateTime,
        #[diesel(sql_type = Nullable<Jsonb>)]
        logical_identity: Option<Value>,
        #[diesel(sql_type = Nullable<Jsonb>)]
        receipt: Option<Value>,
    }

    // The application image must come from a new statement snapshot after
    // the coordinator wait. The outer clock must also follow the row wait.
    let header = task_retention::lock_settlement_on(connection).await?;
    let fence = claimed.fence()?;
    let row = diesel::sql_query(format!(
        "WITH execution AS MATERIALIZED ({EXECUTION_CHECK_SQL}),
              live AS MATERIALIZED (
                  SELECT t.* FROM public.tasks t
                  WHERE (SELECT allowed FROM execution)
                    AND t.id=$1 AND t.lease_token=$2 AND t.status=ANY($5)
                    AND t.lease_expires_at > ({DATABASE_UTC_NOW_SQL})
                  FOR UPDATE OF t
              )
         SELECT execution.allowed, live.*,
                live.logical_identity #>> '{{subject,identity,identity}}' AS stable_identity,
                {DATABASE_UTC_NOW_SQL} AS checked_at,
                CASE WHEN $6 AND live.id IS NOT NULL THEN public.hubuum_task_receipt_for_task(
                    (live.logical_identity #>> '{{subject,identity,identity}}')::uuid
                ) END AS receipt
         FROM execution LEFT JOIN live ON true"
    ))
    .bind::<Integer, _>(claimed.id)
    .bind::<SqlUuid, _>(claimed.token)
    .bind::<SqlUuid, _>(fence.incarnation())
    .bind::<BigInt, _>(fence.revision())
    .bind::<Array<Text>, _>(active_statuses().as_slice())
    .bind::<Bool, _>(!matches!(
        header.activation,
        TaskReceiptActivation::Disabled
    ))
    .get_result::<ImportRow>(connection)
    .await?;
    row.execution.require()?;
    let task = row.task.ok_or(DieselError::NotFound)?;
    if stored_task_kind(&task)? != StorageTaskKind::Import {
        return Err(PostgresStorageError::conflict("Import task kind changed"));
    }
    let settlement = LockedSettlement::new(header, row.logical_identity, row.receipt)?;
    Ok(LockedCompletion {
        claimed,
        row: task,
        checked_at: row.checked_at,
        settlement: Some(settlement),
    })
}

async fn finalize_task_connection(
    connection: &mut PostgresConnection,
    claimed: ClaimedTask,
    update: TaskStateUpdate,
    event: StorageTaskEventInput,
    publication: Option<PublishedOutputTime>,
) -> Result<TaskRow, PostgresStorageError> {
    let locked = LockedCompletion {
        claimed,
        row: live_claimed_task(connection, claimed).await?,
        checked_at: database_now(connection).await?,
        settlement: None,
    };
    finalize_locked_task(connection, locked, update, event, publication).await
}

async fn finalize_locked_task(
    connection: &mut PostgresConnection,
    locked: LockedCompletion,
    update: TaskStateUpdate,
    event: StorageTaskEventInput,
    publication: Option<PublishedOutputTime>,
) -> Result<TaskRow, PostgresStorageError> {
    use crate::schema::tasks::dsl as tasks;
    let claimed = locked.claimed;
    let row = locked.row;
    if let Some(reason) = row
        .control(stored_task_kind(&row)?)?
        .stop_reason(locked.checked_at.and_utc())
    {
        let provenance = worker_provenance(&row)?;
        return super::task_control::finish_stopped_on(connection, row, reason, &provenance).await;
    }
    if stored_task_kind(&row)? == StorageTaskKind::HistoryExpiry
        && matches!(
            update.status,
            StorageTaskStatus::Succeeded | StorageTaskStatus::PartiallySucceeded
        )
    {
        if update.status != StorageTaskStatus::Succeeded {
            return Err(PostgresStorageError::invalid_input(
                "History expiry requires successful completion of its admitted work",
            ));
        }
        let removed =
            super::history_expiry_task::completed_removal_count(connection, &row, claimed.token)
                .await?;
        if update.counts.processed() != removed
            || update.counts.succeeded() != removed
            || update.counts.failed() != 0
        {
            return Err(PostgresStorageError::invalid_input(
                "History expiry completion counts differ from exact receipts",
            ));
        }
    }
    append_task_lifecycle_event(connection, &row, event, &worker_provenance(&row)?).await?;
    crate::reach_fault_point(
        crate::PostgresFaultPoint::TaskFinalizeAfterEvent,
        Some(connection),
    )
    .await?;
    let finished_at = match publication {
        Some(PublishedOutputTime(at)) => at,
        None => terminal_task_time(connection).await?,
    };
    let finalized = diesel::update(
        tasks::tasks
            .filter(tasks::id.eq(claimed.id))
            .filter(tasks::lease_token.eq(Some(claimed.token)))
            .filter(tasks::lease_expires_at.gt(sql::<Nullable<Timestamp>>(DATABASE_UTC_NOW_SQL))),
    )
    .set((
        tasks::status.eq(update.status.as_str()),
        tasks::summary.eq(update.summary),
        tasks::processed_items.eq(update.counts.processed()),
        tasks::success_items.eq(update.counts.succeeded()),
        tasks::failed_items.eq(update.counts.failed()),
        tasks::started_at.eq(sql::<Nullable<Timestamp>>("COALESCE(")
            .bind::<Nullable<Timestamp>, _>(update.started_at)
            .sql(", started_at)")),
        tasks::finished_at.eq(Some(finished_at)),
        tasks::request_payload.eq::<Option<Value>>(None),
        tasks::request_redacted_at.eq(Some(finished_at)),
        tasks::lease_token.eq::<Option<Uuid>>(None),
        tasks::lease_expires_at.eq::<Option<NaiveDateTime>>(None),
        tasks::updated_at.eq(finished_at),
    ))
    .returning(TaskRow::as_returning())
    .get_result::<TaskRow>(connection)
    .await?;
    if finalized.kind == StorageTaskKind::ArchiveQuery.as_str()
        && update.status == StorageTaskStatus::Failed
    {
        let evidence =
            super::task_retention::task_identity_evidence_on(connection, finalized.id).await?;
        if let Some(event) = evidence.archive_request_failed_event(finished_at.and_utc())? {
            super::event_record::append_archive_request_event(connection, event).await?;
        }
    }
    match locked.settlement {
        Some(settlement) => settlement.settle(connection, &finalized).await?,
        None => task_retention::settle_on(connection, &finalized).await?,
    }
    Ok(finalized)
}

async fn update_task_state_row(
    runtime: &PostgresRuntime,
    claimed: ClaimedTask,
    update: TaskStateUpdate,
) -> Result<TaskRow, PostgresStorageError> {
    let row = runtime
        .with_transaction(async move |connection| {
            require_claimed_execution(connection, claimed).await?;
            use crate::schema::tasks::dsl as tasks;
            diesel::update(
                tasks::tasks
                    .filter(tasks::id.eq(claimed.id))
                    .filter(tasks::lease_token.eq(Some(claimed.token)))
                    .filter(
                        tasks::lease_expires_at
                            .gt(sql::<Nullable<Timestamp>>(DATABASE_UTC_NOW_SQL)),
                    ),
            )
            .set((
                tasks::status.eq(update.status.as_str()),
                tasks::summary.eq(update.summary),
                tasks::processed_items.eq(update.counts.processed()),
                tasks::success_items.eq(update.counts.succeeded()),
                tasks::failed_items.eq(update.counts.failed()),
                tasks::started_at.eq(sql::<Nullable<Timestamp>>("COALESCE(")
                    .bind::<Nullable<Timestamp>, _>(update.started_at)
                    .sql(", started_at)")),
                tasks::updated_at.eq(sql::<Timestamp>(DATABASE_UTC_NOW_SQL)),
            ))
            .returning(TaskRow::as_returning())
            .get_result::<TaskRow>(connection)
            .await
            .map_err(PostgresStorageError::from)
        })
        .await?;
    tracing::info!(
        message = "Task state updated",
        backend = "postgresql",
        task_id = row.id,
        task_kind = row.kind,
        status = row.status,
        processed_items = row.processed_items,
        success_items = row.success_items,
        failed_items = row.failed_items,
    );
    Ok(row)
}

pub(super) async fn append_task_lifecycle_event(
    connection: &mut PostgresConnection,
    task: &TaskRow,
    event: StorageTaskEventInput,
    provenance: &MutationProvenance,
) -> Result<hubuum_storage_core::StorageRecordedEvent, PostgresStorageError> {
    let event = task_lifecycle_event(task, event, provenance)?;
    append_event(connection, &event).await
}

fn task_lifecycle_event(
    task: &TaskRow,
    event: StorageTaskEventInput,
    provenance: &MutationProvenance,
) -> Result<NewEvent, PostgresStorageError> {
    let (event_type, message, data) = event.into_parts();
    let action = Action::parse(&event_type).map_err(|_| {
        PostgresStorageError::internal(format!("Unknown task event type '{event_type}'"))
    })?;
    let mut metadata = json!({
        "task_id": task.id,
        "task_kind": task.kind,
    });
    if let Some(data) = data {
        metadata["data"] = data;
    }
    let document = AuditDocument::try_new(message, None, None, metadata)?;
    let event =
        NewEvent::from_document(EntityType::Task, action, provenance.actor_kind(), document)
            .map_err(|error| PostgresStorageError::internal(error.to_string()))?
            .with_entity_id(hubuum_events_core::EventEntityId::new(task.id)?)
            .with_mutation_provenance(provenance);
    Ok(event)
}

pub(super) fn worker_provenance(
    task: &TaskRow,
) -> Result<MutationProvenance, PostgresStorageError> {
    Ok(MutationProvenance::worker(
        task.initiator_user_id.map(PrincipalId::new).transpose()?,
        TaskId::new(task.id)?,
    )
    .with_trace_link(task_event_trace_link(task)?))
}

pub(super) fn system_provenance(
    task: &TaskRow,
) -> Result<MutationProvenance, PostgresStorageError> {
    Ok(MutationProvenance::system_for_task(
        task.initiator_user_id.map(PrincipalId::new).transpose()?,
        TaskId::new(task.id)?,
    )
    .with_trace_link(task_event_trace_link(task)?))
}

fn task_event_trace_link(task: &TaskRow) -> Result<Option<TraceLink>, PostgresStorageError> {
    Ok(crate::runtime::ambient_mutation_trace_link().or(task.trace_link()?))
}

pub(super) async fn live_claimed_task(
    connection: &mut PostgresConnection,
    claimed: ClaimedTask,
) -> Result<TaskRow, PostgresStorageError> {
    use crate::schema::tasks::dsl as tasks;
    tasks::tasks
        .filter(tasks::id.eq(claimed.id))
        .filter(tasks::lease_token.eq(Some(claimed.token)))
        .filter(tasks::lease_expires_at.gt(sql::<Nullable<Timestamp>>(DATABASE_UTC_NOW_SQL)))
        .filter(tasks::status.eq_any(active_statuses()))
        .for_update()
        .select(TaskRow::as_select())
        .first::<TaskRow>(connection)
        .await
        .map_err(PostgresStorageError::from)
}

impl ClaimedTask {
    fn fence(self) -> Result<ApplicationFence, PostgresStorageError> {
        self.execution_fence.ok_or_else(|| {
            PostgresStorageError::unavailable("Task claim has no captured application generation")
        })
    }
}

const EXECUTION_CHECK_SQL: &str = "SELECT public.hubuum_task_execution_claim_allowed($1,$2)
            AND (image.material->>'incarnation')::uuid=$3
            AND (image.material->>'revision')::bigint=$4 AS allowed
     FROM public.hubuum_application_control_read() AS image(material)";

#[derive(QueryableByName)]
struct ExecutionCheck {
    #[diesel(sql_type = Bool)]
    allowed: bool,
}

impl ExecutionCheck {
    fn require(self) -> Result<(), PostgresStorageError> {
        if !self.allowed {
            return Err(PostgresStorageError::unavailable(
                "Task claim belongs to a retired or quarantined application generation",
            ));
        }
        Ok(())
    }
}

pub(super) async fn require_claimed_execution(
    connection: &mut PostgresConnection,
    claimed: ClaimedTask,
) -> Result<(), PostgresStorageError> {
    let fence = claimed.fence()?;
    diesel::sql_query(EXECUTION_CHECK_SQL)
        .bind::<Integer, _>(claimed.id)
        .bind::<SqlUuid, _>(claimed.token)
        .bind::<SqlUuid, _>(fence.incarnation())
        .bind::<BigInt, _>(fence.revision())
        .get_result::<ExecutionCheck>(connection)
        .await?
        .require()
}

pub(super) async fn runnable_claimed_task(
    connection: &mut PostgresConnection,
    claimed: ClaimedTask,
) -> Result<TaskRow, PostgresStorageError> {
    crate::runtime::task_execution_checkpoint()?;
    require_claimed_execution(connection, claimed).await?;
    let row = live_claimed_task(connection, claimed).await?;
    if let Some(reason) = row
        .control(stored_task_kind(&row)?)?
        .stop_reason(database_now(connection).await?.and_utc())
    {
        return Err(PostgresStorageError::task_stopped(reason));
    }
    Ok(row)
}

/// Validate the archive producer at the transaction's final productive step.
/// A worker stop, replaced token, or elapsed lease rolls the transition back.
pub(crate) async fn require_archive_task_lease(
    connection: &mut PostgresConnection,
    lease: Option<&StorageTaskLease>,
) -> Result<(), PostgresStorageError> {
    let Some(lease) = lease else { return Ok(()) };
    let task = runnable_claimed_task(connection, claimed_task(lease)?).await?;
    let now = database_now(connection).await?;
    if task.lease_expires_at.is_none_or(|until| until <= now)
        || task.execution_deadline_at.is_none_or(|until| until <= now)
    {
        return Err(PostgresStorageError::conflict(
            "Archive producer no longer has an active task lease and execution deadline",
        ));
    }
    Ok(())
}

pub(super) async fn find_task(
    runtime: &PostgresRuntime,
    task_id: i32,
) -> Result<TaskRow, PostgresStorageError> {
    runtime
        .with_connection(async move |connection| {
            use crate::schema::tasks::dsl as tasks;
            tasks::tasks
                .filter(tasks::id.eq(task_id))
                .select(TaskRow::as_select())
                .first::<TaskRow>(connection)
                .await
        })
        .await
}

fn state_update(
    request: StorageTaskActiveUpdate,
) -> Result<(ClaimedTask, TaskStateUpdate), PostgresStorageError> {
    let (lease, status, summary, counts, started_at) = request.into_parts();
    Ok((
        claimed_task(&lease)?,
        TaskStateUpdate {
            status: status.as_status(),
            summary,
            counts,
            started_at: started_at.map(|timestamp| timestamp.naive_utc()),
        },
    ))
}

fn terminal_state_update(
    request: StorageTaskTerminalUpdate,
) -> Result<(ClaimedTask, TaskStateUpdate), PostgresStorageError> {
    let (lease, status, summary, counts, started_at) = request.into_parts();
    Ok((
        claimed_task(&lease)?,
        TaskStateUpdate {
            status: status.as_status(),
            summary,
            counts,
            started_at: started_at.map(|timestamp| timestamp.naive_utc()),
        },
    ))
}

pub(super) fn claimed_task(lease: &StorageTaskLease) -> Result<ClaimedTask, PostgresStorageError> {
    let token = Uuid::parse_str(lease.token().adapter_value()).map_err(|_| {
        PostgresStorageError::invalid_input("Task claim token is not valid for this backend")
    })?;
    Ok(ClaimedTask {
        id: lease.task_id().id(),
        token,
        execution_fence: lease.execution_fence(),
    })
}

fn validate_lease_duration(
    duration: StorageTaskLeaseDuration,
) -> Result<i64, PostgresStorageError> {
    let milliseconds = duration.milliseconds();
    if milliseconds > 0 {
        Ok(milliseconds)
    } else {
        Err(PostgresStorageError::invalid_input(
            "Task lease duration must be greater than zero",
        ))
    }
}

fn validated_counts(
    processed: i32,
    succeeded: i32,
    failed: i32,
) -> Result<StorageTaskResultCounts, PostgresStorageError> {
    crate::validate_persisted(
        "task result counts",
        StorageTaskResultCounts::try_new(processed, succeeded, failed),
    )
}

pub(super) fn stored_task_kind(task: &TaskRow) -> Result<StorageTaskKind, PostgresStorageError> {
    StorageTaskKind::from_persisted(&task.kind).ok_or_else(|| {
        PostgresStorageError::database(format!("Unknown stored task kind '{}'", task.kind))
    })
}

fn active_statuses() -> [&'static str; 2] {
    [
        StorageTaskStatus::Validating.as_str(),
        StorageTaskStatus::Running.as_str(),
    ]
}

/// Take capacity only after the maintenance check passes, and sample the
/// clock after the lock wait. The due-row query gets a fresh snapshot.
async fn lock_claim_capacity(
    connection: &mut PostgresConnection,
) -> Result<Option<NaiveDateTime>, PostgresStorageError> {
    #[derive(QueryableByName)]
    struct Poll {
        #[diesel(sql_type = Bool)]
        allowed: bool,
        #[diesel(sql_type = Nullable<Timestamp>)]
        poll_at: Option<NaiveDateTime>,
    }
    // Read the non-null decision too. A missing authority can yield SQL
    // NULL and must still fail the poll, even when CASE skips capacity.
    let poll = diesel::sql_query(
        "WITH gate AS MATERIALIZED (
            SELECT public.hubuum_deletion_execution_allowed() AND state='normal' AS allowed
            FROM public.system_maintenance WHERE id=1
         )
         SELECT allowed, CASE WHEN allowed THEN (
             SELECT clock_timestamp() AT TIME ZONE 'UTC' FROM public.hubuum_task_capacity_lock()
         ) END AS poll_at FROM gate",
    )
    .get_result::<Poll>(connection)
    .await?;
    if poll.allowed != poll.poll_at.is_some() {
        return Err(PostgresStorageError::database("Invalid task poll clock"));
    }
    Ok(poll.poll_at)
}

pub(super) async fn maintenance_is_normal(
    connection: &mut PostgresConnection,
) -> Result<bool, PostgresStorageError> {
    use crate::schema::system_maintenance::dsl as maintenance;
    maintenance::system_maintenance
        .filter(maintenance::id.eq(1_i16))
        .select(sql::<Bool>(
            "public.hubuum_deletion_execution_allowed() AND state = 'normal'",
        ))
        .first::<bool>(connection)
        .await
        .map_err(PostgresStorageError::from)
}

// Terminal writers share the fence through commit. A review waits for any
// already timestamped result to become visible before sampling its exclusive
// upper bound. No task rows are locked by the reviewer. The volatile clock
// expression runs after the lock function in FROM, even after a long wait.
const TASK_REVIEW_FENCE: i64 = i64::from_be_bytes(*b"task-rvw");

pub(super) async fn terminal_task_time(
    connection: &mut PostgresConnection,
) -> Result<NaiveDateTime, PostgresStorageError> {
    Ok(diesel::sql_query(
        "SELECT clock_timestamp() AT TIME ZONE 'UTC' AS now FROM pg_advisory_xact_lock_shared($1)",
    )
    .bind::<BigInt, _>(TASK_REVIEW_FENCE)
    .get_result::<DatabaseTimeRow>(connection)
    .await?
    .now)
}

pub(super) async fn review_cutoff(
    connection: &mut PostgresConnection,
) -> Result<NaiveDateTime, PostgresStorageError> {
    Ok(diesel::sql_query(
        "SELECT clock_timestamp() AT TIME ZONE 'UTC' AS now FROM pg_advisory_xact_lock($1)",
    )
    .bind::<BigInt, _>(TASK_REVIEW_FENCE)
    .get_result::<DatabaseTimeRow>(connection)
    .await?
    .now)
}

async fn recovered_counts(
    connection: &mut PostgresConnection,
    task: &TaskRow,
    kind: StorageTaskKind,
) -> Result<StorageTaskResultCounts, PostgresStorageError> {
    match kind {
        StorageTaskKind::Import => import_result_counts_connection(connection, task.id).await,
        StorageTaskKind::SchemaProfiling
        | StorageTaskKind::Export
        | StorageTaskKind::Backup
        | StorageTaskKind::ArchiveQuery
        | StorageTaskKind::RemoteCall => validated_counts(1, 0, 1),
        StorageTaskKind::Reindex
        | StorageTaskKind::SchemaValidation
        | StorageTaskKind::HistoryExpiry => {
            validated_counts(task.processed_items, task.success_items, task.failed_items)
        }
    }
}

pub(super) async fn import_result_counts_connection(
    connection: &mut PostgresConnection,
    task_id: i32,
) -> Result<StorageTaskResultCounts, PostgresStorageError> {
    use crate::schema::import_task_results::dsl as results;
    let processed = results::import_task_results
        .filter(results::task_id.eq(task_id))
        .filter(results::outcome.ne("unattempted"))
        .count()
        .get_result::<i64>(connection)
        .await?;
    let failed = results::import_task_results
        .filter(results::task_id.eq(task_id))
        .filter(results::outcome.eq_any(["failed", "stale_revision"]))
        .count()
        .get_result::<i64>(connection)
        .await?;
    let succeeded = processed.checked_sub(failed).ok_or_else(|| {
        PostgresStorageError::database("Import task failed count exceeds its processed count")
    })?;
    let processed = i32::try_from(processed)
        .map_err(|_| PostgresStorageError::database("Import task result count is out of range"))?;
    let succeeded = i32::try_from(succeeded)
        .map_err(|_| PostgresStorageError::database("Import task success count is out of range"))?;
    let failed = i32::try_from(failed)
        .map_err(|_| PostgresStorageError::database("Import task failure count is out of range"))?;
    validated_counts(processed, succeeded, failed)
}

async fn mark_reindex_failed(
    connection: &mut PostgresConnection,
    task: &TaskRow,
    stored_error: &str,
) -> Result<(), PostgresStorageError> {
    let Some(payload) = task.request_payload.as_ref() else {
        return Ok(());
    };
    let Some(class_id) = payload.get("class_id").and_then(Value::as_i64) else {
        return Ok(());
    };
    let Some(target_revision) = payload.get("target_revision").and_then(Value::as_i64) else {
        return Ok(());
    };
    let class_id = i32::try_from(class_id)
        .map_err(|_| PostgresStorageError::database("Stored reindex class id is out of range"))?;
    use crate::schema::class_computation_state::dsl as state;
    diesel::update(
        state::class_computation_state
            .filter(state::class_id.eq(class_id))
            .filter(state::evaluation_revision.eq(target_revision))
            .filter(state::active_task_id.eq(Some(task.id))),
    )
    .set((
        state::rebuild_status.eq("failed"),
        state::active_task_id.eq::<Option<i32>>(None),
        state::last_error.eq(Some(stored_error.chars().take(512).collect::<String>())),
        state::updated_at.eq(diesel::dsl::now),
    ))
    .execute(connection)
    .await?;
    Ok(())
}

#[doc(hidden)]
pub async fn mark_recovered_reindex_failed_on_connection(
    connection: &mut PostgresConnection,
    task_id: i32,
    stored_error: &str,
) -> Result<(), PostgresStorageError> {
    use crate::schema::class_computation_state::dsl as state;
    diesel::update(state::class_computation_state.filter(state::active_task_id.eq(Some(task_id))))
        .set((
            state::rebuild_status.eq("failed"),
            state::active_task_id.eq::<Option<i32>>(None),
            state::last_error.eq(Some(stored_error.chars().take(512).collect::<String>())),
            state::updated_at.eq(diesel::dsl::now),
        ))
        .execute(connection)
        .await?;
    Ok(())
}

fn export_artifact(
    task_id: i32,
    artifact: StorageExportTaskArtifact,
    ready_at: DateTime<Utc>,
) -> Result<(NewExportOutputRow, Option<VerifiedArtifact>), PostgresStorageError> {
    let (identity, content, report, output_expires_at, durations) =
        artifact.into_parts(ready_at)?;
    let (template_name, content_type) = identity.into_parts();
    let (json_output, text_output, proof) = content.into_parts();
    let (meta_json, warnings_json, warning_count, truncated) = report.into_parts();
    Ok((
        NewExportOutputRow {
            artifact_reference: proof
                .as_ref()
                .map(|proof| serde_json::json!(proof.reference())),
            task_id,
            template_name,
            content_type,
            json_output,
            text_output,
            meta_json,
            warnings_json,
            warning_count,
            truncated,
            output_expires_at: output_expires_at.naive_utc(),
            total_duration_ms: durations.total_ms(),
            query_duration_ms: durations.query_ms(),
            hydration_duration_ms: durations.hydration_ms(),
            render_duration_ms: durations.render_ms(),
        },
        proof,
    ))
}

fn backup_artifact(
    task_id: i32,
    artifact: StorageBackupTaskArtifact,
    ready_at: DateTime<Utc>,
) -> Result<(NewBackupOutputRow, Option<VerifiedArtifact>), PostgresStorageError> {
    let (document, byte_size, sha256, output_expires_at) = artifact.into_parts(ready_at)?;
    let (document, proof) = match document {
        StorageBackupTaskContent::Inline(bytes) => (bytes, None),
        StorageBackupTaskContent::Verified(proof) => (Vec::new(), Some(proof)),
    };
    Ok((
        NewBackupOutputRow {
            artifact_reference: proof
                .as_ref()
                .map(|proof| serde_json::json!(proof.reference())),
            task_id,
            document,
            byte_size,
            sha256,
            output_expires_at: output_expires_at.naive_utc(),
        },
        proof,
    ))
}

fn remote_call_artifact(
    task_id: i32,
    artifact: StorageRemoteCallTaskArtifact,
) -> NewRemoteCallResultRow {
    let (target, response, outcome) = artifact.into_parts();
    let target = target.into_parts();
    let (response_status, response_headers, response_body_preview) = response.into_parts();
    let (duration_ms, success, error) = outcome.into_parts();
    NewRemoteCallResultRow {
        task_id,
        target_id: target.target_id().map(|id| id.id()),
        subject_type: target.subject_type().as_str().to_string(),
        subject_id: target.subject_id().id(),
        method: target.method().map_or_else(
            || "unknown".to_string(),
            |method| method.as_str().to_string(),
        ),
        rendered_url: target.rendered_url().to_owned(),
        response_status,
        response_headers,
        response_body_preview,
        duration_ms,
        success,
        error,
    }
}

async fn upsert_remote_call_result(
    connection: &mut PostgresConnection,
    row: NewRemoteCallResultRow,
) -> Result<(), PostgresStorageError> {
    use crate::schema::remote_call_results::dsl as results;
    diesel::insert_into(results::remote_call_results)
        .values(&row)
        .on_conflict(results::task_id)
        .do_update()
        .set((
            results::target_id.eq(row.target_id),
            results::subject_type.eq(row.subject_type.clone()),
            results::subject_id.eq(row.subject_id),
            results::method.eq(row.method.clone()),
            results::rendered_url.eq(row.rendered_url.clone()),
            results::response_status.eq(row.response_status),
            results::response_headers.eq(row.response_headers.clone()),
            results::response_body_preview.eq(row.response_body_preview.clone()),
            results::duration_ms.eq(row.duration_ms),
            results::success.eq(row.success),
            results::error.eq(row.error.clone()),
        ))
        .execute(connection)
        .await?;
    diesel::sql_query("UPDATE remote_call_results SET side_effect_state = CASE WHEN response_status IS NOT NULL THEN 'response_received' WHEN EXISTS (SELECT 1 FROM tasks WHERE tasks.id = remote_call_results.task_id AND remote_dispatched_at IS NOT NULL) THEN 'possibly_sent' ELSE 'not_sent' END WHERE task_id = $1")
        .bind::<diesel::sql_types::Integer,_>(row.task_id).execute(connection).await?;
    Ok(())
}

#[derive(Clone, Copy)]
enum OutputTable {
    Export,
    Backup,
}

async fn purge_expired_outputs(
    runtime: &PostgresRuntime,
    table: OutputTable,
) -> Result<usize, PostgresStorageError> {
    let cleaned = runtime
        .with_transaction(async move |connection| {
            let control = super::task_retention::lock_on(connection).await?;
            if !matches!(
                control.activation,
                hubuum_storage_core::TaskReceiptActivation::Disabled
            ) {
                return Err(PostgresStorageError::unavailable(
                    "Expired outputs require a protected purge manifest",
                ));
            }
            let now = chrono::Utc::now().naive_utc();
            let task_ids = match table {
                OutputTable::Export => {
                    use crate::schema::export_task_outputs::dsl as outputs;
                    diesel::delete(
                        outputs::export_task_outputs.filter(outputs::output_expires_at.le(now)),
                    )
                    .returning(outputs::task_id)
                    .get_results::<i32>(connection)
                    .await?
                }
                OutputTable::Backup => {
                    use crate::schema::backup_task_outputs::dsl as outputs;
                    diesel::delete(
                        outputs::backup_task_outputs.filter(outputs::output_expires_at.le(now)),
                    )
                    .returning(outputs::task_id)
                    .get_results::<i32>(connection)
                    .await?
                }
            };
            if task_ids.is_empty() {
                return Ok(0);
            }
            use crate::schema::tasks::dsl as tasks;
            let rows = tasks::tasks
                .filter(tasks::id.eq_any(task_ids))
                .select(TaskRow::as_select())
                .load::<TaskRow>(connection)
                .await?;
            let (event_type, message) = match table {
                OutputTable::Export => {
                    ("export", "Stored export output expired and was cleaned up")
                }
                OutputTable::Backup => {
                    ("backup", "Stored backup output expired and was cleaned up")
                }
            };
            for row in &rows {
                append_task_lifecycle_event(
                    connection,
                    row,
                    StorageTaskEventInput::new(Action::Cleanup.as_str(), message)
                        .with_data(Some(json!({ "cleaned_at": now }))),
                    &system_provenance(row)?,
                )
                .await?;
            }
            tracing::info!(
                message = "Expired task outputs cleaned up",
                backend = "postgresql",
                artifact = event_type,
                cleaned_count = rows.len(),
            );
            Ok::<_, PostgresStorageError>(rows.len())
        })
        .await?;
    Ok(cleaned)
}

pub(super) fn record_task_terminal(runtime: &PostgresRuntime, row: &TaskRow) {
    tracing::info!(
        message = "Task reached terminal state",
        backend = "postgresql",
        task_id = row.id,
        task_kind = row.kind,
        status = row.status,
        processed_items = row.processed_items,
        success_items = row.success_items,
        failed_items = row.failed_items,
        summary = row.summary.as_deref(),
    );
    let Ok(kind) = stored_task_kind(row) else {
        return;
    };
    let Some(status) = StorageTaskStatus::from_persisted(&row.status) else {
        return;
    };
    runtime.record_task_completed(
        kind.as_str(),
        status.as_str(),
        row.started_at
            .and_then(|started| duration_between(started, row.finished_at)),
    );
}

fn duration_between(start: NaiveDateTime, end: Option<NaiveDateTime>) -> Option<Duration> {
    let milliseconds = end?.signed_duration_since(start).num_milliseconds();
    (milliseconds >= 0).then(|| Duration::from_millis(milliseconds as u64))
}

pub async fn get_schema_profile_output(
    runtime: &PostgresRuntime,
    task_id: TaskId,
) -> Result<StorageTaskOutputLookup<StorageSchemaProfileArtifact>, PostgresStorageError> {
    runtime
        .with_connection::<_, _, PostgresStorageError>(async move |connection| {
            use crate::schema::schema_profile_outputs::dsl as outputs;
            let row = outputs::schema_profile_outputs
                .filter(outputs::task_id.eq(task_id.id()))
                .filter(sql::<Bool>("public.hubuum_task_outputs_visible(task_id)"))
                .select((outputs::report, outputs::output_expires_at))
                .first::<(Value, NaiveDateTime)>(connection)
                .await
                .optional()?;
            let Some((report, expires_at)) = row else {
                return Ok(StorageTaskOutputLookup::Missing);
            };
            if expires_at <= database_now(connection).await? {
                return Ok(StorageTaskOutputLookup::Expired {
                    expires_at: expires_at.and_utc(),
                });
            }
            Ok(StorageTaskOutputLookup::Available(
                crate::validate_persisted(
                    "schema profile",
                    StorageSchemaProfileArtifact::new(report, expires_at.and_utc()),
                )?,
            ))
        })
        .await
}

pub async fn purge_expired_schema_profile_outputs(
    runtime: &PostgresRuntime,
) -> Result<usize, PostgresStorageError> {
    runtime
        .with_transaction::<_, _, PostgresStorageError>(async move |connection| {
            let control = super::task_retention::lock_on(connection).await?;
            if !matches!(
                control.activation,
                hubuum_storage_core::TaskReceiptActivation::Disabled
            ) {
                return Err(PostgresStorageError::unavailable(
                    "Expired outputs require a protected purge manifest",
                ));
            }
            use crate::schema::schema_profile_outputs::dsl as outputs;
            Ok(diesel::delete(
                outputs::schema_profile_outputs.filter(outputs::output_expires_at.le(sql::<
                    Timestamp,
                >(
                    DATABASE_UTC_NOW_SQL,
                ))),
            )
            .execute(connection)
            .await?)
        })
        .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn claim_order_rotates_all_required_task_kinds() {
        let kinds = StorageTaskKind::ALL.map(StorageTaskKind::as_str);
        let start = 2;
        let order = std::array::from_fn::<_, { StorageTaskKind::ALL.len() }, _>(|offset| {
            kinds[(start + offset) % kinds.len()]
        });

        assert_eq!(order.len(), StorageTaskKind::ALL.len());
        assert_eq!(order[0], kinds[start]);
    }

    #[test]
    fn invalid_claim_tokens_are_rejected_at_the_adapter_boundary() {
        let lease = StorageTaskLease::new(
            TaskId::new(7).unwrap(),
            StorageTaskClaimToken::new("not-a-uuid"),
        );
        let error = claimed_task(&lease)
            .err()
            .expect("invalid claim token must be rejected");

        assert_eq!(
            error.kind(),
            hubuum_storage_core::StorageErrorKind::InvalidInput
        );
    }
}
