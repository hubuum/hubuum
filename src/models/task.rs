use hubuum_storage_core::{StorageTaskReadTarget, TaskOutputMetadata};
use std::fmt;

use async_trait::async_trait;
use chrono::{DateTime, NaiveDateTime, Utc};
use hubuum_storage_core::{StorageIdentityEvidence, StorageTaskCheckpoint};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use utoipa::{PartialSchema, ToSchema};

use crate::errors::ApiError;
use crate::events::{Event, MutationProvenance, Provenance, StoredProvenance, TraceLink};
use crate::models::search::{FilterField, SortParam};
use crate::models::{
    BackupOutputLookup, REDACTED_DEBUG_VALUE, ResourceRevision, TokenScope, redacted_debug_option,
};
use crate::permissions::{AuthzTarget, ResourceRef};
use crate::traits::SelfAccessors;
use crate::traits::accessors::{IdAccessor, InstanceAdapter};
use crate::traits::{CursorPaginated, CursorValue};

use hubuum_domain::TaskIdentity;
pub use hubuum_domain::TaskKind;

pub(crate) fn task_kind_from_db(value: &str) -> Result<TaskKind, ApiError> {
    TaskKind::from_persisted(value)
        .ok_or_else(|| ApiError::InternalServerError(format!("Unknown task kind '{value}'")))
}

/// Minimal recognized submission response after its task details have expired.
/// Construction is restricted to the authorized receipt application path.
#[derive(Debug, Clone, Serialize, PartialEq, Eq, ToSchema)]
pub struct TaskDetailsExpiredResponse {
    error: &'static str,
    message: &'static str,
    reason: &'static str,
    #[schema(value_type = String, format = Uuid)]
    task_identity: hubuum_domain::TaskIdentity,
    kind: TaskKind,
    expires_at: Option<chrono::DateTime<chrono::Utc>>,
}

impl TaskDetailsExpiredResponse {
    pub(crate) fn authorized(
        proof: &crate::services::tasks::AuthorizedExpiredTaskSubmission,
    ) -> Self {
        let receipt = proof.receipt();
        Self {
            error: "Gone",
            message: "Task details have expired; the original submission is still recognized; no new work was created",
            reason: "task_details_expired",
            task_identity: receipt.task(),
            kind: receipt.kind(),
            expires_at: receipt.expires_at(),
        }
    }

    pub(crate) const fn task_identity(&self) -> hubuum_domain::TaskIdentity {
        self.task_identity
    }

    pub(crate) const fn public_message(&self) -> &'static str {
        self.message
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum TaskStatus {
    Queued,
    Validating,
    Running,
    Waiting,
    Succeeded,
    Failed,
    PartiallySucceeded,
    Cancelled,
}

impl TaskStatus {
    pub const ALL: [Self; 8] = [
        Self::Queued,
        Self::Validating,
        Self::Running,
        Self::Waiting,
        Self::Succeeded,
        Self::Failed,
        Self::PartiallySucceeded,
        Self::Cancelled,
    ];

    pub const ACTIVE: [Self; 2] = [Self::Validating, Self::Running];
    pub const NON_TERMINAL: [Self; 4] =
        [Self::Queued, Self::Validating, Self::Running, Self::Waiting];

    pub const TERMINAL: [Self; 4] = [
        Self::Succeeded,
        Self::Failed,
        Self::PartiallySucceeded,
        Self::Cancelled,
    ];

    pub const fn is_terminal(self) -> bool {
        match self {
            Self::Queued | Self::Validating | Self::Running | Self::Waiting => false,
            Self::Succeeded | Self::Failed | Self::PartiallySucceeded | Self::Cancelled => true,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            TaskStatus::Queued => "queued",
            TaskStatus::Validating => "validating",
            TaskStatus::Running => "running",
            TaskStatus::Waiting => "waiting",
            TaskStatus::Succeeded => "succeeded",
            TaskStatus::Failed => "failed",
            TaskStatus::PartiallySucceeded => "partially_succeeded",
            TaskStatus::Cancelled => "cancelled",
        }
    }

    pub fn from_db(value: &str) -> Result<Self, ApiError> {
        match value {
            "queued" => Ok(TaskStatus::Queued),
            "validating" => Ok(TaskStatus::Validating),
            "running" => Ok(TaskStatus::Running),
            "waiting" => Ok(TaskStatus::Waiting),
            "succeeded" => Ok(TaskStatus::Succeeded),
            "failed" => Ok(TaskStatus::Failed),
            "partially_succeeded" => Ok(TaskStatus::PartiallySucceeded),
            "cancelled" => Ok(TaskStatus::Cancelled),
            _ => Err(ApiError::InternalServerError(format!(
                "Unknown task status '{value}'"
            ))),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TaskResultCounts {
    processed: i32,
    success: i32,
    failed: i32,
}

impl TaskResultCounts {
    /// Build counts loaded from durable task state, where `processed` may not
    /// equal `success + failed` while a task is still running or recovering.
    pub fn from_stored<T, U, V>(processed: T, success: U, failed: V) -> Result<Self, ApiError>
    where
        T: TryInto<i32>,
        U: TryInto<i32>,
        V: TryInto<i32>,
    {
        Ok(Self {
            processed: task_result_count("processed", processed)?,
            success: task_result_count("success", success)?,
            failed: task_result_count("failed", failed)?,
        })
    }

    /// Build terminal counts and derive the processed total from the two
    /// mutually exclusive outcomes.
    pub fn from_outcomes<U, V>(success: U, failed: V) -> Result<Self, ApiError>
    where
        U: TryInto<i32>,
        V: TryInto<i32>,
    {
        let success = task_result_count("success", success)?;
        let failed = task_result_count("failed", failed)?;
        let processed = success.checked_add(failed).ok_or_else(|| {
            ApiError::InternalServerError("processed count is out of range".to_string())
        })?;
        Ok(Self {
            processed,
            success,
            failed,
        })
    }

    pub fn processed(self) -> i32 {
        self.processed
    }

    pub fn success(self) -> i32 {
        self.success
    }

    pub fn failed(self) -> i32 {
        self.failed
    }
}

fn task_result_count<T>(name: &str, value: T) -> Result<i32, ApiError>
where
    T: TryInto<i32>,
{
    let value = value
        .try_into()
        .map_err(|_| ApiError::InternalServerError(format!("{name} count is out of range")))?;
    if value < 0 {
        return Err(ApiError::InternalServerError(format!(
            "{name} count must not be negative"
        )));
    }
    Ok(value)
}

impl From<TaskResultCounts> for (i32, i32, i32) {
    fn from(value: TaskResultCounts) -> Self {
        (value.processed, value.success, value.failed)
    }
}

pub use hubuum_domain::TaskId as TaskID;

#[derive(Clone)]
pub struct TaskRecord {
    pub(crate) identity: Option<TaskIdentity>,
    pub(crate) review_target: Option<hubuum_storage_core::StorageTaskReview>,
    pub(crate) discovery_metadata: Option<hubuum_storage_core::StorageTaskMetadata>,
    pub(crate) discovery_state: hubuum_storage_core::StorageTaskDiscoveryState,
    pub(crate) discovery_authorized: bool,
    pub(crate) control: hubuum_storage_core::StorageTaskControl,
    pub(crate) checkpoint: Option<StorageTaskCheckpoint>,
    pub id: i32,
    pub kind: String,
    pub status: String,
    pub submitted_by: Option<i32>,
    pub idempotency_key: Option<String>,
    pub request_hash: Option<String>,
    pub request_payload: Option<serde_json::Value>,
    pub summary: Option<String>,
    pub total_items: i32,
    pub processed_items: i32,
    pub success_items: i32,
    pub failed_items: i32,
    /// Scope snapshot of the submitting token (principal-centric). Captured at
    /// enqueue time so async execution can never exceed the token's scope.
    pub submitted_token_id: Option<i32>,
    pub submitted_token_scoped: bool,
    pub submitted_token_scopes: serde_json::Value,
    pub request_redacted_at: Option<NaiveDateTime>,
    pub started_at: Option<NaiveDateTime>,
    pub finished_at: Option<NaiveDateTime>,
    pub deleted_at: Option<NaiveDateTime>,
    pub deleted_by: Option<i32>,
    pub created_at: NaiveDateTime,
    pub updated_at: NaiveDateTime,
    pub lease_expires_at: Option<NaiveDateTime>,
    pub attempt_count: i32,
    pub initiator_user_id: Option<i32>,
    pub(crate) trace_link: Option<TraceLink>,
}

impl fmt::Debug for TaskRecord {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TaskRecord")
            .field("id", &self.id)
            .field("kind", &self.kind)
            .field("status", &self.status)
            .field("submitted_by", &self.submitted_by)
            .field(
                "idempotency_key",
                &redacted_debug_option(&self.idempotency_key),
            )
            .field("request_hash", &redacted_debug_option(&self.request_hash))
            .field(
                "request_payload",
                &redacted_debug_option(&self.request_payload),
            )
            .field("summary", &self.summary)
            .field("total_items", &self.total_items)
            .field("processed_items", &self.processed_items)
            .field("success_items", &self.success_items)
            .field("failed_items", &self.failed_items)
            .field("submitted_token_id", &self.submitted_token_id)
            .field("submitted_token_scoped", &self.submitted_token_scoped)
            .field("submitted_token_scopes", &REDACTED_DEBUG_VALUE)
            .field("request_redacted_at", &self.request_redacted_at)
            .field("started_at", &self.started_at)
            .field("finished_at", &self.finished_at)
            .field("deleted_at", &self.deleted_at)
            .field("deleted_by", &self.deleted_by)
            .field("created_at", &self.created_at)
            .field("updated_at", &self.updated_at)
            .field("has_lease", &self.lease_expires_at.is_some())
            .field("lease_expires_at", &self.lease_expires_at)
            .field("attempt_count", &self.attempt_count)
            .field("initiator_user_id", &self.initiator_user_id)
            .field("has_trace_link", &self.trace_link.is_some())
            .finish()
    }
}

impl TaskRecord {
    /// Carry the authorized task's identity to the adapter even on numeric reads.
    pub(crate) fn read_target(&self) -> Result<StorageTaskReadTarget, ApiError> {
        Ok(StorageTaskReadTarget::new(
            TaskID::new(self.id)?,
            self.identity,
        ))
    }

    // Retained results can include identifiers and errors from multiple collections.
    // Check the original boundary before even looking up the result page or its totals.
    pub(crate) fn require_artifact_scope(
        &self,
        scopes: Option<&TokenScope>,
    ) -> Result<(), ApiError> {
        if let Some(reader) = scopes
            && (!self.submitted_token_scoped
                || !reader.covers(&TokenScope::from_snapshot_json(
                    &self.submitted_token_scopes,
                )?))
        {
            return Err(ApiError::Forbidden(
                "Stored results require a token covering the submitting token's scope".into(),
            ));
        }
        Ok(())
    }

    pub(crate) fn worker_provenance(&self) -> MutationProvenance {
        MutationProvenance::worker(
            self.initiator_user_id.map(|initiator_user_id| {
                hubuum_domain::PrincipalId::new(initiator_user_id)
                    .expect("persisted task initiator id must be positive")
            }),
            hubuum_domain::TaskId::new(self.id).expect("persisted task id must be positive"),
        )
    }
}

#[derive(Clone)]
pub struct TaskEventRecord {
    pub(crate) logical_identity: Option<StorageIdentityEvidence>,
    pub id: i64,
    pub task_id: i32,
    pub event_type: String,
    pub message: String,
    pub data: Option<serde_json::Value>,
    pub created_at: NaiveDateTime,
    pub actor_user_id: Option<i32>,
    pub actor_kind: String,
    pub initiator_user_id: Option<i32>,
    pub provenance_task_id: Option<i32>,
}

pub struct NewTaskEventRecord {
    pub event_type: String,
    pub message: String,
    pub data: Option<serde_json::Value>,
}

/// Backend-neutral application projection of one persisted import result.
#[derive(Clone)]
pub struct ImportTaskResultRecord {
    pub id: i32,
    pub task_id: i32,
    pub item_ref: Option<String>,
    pub entity_kind: String,
    pub action: String,
    pub identifier: Option<String>,
    pub outcome: String,
    pub error: Option<String>,
    pub details: Option<serde_json::Value>,
    pub created_at: NaiveDateTime,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
pub struct TaskProgress {
    pub total_items: i32,
    pub processed_items: i32,
    pub success_items: i32,
    pub failed_items: i32,
    /// Present on current servers. Older task responses contain only the item counters.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observation: Option<TaskProgressObservation>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
pub struct TaskProgressObservation {
    /// UTC time of the most recent persisted task-row update.
    updated_at: DateTime<Utc>,
    #[serde(flatten)]
    activity: TaskActivity,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
#[serde(tag = "phase", rename_all = "snake_case")]
pub enum TaskActivity {
    Waiting {
        wait_reason: TaskWaitReason,
        #[serde(skip_serializing_if = "Option::is_none")]
        wait_operation: Option<TaskWaitOperation>,
    },
    Validating,
    Processing,
    /// A stop was requested and the task still holds an active status.
    CancellationPending,
    Finished,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum TaskWaitReason {
    AwaitingClaim,
    /// The executor released its lease and a fenced continuation must resume it.
    AwaitingResume,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum TaskWaitOperation {
    ArchiveRetrieval,
    WarmSourceRetirement,
    WarmMigrationSourceRetirement,
}

impl TaskActivity {
    fn from_status(
        status: TaskStatus,
        cancellation_requested: bool,
        wait_operation: Option<TaskWaitOperation>,
    ) -> Self {
        match status {
            TaskStatus::Queued => Self::Waiting {
                wait_reason: TaskWaitReason::AwaitingClaim,
                wait_operation: None,
            },
            TaskStatus::Waiting => Self::Waiting {
                wait_reason: TaskWaitReason::AwaitingResume,
                wait_operation,
            },
            TaskStatus::Validating | TaskStatus::Running if cancellation_requested => {
                Self::CancellationPending
            }
            TaskStatus::Validating => Self::Validating,
            TaskStatus::Running => Self::Processing,
            TaskStatus::Succeeded
            | TaskStatus::PartiallySucceeded
            | TaskStatus::Failed
            | TaskStatus::Cancelled => Self::Finished,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
pub struct TaskLinks {
    pub task: String,
    pub events: String,
    pub import: Option<String>,
    pub import_results: Option<String>,
    pub export: Option<String>,
    pub export_output: Option<String>,
    /// Stable result URL for a visible archive query. Download rechecks source authority.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub archive_output: Option<String>,
    pub backup: Option<String>,
    pub backup_output: Option<String>,
}

impl TaskLinks {
    pub(crate) fn archive_output(identity: TaskIdentity) -> String {
        format!("/api/v1/archive-queries/{identity}/output")
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
pub struct ImportTaskDetails {
    pub retained: Option<RetainedImportDetails>,
    pub results_url: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExportTaskDetails {
    retained: Option<RetainedExportDetails>,
    output_url: String,
    state: ExportTaskOutputState,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ExportTaskOutputState {
    Missing,
    Expired {
        expires_at: NaiveDateTime,
    },
    Available {
        expires_at: NaiveDateTime,
        template_name: Option<String>,
        content_type: String,
        warning_count: i32,
        truncated: bool,
        total_duration_ms: i32,
        query_duration_ms: i32,
        hydration_duration_ms: i32,
        render_duration_ms: i32,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
struct ExportTaskDetailsWire {
    retained: Option<RetainedExportDetails>,
    output_url: String,
    output_available: bool,
    /// True when output was produced but has since passed its retention window. Distinguishes an
    /// expired export from one that was never generated (both have `output_available = false`).
    output_expired: bool,
    /// UTC, serialized without an offset for compatibility.
    output_expires_at: Option<NaiveDateTime>,
    template_name: Option<String>,
    output_content_type: Option<String>,
    warning_count: Option<i32>,
    truncated: Option<bool>,
    total_duration_ms: Option<i32>,
    query_duration_ms: Option<i32>,
    hydration_duration_ms: Option<i32>,
    render_duration_ms: Option<i32>,
}

impl ExportTaskDetails {
    fn apply_retained_metadata(
        &mut self,
        output: &TaskOutputMetadata,
        retained: RetainedExportDetails,
    ) {
        if matches!(self.state, ExportTaskOutputState::Missing)
            && let TaskOutputMetadata::Produced { expires_at } = output
        {
            self.state = ExportTaskOutputState::Expired {
                expires_at: expires_at.naive_utc(),
            };
        }
        self.retained = Some(retained);
    }

    fn from_lookup(
        output_url: String,
        output: ExportOutputLookup<&ExportTaskOutputSummary>,
    ) -> Self {
        let state = match output {
            ExportOutputLookup::Available(summary) => ExportTaskOutputState::Available {
                expires_at: summary.output_expires_at,
                template_name: summary.template_name.clone(),
                content_type: summary.content_type.clone(),
                warning_count: summary.warning_count,
                truncated: summary.truncated,
                total_duration_ms: summary.total_duration_ms,
                query_duration_ms: summary.query_duration_ms,
                hydration_duration_ms: summary.hydration_duration_ms,
                render_duration_ms: summary.render_duration_ms,
            },
            ExportOutputLookup::Expired { expires_at } => {
                ExportTaskOutputState::Expired { expires_at }
            }
            ExportOutputLookup::Missing => ExportTaskOutputState::Missing,
        };
        Self {
            output_url,
            state,
            retained: None,
        }
    }

    #[must_use]
    pub fn state(&self) -> ExportTaskOutputStatus<'_> {
        match &self.state {
            ExportTaskOutputState::Missing => ExportTaskOutputStatus::Missing,
            ExportTaskOutputState::Expired { expires_at } => {
                ExportTaskOutputStatus::Expired { expires_at }
            }
            ExportTaskOutputState::Available {
                expires_at,
                template_name,
                content_type,
                warning_count,
                truncated,
                total_duration_ms,
                query_duration_ms,
                hydration_duration_ms,
                render_duration_ms,
            } => ExportTaskOutputStatus::Available {
                expires_at,
                template_name: template_name.as_deref(),
                content_type,
                warning_count: *warning_count,
                truncated: *truncated,
                total_duration_ms: *total_duration_ms,
                query_duration_ms: *query_duration_ms,
                hydration_duration_ms: *hydration_duration_ms,
                render_duration_ms: *render_duration_ms,
            },
        }
    }

    fn into_wire(self) -> ExportTaskDetailsWire {
        let mut wire = ExportTaskDetailsWire {
            retained: self.retained,
            output_url: self.output_url,
            output_available: false,
            output_expired: false,
            output_expires_at: None,
            template_name: None,
            output_content_type: None,
            warning_count: None,
            truncated: None,
            total_duration_ms: None,
            query_duration_ms: None,
            hydration_duration_ms: None,
            render_duration_ms: None,
        };
        match self.state {
            ExportTaskOutputState::Missing => {}
            ExportTaskOutputState::Expired { expires_at } => {
                wire.output_expired = true;
                wire.output_expires_at = Some(expires_at);
            }
            ExportTaskOutputState::Available {
                expires_at,
                template_name,
                content_type,
                warning_count,
                truncated,
                total_duration_ms,
                query_duration_ms,
                hydration_duration_ms,
                render_duration_ms,
            } => {
                wire.output_available = true;
                wire.output_expires_at = Some(expires_at);
                wire.template_name = template_name;
                wire.output_content_type = Some(content_type);
                wire.warning_count = Some(warning_count);
                wire.truncated = Some(truncated);
                wire.total_duration_ms = Some(total_duration_ms);
                wire.query_duration_ms = Some(query_duration_ms);
                wire.hydration_duration_ms = Some(hydration_duration_ms);
                wire.render_duration_ms = Some(render_duration_ms);
            }
        }
        wire
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExportTaskOutputStatus<'a> {
    Missing,
    Expired {
        expires_at: &'a NaiveDateTime,
    },
    Available {
        expires_at: &'a NaiveDateTime,
        template_name: Option<&'a str>,
        content_type: &'a str,
        warning_count: i32,
        truncated: bool,
        total_duration_ms: i32,
        query_duration_ms: i32,
        hydration_duration_ms: i32,
        render_duration_ms: i32,
    },
}

impl Serialize for ExportTaskDetails {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        self.clone().into_wire().serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for ExportTaskDetails {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let wire = ExportTaskDetailsWire::deserialize(deserializer)?;
        let state = match (wire.output_available, wire.output_expired) {
            (false, false)
                if wire.output_expires_at.is_none()
                    && wire.template_name.is_none()
                    && wire.output_content_type.is_none()
                    && wire.warning_count.is_none()
                    && wire.truncated.is_none()
                    && wire.total_duration_ms.is_none()
                    && wire.query_duration_ms.is_none()
                    && wire.hydration_duration_ms.is_none()
                    && wire.render_duration_ms.is_none() =>
            {
                ExportTaskOutputState::Missing
            }
            (false, true)
                if wire.template_name.is_none()
                    && wire.output_content_type.is_none()
                    && wire.warning_count.is_none()
                    && wire.truncated.is_none()
                    && wire.total_duration_ms.is_none()
                    && wire.query_duration_ms.is_none()
                    && wire.hydration_duration_ms.is_none()
                    && wire.render_duration_ms.is_none() =>
            {
                ExportTaskOutputState::Expired {
                    expires_at: wire.output_expires_at.ok_or_else(|| {
                        serde::de::Error::custom("expired export output requires an expiry")
                    })?,
                }
            }
            (true, false) => ExportTaskOutputState::Available {
                expires_at: wire.output_expires_at.ok_or_else(|| {
                    serde::de::Error::custom("available export output requires an expiry")
                })?,
                template_name: wire.template_name,
                content_type: wire.output_content_type.ok_or_else(|| {
                    serde::de::Error::custom("available export output requires a content type")
                })?,
                warning_count: wire.warning_count.ok_or_else(|| {
                    serde::de::Error::custom("available export output requires a warning count")
                })?,
                truncated: wire.truncated.ok_or_else(|| {
                    serde::de::Error::custom("available export output requires truncation state")
                })?,
                total_duration_ms: wire.total_duration_ms.ok_or_else(|| {
                    serde::de::Error::custom("available export output requires total duration")
                })?,
                query_duration_ms: wire.query_duration_ms.ok_or_else(|| {
                    serde::de::Error::custom("available export output requires query duration")
                })?,
                hydration_duration_ms: wire.hydration_duration_ms.ok_or_else(|| {
                    serde::de::Error::custom("available export output requires hydration duration")
                })?,
                render_duration_ms: wire.render_duration_ms.ok_or_else(|| {
                    serde::de::Error::custom("available export output requires render duration")
                })?,
            },
            _ => {
                return Err(serde::de::Error::custom(
                    "export output state and metadata are inconsistent",
                ));
            }
        };
        Ok(Self {
            output_url: wire.output_url,
            retained: wire.retained,
            state,
        })
    }
}

impl PartialSchema for ExportTaskDetails {
    fn schema() -> utoipa::openapi::RefOr<utoipa::openapi::schema::Schema> {
        ExportTaskDetailsWire::schema()
    }
}

impl ToSchema for ExportTaskDetails {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupTaskDetails {
    retained: Option<RetainedBackupDetails>,
    output_url: String,
    state: BackupTaskOutputState,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum BackupTaskOutputState {
    Missing,
    Expired {
        expires_at: NaiveDateTime,
    },
    Available {
        expires_at: NaiveDateTime,
        byte_size: i64,
        sha256: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
struct BackupTaskDetailsWire {
    retained: Option<RetainedBackupDetails>,
    output_url: String,
    output_available: bool,
    output_expired: bool,
    /// UTC, serialized without an offset for compatibility.
    output_expires_at: Option<NaiveDateTime>,
    byte_size: Option<i64>,
    sha256: Option<String>,
}

impl BackupTaskDetails {
    fn apply_retained_metadata(
        &mut self,
        output: &TaskOutputMetadata,
        retained: RetainedBackupDetails,
    ) {
        if matches!(self.state, BackupTaskOutputState::Missing)
            && let TaskOutputMetadata::Produced { expires_at } = output
        {
            self.state = BackupTaskOutputState::Expired {
                expires_at: expires_at.naive_utc(),
            };
        }
        self.retained = Some(retained);
    }

    fn from_lookup(
        output_url: String,
        output: BackupOutputLookup<&BackupTaskOutputSummary>,
    ) -> Self {
        let state = match output {
            BackupOutputLookup::Available(summary) => BackupTaskOutputState::Available {
                expires_at: summary.output_expires_at,
                byte_size: summary.byte_size,
                sha256: summary.sha256.clone(),
            },
            BackupOutputLookup::Expired { expires_at } => {
                BackupTaskOutputState::Expired { expires_at }
            }
            BackupOutputLookup::Missing => BackupTaskOutputState::Missing,
        };
        Self {
            output_url,
            state,
            retained: None,
        }
    }

    #[must_use]
    pub fn state(&self) -> BackupTaskOutputStatus<'_> {
        match &self.state {
            BackupTaskOutputState::Missing => BackupTaskOutputStatus::Missing,
            BackupTaskOutputState::Expired { expires_at } => {
                BackupTaskOutputStatus::Expired { expires_at }
            }
            BackupTaskOutputState::Available {
                expires_at,
                byte_size,
                sha256,
            } => BackupTaskOutputStatus::Available {
                expires_at,
                byte_size: *byte_size,
                sha256,
            },
        }
    }

    fn into_wire(self) -> BackupTaskDetailsWire {
        let mut wire = BackupTaskDetailsWire {
            retained: self.retained,
            output_url: self.output_url,
            output_available: false,
            output_expired: false,
            output_expires_at: None,
            byte_size: None,
            sha256: None,
        };
        match self.state {
            BackupTaskOutputState::Missing => {}
            BackupTaskOutputState::Expired { expires_at } => {
                wire.output_expired = true;
                wire.output_expires_at = Some(expires_at);
            }
            BackupTaskOutputState::Available {
                expires_at,
                byte_size,
                sha256,
            } => {
                wire.output_available = true;
                wire.output_expires_at = Some(expires_at);
                wire.byte_size = Some(byte_size);
                wire.sha256 = Some(sha256);
            }
        }
        wire
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackupTaskOutputStatus<'a> {
    Missing,
    Expired {
        expires_at: &'a NaiveDateTime,
    },
    Available {
        expires_at: &'a NaiveDateTime,
        byte_size: i64,
        sha256: &'a str,
    },
}

impl Serialize for BackupTaskDetails {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        self.clone().into_wire().serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for BackupTaskDetails {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let wire = BackupTaskDetailsWire::deserialize(deserializer)?;
        let state = match (wire.output_available, wire.output_expired) {
            (false, false)
                if wire.output_expires_at.is_none()
                    && wire.byte_size.is_none()
                    && wire.sha256.is_none() =>
            {
                BackupTaskOutputState::Missing
            }
            (false, true) if wire.byte_size.is_none() && wire.sha256.is_none() => {
                BackupTaskOutputState::Expired {
                    expires_at: wire.output_expires_at.ok_or_else(|| {
                        serde::de::Error::custom("expired backup output requires an expiry")
                    })?,
                }
            }
            (true, false) => BackupTaskOutputState::Available {
                expires_at: wire.output_expires_at.ok_or_else(|| {
                    serde::de::Error::custom("available backup output requires an expiry")
                })?,
                byte_size: wire.byte_size.ok_or_else(|| {
                    serde::de::Error::custom("available backup output requires a byte size")
                })?,
                sha256: wire.sha256.ok_or_else(|| {
                    serde::de::Error::custom("available backup output requires a digest")
                })?,
            },
            _ => {
                return Err(serde::de::Error::custom(
                    "backup output state and metadata are inconsistent",
                ));
            }
        };
        Ok(Self {
            output_url: wire.output_url,
            retained: wire.retained,
            state,
        })
    }
}

impl PartialSchema for BackupTaskDetails {
    fn schema() -> utoipa::openapi::RefOr<utoipa::openapi::schema::Schema> {
        BackupTaskDetailsWire::schema()
    }
}

impl ToSchema for BackupTaskDetails {}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TaskDiscoveryTarget {
    Collection {
        collection_id: crate::models::CollectionID,
    },
    Class {
        class_id: crate::models::HubuumClassID,
    },
    Object {
        class_id: Option<crate::models::HubuumClassID>,
        object_id: crate::models::HubuumObjectID,
    },
    ClassRelation {
        relation_id: crate::models::HubuumClassRelationID,
    },
    ObjectRelation {
        relation_id: crate::models::HubuumObjectRelationID,
    },
}
impl From<hubuum_storage_core::TaskExplicitTarget> for TaskDiscoveryTarget {
    fn from(value: hubuum_storage_core::TaskExplicitTarget) -> Self {
        use hubuum_storage_core::TaskExplicitTarget as T;
        match value {
            T::Collection { collection_id } => Self::Collection { collection_id },
            T::Class { class_id } => Self::Class { class_id },
            T::Object {
                class_id,
                object_id,
            } => Self::Object {
                class_id,
                object_id,
            },
            T::ClassRelation { relation_id } => Self::ClassRelation { relation_id },
            T::ObjectRelation { relation_id } => Self::ObjectRelation { relation_id },
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct SchemaProfileTaskDetails {
    pub class_id: Option<hubuum_domain::ClassId>,
    pub output_url: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
pub struct SchemaTaskDetails {
    pub class_id: Option<crate::models::HubuumClassID>,
    pub schema_revision: Option<hubuum_domain::SchemaRevision>,
    #[schema(value_type = Option<crate::models::schema_evolution::SchemaWorkKind>)]
    pub work_kind: Option<hubuum_storage_core::StorageSchemaWorkKind>,
    #[schema(value_type = Option<crate::models::schema_evolution::SchemaWorkStatus>)]
    pub work_status: Option<hubuum_storage_core::StorageSchemaWorkStatus>,
    pub results_url: Option<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
pub struct RebuildTaskDetails {
    pub class_id: Option<crate::models::HubuumClassID>,
    pub computation_revision: Option<i64>,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
pub struct RemoteCallTaskDetails {
    pub remote_target_id: Option<crate::models::RemoteTargetID>,
    pub target: Option<TaskDiscoveryTarget>,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
pub struct RetainedImportDetails {
    pub dry_run: Option<bool>,
    #[schema(value_type = Option<crate::models::ImportAtomicity>)]
    pub atomicity: Option<hubuum_storage_core::TaskImportAtomicity>,
    #[schema(value_type = Option<crate::models::ImportCollisionPolicy>)]
    pub collision_policy: Option<hubuum_storage_core::TaskImportCollisionPolicy>,
    #[schema(value_type = Option<crate::models::ImportPermissionPolicy>)]
    pub permission_policy: Option<hubuum_storage_core::TaskImportPermissionPolicy>,
    pub has_failed_items: Option<bool>,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum TaskOutputDiscoveryState {
    Available,
    Expired,
    NotProduced,
    Unknown,
}
impl From<hubuum_storage_core::TaskOutputState> for TaskOutputDiscoveryState {
    fn from(value: hubuum_storage_core::TaskOutputState) -> Self {
        use hubuum_storage_core::TaskOutputState as S;
        match value {
            S::Available => Self::Available,
            S::Expired => Self::Expired,
            S::NotProduced => Self::NotProduced,
            S::Unknown => Self::Unknown,
        }
    }
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
pub struct RetainedExportDetails {
    #[schema(value_type = Option<crate::models::ExportScopeKind>)]
    pub scope_kind: Option<hubuum_storage_core::TaskExportScopeKind>,
    pub target: Option<TaskDiscoveryTarget>,
    pub template_id: Option<crate::models::ExportTemplateID>,
    #[schema(value_type = Option<crate::models::ExportMissingDataPolicy>)]
    pub missing_data_policy: Option<hubuum_storage_core::TaskExportMissingDataPolicy>,
    pub max_items: Option<u64>,
    pub max_output_bytes: Option<u64>,
    pub warning_count: Option<i32>,
    pub truncated: Option<bool>,
    pub output_state: TaskOutputDiscoveryState,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
pub struct RetainedBackupDetails {
    pub include_history: Option<bool>,
    pub output_state: TaskOutputDiscoveryState,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskDetails {
    Import(ImportTaskDetails),
    Export(ExportTaskDetails),
    Backup(BackupTaskDetails),
    SchemaValidation(SchemaTaskDetails),
    SchemaProfiling(SchemaProfileTaskDetails),
    Reindex(RebuildTaskDetails),
    RemoteCall(RemoteCallTaskDetails),
}

impl TaskDetails {
    #[must_use]
    pub const fn as_import(&self) -> Option<&ImportTaskDetails> {
        match self {
            Self::Import(details) => Some(details),
            _ => None,
        }
    }

    #[must_use]
    pub const fn as_export(&self) -> Option<&ExportTaskDetails> {
        match self {
            Self::Export(details) => Some(details),
            _ => None,
        }
    }

    #[must_use]
    pub const fn as_backup(&self) -> Option<&BackupTaskDetails> {
        match self {
            Self::Backup(details) => Some(details),
            _ => None,
        }
    }

    #[must_use]
    pub fn into_import(self) -> Option<ImportTaskDetails> {
        match self {
            Self::Import(details) => Some(details),
            _ => None,
        }
    }

    #[must_use]
    pub fn into_export(self) -> Option<ExportTaskDetails> {
        match self {
            Self::Export(details) => Some(details),
            _ => None,
        }
    }

    #[must_use]
    pub fn into_backup(self) -> Option<BackupTaskDetails> {
        match self {
            Self::Backup(details) => Some(details),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
#[serde(deny_unknown_fields)]
struct TaskDetailsWire {
    import: Option<ImportTaskDetails>,
    export: Option<ExportTaskDetails>,
    backup: Option<BackupTaskDetails>,
    schema_validation: Option<SchemaTaskDetails>,
    #[serde(skip_serializing_if = "Option::is_none")]
    schema_profiling: Option<SchemaProfileTaskDetails>,
    reindex: Option<RebuildTaskDetails>,
    remote_call: Option<RemoteCallTaskDetails>,
}

impl Serialize for TaskDetails {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let wire = match self {
            Self::Import(details) => TaskDetailsWire {
                import: Some(details.clone()),
                export: None,
                backup: None,
                ..Default::default()
            },
            Self::Export(details) => TaskDetailsWire {
                import: None,
                export: Some(details.clone()),
                backup: None,
                ..Default::default()
            },
            Self::Backup(details) => TaskDetailsWire {
                import: None,
                export: None,
                backup: Some(details.clone()),
                ..Default::default()
            },
            Self::SchemaProfiling(details) => TaskDetailsWire {
                schema_profiling: Some(details.clone()),
                ..Default::default()
            },
            Self::SchemaValidation(details) => TaskDetailsWire {
                schema_validation: Some(details.clone()),
                ..Default::default()
            },
            Self::Reindex(details) => TaskDetailsWire {
                reindex: Some(details.clone()),
                ..Default::default()
            },
            Self::RemoteCall(details) => TaskDetailsWire {
                remote_call: Some(details.clone()),
                ..Default::default()
            },
        };
        wire.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for TaskDetails {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let wire = TaskDetailsWire::deserialize(deserializer)?;
        let mut details = Vec::new();
        if let Some(v) = wire.import {
            details.push(Self::Import(v));
        }
        if let Some(v) = wire.export {
            details.push(Self::Export(v));
        }
        if let Some(v) = wire.backup {
            details.push(Self::Backup(v));
        }
        if let Some(v) = wire.schema_profiling {
            details.push(Self::SchemaProfiling(v));
        }
        if let Some(v) = wire.schema_validation {
            details.push(Self::SchemaValidation(v));
        }
        if let Some(v) = wire.reindex {
            details.push(Self::Reindex(v));
        }
        if let Some(v) = wire.remote_call {
            details.push(Self::RemoteCall(v));
        }
        if details.len() != 1 {
            return Err(serde::de::Error::custom(
                "task details must contain exactly one detail kind",
            ));
        }
        Ok(details.remove(0))
    }
}

impl PartialSchema for TaskDetails {
    fn schema() -> utoipa::openapi::RefOr<utoipa::openapi::schema::Schema> {
        TaskDetailsWire::schema()
    }
}

impl ToSchema for TaskDetails {}

/// Conservative dispatch evidence. An in-flight request can already have
/// affected the remote system even when no HTTP response was received.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum TaskRemoteSideEffectState {
    NotSent,
    PossiblySent,
    LegacyUnknown,
}

/// Retained output status at task discovery time. Downloads recheck source access.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum ArchiveResultAvailability {
    Unknown,
    NotProduced,
    Available { expires_at: DateTime<Utc> },
    Expired { expires_at: DateTime<Utc> },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
pub struct TaskResponse {
    /// Stable UUID captured for this task. Omitted when the correspondence is unknown.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, format = Uuid)]
    pub task_identity: Option<TaskIdentity>,
    /// Present when the archive query's discovery metadata is visible.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub archive_result: Option<ArchiveResultAvailability>,
    /// Shared review state. Reading a task never acknowledges it.
    #[serde(default)]
    pub acknowledged: bool,
    pub remote_side_effect_state: Option<TaskRemoteSideEffectState>,
    /// UTC, serialized without an offset for compatibility.
    pub cancel_requested_at: Option<NaiveDateTime>,
    pub cancel_requested_by: Option<i32>,
    pub cancel_reason: Option<String>,
    /// UTC, serialized without an offset for compatibility.
    pub execution_deadline_at: Option<NaiveDateTime>,
    pub terminal_reason: Option<String>,
    /// Items without a committed result; authoritative for a terminal task.
    pub unattempted_items: i32,
    pub id: i32,
    pub kind: TaskKind,
    pub status: TaskStatus,
    pub submitted_by: Option<i32>,
    /// UTC, serialized without an offset for compatibility.
    pub created_at: NaiveDateTime,
    /// UTC, serialized without an offset for compatibility.
    pub started_at: Option<NaiveDateTime>,
    /// UTC, serialized without an offset for compatibility.
    pub finished_at: Option<NaiveDateTime>,
    pub progress: TaskProgress,
    pub summary: Option<String>,
    /// UTC, serialized without an offset for compatibility.
    pub request_redacted_at: Option<NaiveDateTime>,
    pub links: TaskLinks,
    pub details: Option<TaskDetails>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, ToSchema)]
pub struct TaskEventResponse {
    pub id: i64,
    pub task_id: i32,
    pub event_type: String,
    pub message: String,
    pub data: Option<serde_json::Value>,
    /// UTC, serialized without an offset for compatibility.
    pub created_at: NaiveDateTime,
    pub provenance: Provenance,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, ToSchema)]
pub struct ImportTaskResultResponse {
    pub id: i32,
    pub task_id: i32,
    pub item_ref: Option<String>,
    pub entity_kind: String,
    pub action: String,
    pub identifier: Option<String>,
    pub outcome: String,
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observed_revision: Option<ResourceRevision>,
    pub details: Option<serde_json::Value>,
    pub created_at: NaiveDateTime,
}

/// Backend-neutral application projection of a retained export output.
pub struct ExportTaskOutput {
    pub artifact_reference: Option<hubuum_storage_core::artifacts::ArtifactReference>,
    pub content_type: String,
    pub json_output: Option<serde_json::Value>,
    pub text_output: Option<String>,
    pub meta_json: serde_json::Value,
    pub warnings_json: serde_json::Value,
    pub truncated: bool,
}

/// Outcome of looking up an export task's stored output.
///
/// Retention can lapse before the cleanup job purges the row, so a present-but-expired output is
/// distinct from one that never existed. Callers map `Expired` to `410 Gone` and `Missing` to
/// `404 Not Found` rather than collapsing both into a 404 that looks like data loss.
#[derive(Debug, Clone)]
pub enum ExportOutputLookup<T> {
    Available(T),
    Expired { expires_at: NaiveDateTime },
    Missing,
}

impl<T> ExportOutputLookup<T> {
    /// Borrow the contained value, mirroring `Option::as_ref`.
    pub fn as_ref(&self) -> ExportOutputLookup<&T> {
        match self {
            ExportOutputLookup::Available(value) => ExportOutputLookup::Available(value),
            ExportOutputLookup::Expired { expires_at } => ExportOutputLookup::Expired {
                expires_at: *expires_at,
            },
            ExportOutputLookup::Missing => ExportOutputLookup::Missing,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ExportTaskOutputSummary {
    pub task_id: i32,
    pub template_name: Option<String>,
    pub content_type: String,
    pub warning_count: i32,
    pub truncated: bool,
    pub output_expires_at: NaiveDateTime,
    pub total_duration_ms: i32,
    pub query_duration_ms: i32,
    pub hydration_duration_ms: i32,
    pub render_duration_ms: i32,
}

#[derive(Debug, Clone)]
pub struct BackupTaskOutputSummary {
    pub task_id: i32,
    pub byte_size: i64,
    pub sha256: String,
    pub output_expires_at: NaiveDateTime,
}

pub struct BackupTaskOutput {
    pub artifact_reference: Option<hubuum_storage_core::artifacts::ArtifactReference>,
    pub byte_size: i64,
    pub document: Option<Vec<u8>>,
    pub sha256: String,
}

impl TaskRecord {
    pub fn to_response(&self) -> Result<TaskResponse, ApiError> {
        self.to_response_with_outputs(ExportOutputLookup::Missing, BackupOutputLookup::Missing)
    }

    pub fn to_response_with_export_output(
        &self,
        export_output: ExportOutputLookup<&ExportTaskOutputSummary>,
    ) -> Result<TaskResponse, ApiError> {
        self.to_response_with_outputs(export_output, BackupOutputLookup::Missing)
    }

    pub fn to_response_with_backup_output(
        &self,
        backup_output: BackupOutputLookup<&BackupTaskOutputSummary>,
    ) -> Result<TaskResponse, ApiError> {
        self.to_response_with_outputs(ExportOutputLookup::Missing, backup_output)
    }

    pub(crate) fn to_response_with_outputs(
        &self,
        export_output: ExportOutputLookup<&ExportTaskOutputSummary>,
        backup_output: BackupOutputLookup<&BackupTaskOutputSummary>,
    ) -> Result<TaskResponse, ApiError> {
        self.to_response_with_outputs_at(export_output, backup_output, chrono::Utc::now())
    }

    pub(crate) fn to_response_with_outputs_at(
        &self,
        export_output: ExportOutputLookup<&ExportTaskOutputSummary>,
        backup_output: BackupOutputLookup<&BackupTaskOutputSummary>,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<TaskResponse, ApiError> {
        let kind = task_kind_from_db(&self.kind)?;
        let status = TaskStatus::from_db(&self.status)?;
        let task_url = format!("/api/v1/tasks/{}", self.id);
        let import_url = (kind == TaskKind::Import).then(|| format!("/api/v1/imports/{}", self.id));
        let import_results =
            (kind == TaskKind::Import).then(|| format!("/api/v1/imports/{}/results", self.id));
        let export_url = (kind == TaskKind::Export).then(|| format!("/api/v1/exports/{}", self.id));
        let export_output_url =
            (kind == TaskKind::Export).then(|| format!("/api/v1/exports/{}/output", self.id));
        let mut details = match kind {
            TaskKind::Import => import_results.clone().map(|results_url| {
                TaskDetails::Import(ImportTaskDetails {
                    results_url,
                    retained: None,
                })
            }),
            TaskKind::Export => export_output_url.clone().map(|output_url| {
                TaskDetails::Export(ExportTaskDetails::from_lookup(output_url, export_output))
            }),
            TaskKind::Backup => {
                let output_url = format!("/api/v1/backups/{}/output", self.id);
                Some(TaskDetails::Backup(BackupTaskDetails::from_lookup(
                    output_url,
                    backup_output,
                )))
            }
            _ => None,
        };

        if self.discovery_authorized {
            self.enrich_discovery_details(&mut details, now);
        } else {
            details = None;
        }
        let remote_side_effect_state = (kind == TaskKind::RemoteCall).then(|| {
            if matches!(
                self.control.phase(),
                hubuum_storage_core::StorageTaskExecutionPhase::RemoteDispatched { .. }
            ) {
                TaskRemoteSideEffectState::PossiblySent
            } else if self.control.deadline().is_some()
                || (self.started_at.is_none() && self.attempt_count == 0)
            {
                TaskRemoteSideEffectState::NotSent
            } else {
                TaskRemoteSideEffectState::LegacyUnknown
            }
        });
        Ok(TaskResponse {
            task_identity: self.identity,
            archive_result: self.archive_result_availability(now),
            acknowledged: self.control.acknowledged_at().is_some(),
            remote_side_effect_state,
            cancel_requested_at: self
                .control
                .cancellation()
                .map(|value| value.requested_at().naive_utc()),
            cancel_requested_by: self
                .control
                .cancellation()
                .and_then(|value| value.requested_by())
                .map(|id| id.id()),
            cancel_reason: self
                .control
                .cancellation()
                .and_then(|value| value.reason())
                .map(|reason| reason.as_str().to_owned()),
            execution_deadline_at: self.control.deadline().map(|value| value.naive_utc()),
            terminal_reason: self
                .control
                .terminal_reason()
                .map(|reason| reason.as_str().to_owned()),
            unattempted_items: self.total_items.saturating_sub(self.processed_items).max(0),
            id: self.id,
            kind,
            status,
            submitted_by: self.submitted_by,
            created_at: self.created_at,
            started_at: self.started_at,
            finished_at: self.finished_at,
            progress: TaskProgress {
                total_items: self.total_items,
                processed_items: self.processed_items,
                success_items: self.success_items,
                failed_items: self.failed_items,
                observation: Some(TaskProgressObservation {
                    updated_at: self.updated_at.and_utc(),
                    activity: TaskActivity::from_status(
                        status,
                        self.control.cancellation().is_some(),
                        self.wait_operation(kind, status),
                    ),
                }),
            },
            summary: self.summary.clone(),
            request_redacted_at: self.request_redacted_at,
            links: TaskLinks {
                task: task_url.clone(),
                events: format!("{task_url}/events"),
                import: import_url.clone(),
                import_results: import_results.clone(),
                export: export_url,
                export_output: export_output_url.filter(|_| self.discovery_authorized),
                archive_output: self
                    .identity
                    .filter(|_| kind == TaskKind::ArchiveQuery && self.discovery_authorized)
                    .map(TaskLinks::archive_output),
                backup: (kind == TaskKind::Backup).then(|| format!("/api/v1/backups/{}", self.id)),
                backup_output: (kind == TaskKind::Backup)
                    .then(|| format!("/api/v1/backups/{}/output", self.id)),
            },
            details,
        })
    }
}

impl From<TaskEventRecord> for TaskEventResponse {
    fn from(value: TaskEventRecord) -> Self {
        let provenance = StoredProvenance::from_actor_kind(Some(&value.actor_kind))
            .with_actor_user_id(value.actor_user_id)
            .with_initiator_user_id(value.initiator_user_id)
            .with_task_id(value.provenance_task_id)
            .without_names();
        Self {
            id: value.id,
            task_id: value.task_id,
            event_type: value.event_type,
            message: value.message,
            data: value.data,
            created_at: value.created_at,
            provenance,
        }
    }
}

impl TryFrom<Event> for TaskEventRecord {
    type Error = ApiError;

    fn try_from(value: Event) -> Result<Self, Self::Error> {
        let Some(task_id) = value.entity_id else {
            return Err(ApiError::InternalServerError(
                "Task event is missing task id".to_string(),
            ));
        };
        let data = match value.metadata.get("data") {
            Some(serde_json::Value::Null) | None => None,
            Some(data) => Some(data.clone()),
        };

        Ok(Self {
            logical_identity: None,
            id: value.id,
            task_id,
            event_type: value.action,
            message: value.summary,
            data,
            created_at: value.occurred_at,
            actor_user_id: value.actor_user_id,
            actor_kind: value.actor_kind,
            initiator_user_id: value.initiator_user_id,
            provenance_task_id: value.task_id.or(Some(task_id)),
        })
    }
}

impl From<ImportTaskResultRecord> for ImportTaskResultResponse {
    fn from(value: ImportTaskResultRecord) -> Self {
        let mut details = value.details;
        let observed_revision = details
            .as_mut()
            .and_then(serde_json::Value::as_object_mut)
            .and_then(|details| details.remove("observed_revision"))
            .and_then(|revision| serde_json::from_value(revision).ok());
        if details
            .as_ref()
            .and_then(serde_json::Value::as_object)
            .is_some_and(serde_json::Map::is_empty)
        {
            details = None;
        }
        Self {
            id: value.id,
            task_id: value.task_id,
            item_ref: value.item_ref,
            entity_kind: value.entity_kind,
            action: value.action,
            identifier: value.identifier,
            outcome: value.outcome,
            error: value.error,
            observed_revision,
            details,
            created_at: value.created_at,
        }
    }
}

impl CursorPaginated for TaskResponse {
    fn supports_sort(field: &FilterField) -> bool {
        matches!(
            field,
            FilterField::Id
                | FilterField::Kind
                | FilterField::Status
                | FilterField::SubmittedBy
                | FilterField::CreatedAt
                | FilterField::StartedAt
                | FilterField::FinishedAt
        )
    }

    fn cursor_value(&self, field: &FilterField) -> Result<CursorValue, ApiError> {
        match field {
            FilterField::Id => Ok(CursorValue::Integer(self.id as i64)),
            FilterField::Kind => Ok(CursorValue::String(self.kind.as_str().to_string())),
            FilterField::Status => Ok(CursorValue::String(self.status.as_str().to_string())),
            FilterField::SubmittedBy => Ok(match self.submitted_by {
                Some(value) => CursorValue::Integer(value as i64),
                None => CursorValue::Null,
            }),
            FilterField::CreatedAt => Ok(CursorValue::DateTime(self.created_at)),
            FilterField::StartedAt => Ok(match self.started_at {
                Some(value) => CursorValue::DateTime(value),
                None => CursorValue::Null,
            }),
            FilterField::FinishedAt => Ok(match self.finished_at {
                Some(value) => CursorValue::DateTime(value),
                None => CursorValue::Null,
            }),
            _ => Err(ApiError::BadRequest(format!(
                "Unsupported sort field '{}' for tasks",
                field
            ))),
        }
    }

    fn default_sort() -> Vec<SortParam> {
        vec![SortParam {
            field: FilterField::Id,
            descending: false,
        }]
    }

    fn tie_breaker_sort() -> Vec<SortParam> {
        Self::default_sort()
    }
}

impl CursorPaginated for TaskRecord {
    fn supports_sort(field: &FilterField) -> bool {
        TaskResponse::supports_sort(field)
    }

    fn cursor_value(&self, field: &FilterField) -> Result<CursorValue, ApiError> {
        Ok(match field {
            FilterField::Id => CursorValue::Integer(self.id as i64),
            FilterField::Kind => CursorValue::String(self.kind.clone()),
            FilterField::Status => CursorValue::String(self.status.clone()),
            FilterField::SubmittedBy => self
                .submitted_by
                .map(|value| CursorValue::Integer(value as i64))
                .unwrap_or(CursorValue::Null),
            FilterField::CreatedAt => CursorValue::DateTime(self.created_at),
            FilterField::StartedAt => self
                .started_at
                .map(CursorValue::DateTime)
                .unwrap_or(CursorValue::Null),
            FilterField::FinishedAt => self
                .finished_at
                .map(CursorValue::DateTime)
                .unwrap_or(CursorValue::Null),
            _ => {
                return Err(ApiError::BadRequest(format!(
                    "Unsupported sort field '{}' for tasks",
                    field
                )));
            }
        })
    }

    fn default_sort() -> Vec<SortParam> {
        TaskResponse::default_sort()
    }

    fn tie_breaker_sort() -> Vec<SortParam> {
        TaskResponse::tie_breaker_sort()
    }
}

impl CursorPaginated for TaskEventResponse {
    fn supports_sort(field: &FilterField) -> bool {
        matches!(field, FilterField::Id)
    }

    fn cursor_value(&self, field: &FilterField) -> Result<CursorValue, ApiError> {
        match field {
            FilterField::Id => Ok(CursorValue::Integer(self.id)),
            _ => Err(ApiError::BadRequest(format!(
                "Unsupported sort field '{}' for task events",
                field
            ))),
        }
    }

    fn default_sort() -> Vec<SortParam> {
        vec![SortParam {
            field: FilterField::Id,
            descending: false,
        }]
    }

    fn tie_breaker_sort() -> Vec<SortParam> {
        Self::default_sort()
    }
}

impl CursorPaginated for ImportTaskResultResponse {
    fn supports_sort(field: &FilterField) -> bool {
        matches!(field, FilterField::Id)
    }

    fn cursor_value(&self, field: &FilterField) -> Result<CursorValue, ApiError> {
        match field {
            FilterField::Id => Ok(CursorValue::Integer(self.id as i64)),
            _ => Err(ApiError::BadRequest(format!(
                "Unsupported sort field '{}' for import results",
                field
            ))),
        }
    }

    fn default_sort() -> Vec<SortParam> {
        vec![SortParam {
            field: FilterField::Id,
            descending: false,
        }]
    }

    fn tie_breaker_sort() -> Vec<SortParam> {
        Self::default_sort()
    }
}

impl IdAccessor for TaskRecord {
    fn accessor_id(&self) -> i32 {
        self.id
    }
}

impl IdAccessor for TaskID {
    fn accessor_id(&self) -> i32 {
        self.id()
    }
}

impl InstanceAdapter<TaskRecord> for TaskRecord {
    async fn instance_adapter(
        &self,
        _pool: &impl crate::storage::StorageContext,
    ) -> Result<TaskRecord, ApiError> {
        Ok(self.clone())
    }
}

impl InstanceAdapter<TaskRecord> for TaskID {
    async fn instance_adapter(
        &self,
        pool: &impl crate::storage::StorageContext,
    ) -> Result<TaskRecord, ApiError> {
        crate::services::tasks::find_task(pool, *self).await
    }
}

#[async_trait]
impl AuthzTarget for TaskRecord {
    async fn to_resource_ref(
        &self,
        _pool: &impl crate::storage::StorageContext,
    ) -> Result<ResourceRef, ApiError> {
        Ok(ResourceRef::task(self.id, self.submitted_by))
    }
}

#[async_trait]
impl AuthzTarget for TaskID {
    async fn to_resource_ref(
        &self,
        pool: &impl crate::storage::StorageContext,
    ) -> Result<ResourceRef, ApiError> {
        self.instance(pool).await?.to_resource_ref(pool).await
    }
}

/// An idempotent stop request. The optional expected status protects queued-only withdrawals.
#[derive(Debug, Default, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct TaskCancelRequest {
    #[serde(default, deserialize_with = "deserialize_cancel_reason")]
    #[schema(value_type = Option<String>, max_length = 512)]
    reason: Option<hubuum_task_core::TaskCancellationReason>,
    expected_status: Option<TaskStatus>,
}
impl TaskCancelRequest {
    pub(crate) fn reason(&self) -> Option<hubuum_task_core::TaskCancellationReason> {
        self.reason.clone()
    }
    pub(crate) const fn expected_status(&self) -> Option<TaskStatus> {
        self.expected_status
    }
}
fn deserialize_cancel_reason<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<hubuum_task_core::TaskCancellationReason>, D::Error> {
    Option::<String>::deserialize(deserializer)?
        .map(hubuum_task_core::TaskCancellationReason::new)
        .transpose()
        .map_err(serde::de::Error::custom)
}

#[cfg(test)]
mod tests;

impl TaskRecord {
    fn wait_operation(&self, kind: TaskKind, status: TaskStatus) -> Option<TaskWaitOperation> {
        use hubuum_storage_core::{HistoryWarmArchiveTask, HistoryWarmMigrationTask};

        if !self.discovery_authorized || status != TaskStatus::Waiting {
            return None;
        }
        let checkpoint = self.checkpoint.as_ref()?;
        match kind {
            TaskKind::ArchiveQuery => {
                checkpoint.validate_archive_retrieval(self.identity?).ok()?;
                Some(TaskWaitOperation::ArchiveRetrieval)
            }
            TaskKind::HistoryExpiry => {
                let payload = self.request_payload.as_ref()?;
                let (published, operation) =
                    if let Some(task) = HistoryWarmMigrationTask::decode(payload).ok()? {
                        (
                            task.publication_checkpoint().ok()?,
                            TaskWaitOperation::WarmMigrationSourceRetirement,
                        )
                    } else {
                        let task = HistoryWarmArchiveTask::decode(payload).ok()??;
                        (
                            task.publication_checkpoint().ok()?,
                            TaskWaitOperation::WarmSourceRetirement,
                        )
                    };
                (&published == checkpoint).then_some(operation)
            }
            _ => None,
        }
    }

    fn archive_result_availability(&self, now: DateTime<Utc>) -> Option<ArchiveResultAvailability> {
        use hubuum_storage_core::{TaskMetadataDetails, TaskOutputState};

        let TaskMetadataDetails::ArchiveQuery {
            target: Some(_),
            output,
        } = self.discovery_metadata.as_ref()?.details()
        else {
            return None;
        };
        if !self.discovery_authorized {
            return None;
        }
        Some(match *output {
            TaskOutputMetadata::Unknown => ArchiveResultAvailability::Unknown,
            TaskOutputMetadata::NotProduced => ArchiveResultAvailability::NotProduced,
            TaskOutputMetadata::Produced { expires_at } => {
                if output.state(now, self.discovery_state.output_present())
                    == TaskOutputState::Available
                {
                    ArchiveResultAvailability::Available { expires_at }
                } else {
                    ArchiveResultAvailability::Expired { expires_at }
                }
            }
        })
    }

    fn enrich_discovery_details(
        &self,
        details: &mut Option<TaskDetails>,
        now: chrono::DateTime<chrono::Utc>,
    ) {
        use hubuum_storage_core::TaskMetadataDetails as D;
        let Some(metadata) = self.discovery_metadata.as_ref() else {
            return;
        };
        let output_state = |output: &TaskOutputMetadata| {
            TaskOutputDiscoveryState::from(output.state(now, self.discovery_state.output_present()))
        };
        match metadata.details() {
            D::Import {
                dry_run,
                atomicity,
                collision_policy,
                permission_policy,
                has_failed_items,
            } => {
                if let Some(TaskDetails::Import(detail)) = details {
                    detail.retained = Some(RetainedImportDetails {
                        dry_run: *dry_run,
                        atomicity: *atomicity,
                        collision_policy: *collision_policy,
                        permission_policy: *permission_policy,
                        has_failed_items: *has_failed_items,
                    });
                }
            }
            D::Export {
                scope_kind,
                target,
                template_id,
                missing_data_policy,
                max_items,
                max_output_bytes,
                warning_count,
                truncated,
                output,
            } => {
                if let Some(TaskDetails::Export(detail)) = details {
                    detail.apply_retained_metadata(
                        output,
                        RetainedExportDetails {
                            scope_kind: *scope_kind,
                            target: target.map(Into::into),
                            template_id: *template_id,
                            missing_data_policy: *missing_data_policy,
                            max_items: *max_items,
                            max_output_bytes: *max_output_bytes,
                            warning_count: *warning_count,
                            truncated: *truncated,
                            output_state: output_state(output),
                        },
                    );
                }
            }
            D::Backup {
                include_history,
                output,
            } => {
                if let Some(TaskDetails::Backup(detail)) = details {
                    detail.apply_retained_metadata(
                        output,
                        RetainedBackupDetails {
                            include_history: *include_history,
                            output_state: output_state(output),
                        },
                    );
                }
            }
            D::SchemaProfiling { class_id, .. } => {
                *details = Some(TaskDetails::SchemaProfiling(SchemaProfileTaskDetails {
                    class_id: *class_id,
                    output_url: class_id.map(|id| {
                        format!("/api/v1/classes/{}/schema/profiles/{}", id.id(), self.id)
                    }),
                }));
            }
            D::SchemaValidation {
                class_id,
                schema_revision,
                ..
            } => {
                let work = self.discovery_state.schema_work();
                *details = Some(TaskDetails::SchemaValidation(SchemaTaskDetails {
                    class_id: *class_id,
                    schema_revision: *schema_revision,
                    work_kind: work.map(|(kind, _)| kind),
                    work_status: work.map(|(_, status)| status),
                    results_url: work.and_then(|_| {
                        class_id.map(|id| {
                            format!("/api/v1/classes/{}/schema/tasks/{}", id.id(), self.id)
                        })
                    }),
                }));
            }
            D::HistoryExpiry { .. } | D::ArchiveQuery { .. } => *details = None,
            D::Reindex {
                class_id,
                computation_revision,
            } => {
                *details = Some(TaskDetails::Reindex(RebuildTaskDetails {
                    class_id: *class_id,
                    computation_revision: *computation_revision,
                }))
            }
            D::RemoteCall {
                remote_target_id,
                target,
            } => {
                *details = Some(TaskDetails::RemoteCall(RemoteCallTaskDetails {
                    remote_target_id: *remote_target_id,
                    target: target.map(Into::into),
                }))
            }
        }
    }
}

#[cfg(test)]
mod discovery_tests {
    use super::*;
    use hubuum_storage_core::{
        StorageTask, StorageTaskKind, StorageTaskMetadata, StorageTaskStatus,
    };
    use rstest::rstest;

    #[rstest]
    #[case(TaskStatus::Queued, false, serde_json::json!({"phase":"waiting","wait_reason":"awaiting_claim"}))]
    #[case(TaskStatus::Waiting, false, serde_json::json!({"phase":"waiting","wait_reason":"awaiting_resume"}))]
    #[case(TaskStatus::Validating, false, serde_json::json!({"phase":"validating"}))]
    #[case(TaskStatus::Running, false, serde_json::json!({"phase":"processing"}))]
    #[case(TaskStatus::Validating, true, serde_json::json!({"phase":"cancellation_pending"}))]
    #[case(TaskStatus::Running, true, serde_json::json!({"phase":"cancellation_pending"}))]
    #[case(TaskStatus::Cancelled, true, serde_json::json!({"phase":"finished"}))]
    #[case(TaskStatus::Succeeded, false, serde_json::json!({"phase":"finished"}))]
    fn public_progress_activity_matches_persisted_state(
        #[case] status: TaskStatus,
        #[case] cancellation: bool,
        #[case] expected: serde_json::Value,
    ) {
        assert_eq!(
            serde_json::to_value(TaskActivity::from_status(status, cancellation, None)).unwrap(),
            expected
        );
    }

    #[test]
    fn item_only_progress_from_an_older_server_roundtrips() {
        let original = serde_json::json!({
            "total_items": 0, "processed_items": 1, "success_items": 0, "failed_items": 1
        });
        let progress: TaskProgress = serde_json::from_value(original.clone()).unwrap();
        assert_eq!(serde_json::to_value(progress).unwrap(), original);
    }

    #[rstest]
    #[case::available(-1, true, "available")]
    #[case::exact_expiry(0, true, "expired")]
    #[case::removed_before_expiry(-1, false, "expired")]
    fn archive_discovery_preserves_publication_deadline(
        #[case] seconds_from_expiry: i64,
        #[case] present: bool,
        #[case] state: &str,
    ) {
        use hubuum_storage_core::{
            StorageTaskDiscoveryState, TaskExplicitTarget, TaskMetadataDetails,
        };

        let ready_at = Utc::now();
        let expires_at = ready_at + chrono::TimeDelta::hours(48);
        let metadata = StorageTaskMetadata::new(TaskMetadataDetails::ArchiveQuery {
            target: Some(TaskExplicitTarget::Collection {
                collection_id: hubuum_domain::CollectionId::new(1).unwrap(),
            }),
            output: TaskOutputMetadata::Produced { expires_at },
        })
        .unwrap();
        let mut task = StorageTask::builder(
            TaskID::new(42).unwrap(),
            StorageTaskKind::ArchiveQuery,
            StorageTaskStatus::Succeeded,
            ready_at,
            ready_at,
        )
        .started_at(Some(ready_at))
        .finished_at(Some(ready_at))
        .metadata(Some(metadata))
        .try_build()
        .unwrap();
        task.set_discovery_state(StorageTaskDiscoveryState::new(None, present));
        let record = crate::services::tasks::task_from_storage(task).unwrap();
        let observed_at = expires_at + chrono::TimeDelta::seconds(seconds_from_expiry);
        let response = record
            .to_response_with_outputs_at(
                ExportOutputLookup::Missing,
                BackupOutputLookup::Missing,
                observed_at,
            )
            .unwrap();
        assert_eq!(
            serde_json::to_value(response.archive_result).unwrap(),
            serde_json::json!({"state":state,"expires_at":expires_at})
        );
    }

    #[rstest]
    #[case(StorageTaskKind::Import, "import")]
    #[case(StorageTaskKind::Export, "export")]
    #[case(StorageTaskKind::Backup, "backup")]
    #[case(StorageTaskKind::SchemaValidation, "schema_validation")]
    #[case(StorageTaskKind::Reindex, "reindex")]
    #[case(StorageTaskKind::RemoteCall, "remote_call")]
    fn typed_discovery_roundtrips_exactly_one_kind(
        #[case] kind: StorageTaskKind,
        #[case] key: &str,
    ) {
        let now = chrono::Utc::now();
        let task = StorageTask::builder(
            TaskID::new(42).unwrap(),
            kind,
            StorageTaskStatus::Queued,
            now,
            now,
        )
        .metadata(Some(StorageTaskMetadata::unknown(kind)))
        .try_build()
        .unwrap();
        let response = crate::services::tasks::task_from_storage(task)
            .unwrap()
            .to_response()
            .unwrap();
        let value = serde_json::to_value(&response).unwrap();
        assert!(value["details"][key].is_object());
        assert_eq!(
            value["details"]
                .as_object()
                .unwrap()
                .values()
                .filter(|v| !v.is_null())
                .count(),
            1
        );
        assert_eq!(
            serde_json::from_value::<TaskResponse>(value).unwrap(),
            response
        );
    }
}
