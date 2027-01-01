use std::io;
use std::time::Duration;

use chrono::{DateTime, Utc};
use hubuum_budget::{ByteLimit, LimitedWriter};
use hubuum_domain::TaskIdentity;

use super::*;
use crate::{
    HistoryArchiveReceiptScope, StorageTaskKind, StorageTaskTerminalStatus,
    TaskRemoteSideEffectState,
};

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum TaskReceiptOutcome {
    MayExecute,
    Terminal {
        status: StorageTaskTerminalStatus,
        finished_at: DateTime<Utc>,
        remote_side_effect: Option<TaskRemoteSideEffectState>,
    },
    RecoveryUnknown {
        settled_at: DateTime<Utc>,
    },
}

impl TaskReceiptOutcome {
    pub const fn terminal_at(&self) -> Option<DateTime<Utc>> {
        match self {
            Self::MayExecute => None,
            Self::Terminal { finished_at, .. } => Some(*finished_at),
            Self::RecoveryUnknown { settled_at } => Some(*settled_at),
        }
    }
}

#[derive(Clone, Debug)]
pub struct TaskReceiptAdmission {
    lookup: TaskSubmissionLookup,
    task: TaskIdentity,
    incarnation: Uuid,
    admitted_at: DateTime<Utc>,
}

impl TaskReceiptAdmission {
    pub fn new(
        lookup: TaskSubmissionLookup,
        task: TaskIdentity,
        incarnation: Uuid,
        admitted_at: DateTime<Utc>,
    ) -> Result<Self, StorageValidationError> {
        if incarnation.is_nil() {
            return Err(invalid("Task admission incarnation must not be nil"));
        }
        Ok(Self {
            lookup,
            task,
            incarnation,
            admitted_at,
        })
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(try_from = "ReceiptInput")]
pub struct TaskReceipt {
    ticket: TaskAdmissionTicket,
    kind: StorageTaskKind,
    fingerprint: TaskFingerprint,
    admitted_at: DateTime<Utc>,
    policy_revision: TaskRetentionPolicyRevision,
    window_secs: u64,
    details_after_terminal_secs: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    archive_scope: Option<HistoryArchiveReceiptScope>,
    outcome: TaskReceiptOutcome,
}

// Compact JSON for the widest unscoped shape (digest and terminal outcome).
// All strings are ASCII without escaping. The labels below combine independent
// maxima, even though only remote calls can have a side effect. The variants
// without a digest or terminal status omit more bytes than their longer tags add.
// size_tests exercises every shape at maximum field widths.
pub(super) const MAX_UNSCOPED_RECEIPT_BYTES: usize = 379 // field names, quotes and punctuation
    + 4 * 36 // UUIDs
    + 2 * 64 // protected key and request fingerprint
    + 3 * 33 // UTC timestamps with signed six-digit years and nanoseconds
    + 2 * 19 // nonnegative i64 revisions
    + 2 * 10 // durations capped at 100 years, in seconds
    + "schema_validation".len()
    + "canonical_v1".len()
    + "terminal".len()
    + "partially_succeeded".len()
    + "legacy_unknown".len();

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReceiptInput {
    ticket: TaskAdmissionTicket,
    kind: StorageTaskKind,
    fingerprint: TaskFingerprint,
    admitted_at: DateTime<Utc>,
    policy_revision: TaskRetentionPolicyRevision,
    window_secs: u64,
    details_after_terminal_secs: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    archive_scope: Option<HistoryArchiveReceiptScope>,
    outcome: TaskReceiptOutcome,
}

pub(super) fn add_duration(
    at: DateTime<Utc>,
    duration: Duration,
) -> Result<DateTime<Utc>, StorageValidationError> {
    chrono::Duration::from_std(duration)
        .ok()
        .and_then(|duration| at.checked_add_signed(duration))
        .ok_or_else(|| invalid("Task retention deadline overflow"))
}

/// An independently retained key reservation after matching and ownership evidence
/// are erased. Its map key is an HMAC over the original principal and user key.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ErasedReceiptReservation {
    generation: TaskReceiptGeneration,
    expires_at: DateTime<Utc>,
    predecessor_protected: bool,
}

impl ErasedReceiptReservation {
    pub(super) fn from_receipt(receipt: &TaskReceipt) -> Result<Self, StorageValidationError> {
        Ok(Self {
            generation: receipt.reference().generation(),
            predecessor_protected: false,
            expires_at: receipt
                .expires_at()
                .ok_or_else(|| invalid("Only a terminal receipt can be erased"))?,
        })
    }
    pub const fn predecessor_protected(&self) -> bool {
        self.predecessor_protected
    }
    pub(super) fn protect_predecessor(&mut self) {
        self.predecessor_protected = true;
    }
    pub(super) fn covers(&self, old: &Self) -> bool {
        self.generation == old.generation
            && self.expires_at == old.expires_at
            && (!old.predecessor_protected || self.predecessor_protected)
    }

    pub fn resolve_submission(
        &self,
        now: DateTime<Utc>,
    ) -> Result<TaskSubmissionResolution, crate::StorageError> {
        if now >= self.expires_at {
            Ok(TaskSubmissionResolution::ExpiryProtectionRequired(
                self.generation,
            ))
        } else {
            Err(crate::StorageError::idempotency_key_reserved(
                "This idempotency key is reserved through its original window",
            ))
        }
    }
    pub const fn generation(&self) -> TaskReceiptGeneration {
        self.generation
    }
    pub const fn expires_at(&self) -> DateTime<Utc> {
        self.expires_at
    }
}

impl TaskReceipt {
    pub fn admit(
        request: TaskReceiptAdmission,
        policy: &TaskRetentionPolicy,
        revision: TaskControlRevision,
    ) -> Result<Self, StorageValidationError> {
        let ticket = TaskAdmissionTicket::new(
            TaskReceiptReference::new(
                request.lookup.identity().clone(),
                TaskReceiptGeneration::generate(),
                request.task,
            ),
            revision,
            request.incarnation,
            add_duration(request.admitted_at, policy.pending_protection_timeout())?,
        )?;
        Self::from_parts(
            ticket,
            request.lookup.kind(),
            TaskFingerprint::CanonicalV1(request.lookup.canonical().clone()),
            request.admitted_at,
            policy,
            TaskReceiptOutcome::MayExecute,
        )
    }

    /// Adapter construction for validated persisted/backfilled values. The
    /// original admission and terminal clocks must be retained during backfill.
    pub fn from_parts(
        ticket: TaskAdmissionTicket,
        kind: StorageTaskKind,
        fingerprint: TaskFingerprint,
        admitted_at: DateTime<Utc>,
        policy: &TaskRetentionPolicy,
        outcome: TaskReceiptOutcome,
    ) -> Result<Self, StorageValidationError> {
        Self::try_from(ReceiptInput {
            ticket,
            kind,
            fingerprint,
            admitted_at,
            policy_revision: policy.revision(),
            window_secs: policy.deduplication_after_terminal().as_secs(),
            details_after_terminal_secs: policy
                .details_after_terminal()
                .map(|value| value.as_secs()),
            outcome,
            archive_scope: None,
        })
    }

    pub fn with_archive_scope(
        mut self,
        scope: Option<HistoryArchiveReceiptScope>,
    ) -> Result<Self, StorageValidationError> {
        if self.archive_scope == scope {
            return Ok(self);
        }
        if self.archive_scope.is_some() {
            return Err(invalid(
                "Cannot replace an archive receipt's original scope",
            ));
        }
        self.archive_scope = scope;
        self.validate()?;
        Ok(self)
    }

    pub const fn archive_scope(&self) -> Option<HistoryArchiveReceiptScope> {
        self.archive_scope
    }

    pub const fn ticket(&self) -> &TaskAdmissionTicket {
        &self.ticket
    }
    pub const fn reference(&self) -> &TaskReceiptReference {
        self.ticket.receipt()
    }
    pub const fn kind(&self) -> StorageTaskKind {
        self.kind
    }
    pub const fn fingerprint(&self) -> &TaskFingerprint {
        &self.fingerprint
    }
    pub const fn admitted_at(&self) -> DateTime<Utc> {
        self.admitted_at
    }
    pub const fn policy_revision(&self) -> TaskRetentionPolicyRevision {
        self.policy_revision
    }
    pub const fn window(&self) -> Duration {
        Duration::from_secs(self.window_secs)
    }
    pub fn details_after_terminal(&self) -> Option<Duration> {
        self.details_after_terminal_secs.map(Duration::from_secs)
    }
    pub const fn outcome(&self) -> &TaskReceiptOutcome {
        &self.outcome
    }
    pub fn expires_at(&self) -> Option<DateTime<Utc>> {
        self.outcome
            .terminal_at()
            .map(|at| add_duration(at, self.window()).expect("validated receipt deadline"))
    }
    pub fn details_expires_at(&self) -> Option<DateTime<Utc>> {
        self.outcome
            .terminal_at()
            .zip(self.details_after_terminal())
            .map(|(at, duration)| add_duration(at, duration).expect("validated receipt deadline"))
    }
    pub fn expired_projection(&self) -> ExpiredTaskSubmission {
        ExpiredTaskSubmission::new(
            self.reference().task(),
            self.kind,
            self.expires_at(),
            self.reference().submission().principal(),
        )
    }
    pub fn settle(&self, outcome: TaskReceiptOutcome) -> Result<Self, StorageValidationError> {
        if self.outcome != TaskReceiptOutcome::MayExecute && self.outcome != outcome {
            return Err(invalid(
                "Original task terminal outcome and anchor are immutable",
            ));
        }
        let mut next = self.clone();
        next.outcome = outcome;
        next.validate()?;
        Ok(next)
    }
    pub fn covers(&self, previous: &Self) -> bool {
        // Unchanged receipts can compare every field without copying the ticket.
        if self.outcome == previous.outcome {
            return self == previous;
        }
        if previous.outcome != TaskReceiptOutcome::MayExecute {
            return false;
        }
        let mut immutable = self.clone();
        immutable.outcome = TaskReceiptOutcome::MayExecute;
        immutable == *previous
    }
    pub fn encoded_bytes(&self) -> Result<usize, StorageValidationError> {
        // Snapshot decoding validates every receipt. Count the exact compact
        // encoding without allocating and discarding a buffer for each one.
        let mut writer =
            LimitedWriter::new(io::sink(), ByteLimit::new(TASK_CONTROL_MAX_RECEIPT_BYTES));
        serde_json::to_writer(&mut writer, self).map_err(|error| {
            // The sink is infallible. Only the byte budget can reject a write.
            if error.is_io() {
                invalid("Task receipt exceeds its encoded byte bound")
            } else {
                invalid("Task receipt cannot be encoded")
            }
        })?;
        Ok(writer.budget().used())
    }
    fn validate(&self) -> Result<(), StorageValidationError> {
        if self.archive_scope.is_some()
            && (self.kind != StorageTaskKind::ArchiveQuery
                || matches!(self.fingerprint, TaskFingerprint::LegacyUnverifiable))
        {
            return Err(invalid(
                "Only a verifiable archive receipt can retain its source scope",
            ));
        }
        if self.window_secs == 0
            || policy::duration_seconds(self.window()).is_err()
            || self.ticket.protection_deadline() <= self.admitted_at
        {
            return Err(invalid("Invalid task receipt clocks"));
        }
        if let Some(duration) = self.details_after_terminal() {
            policy::duration_seconds(duration)?;
        }
        if let Some(at) = self.outcome.terminal_at() {
            if at < self.admitted_at {
                return Err(invalid("Task terminal anchor precedes admission"));
            }
            add_duration(at, self.window())?;
            if let Some(duration) = self.details_after_terminal() {
                add_duration(at, duration)?;
            }
        }
        if let TaskReceiptOutcome::Terminal {
            remote_side_effect, ..
        } = &self.outcome
            && remote_side_effect.is_some() != (self.kind == StorageTaskKind::RemoteCall)
        {
            return Err(invalid(
                "Remote side-effect knowledge must match the receipt task kind",
            ));
        }
        // Avoid serializing every ordinary receipt again on checkpoint decode.
        // Scope evidence adds a separate object and still needs an exact count.
        if self.archive_scope.is_some()
            || MAX_UNSCOPED_RECEIPT_BYTES > TASK_CONTROL_MAX_RECEIPT_BYTES
        {
            self.encoded_bytes()?;
        }
        Ok(())
    }
}

impl TryFrom<ReceiptInput> for TaskReceipt {
    type Error = StorageValidationError;
    fn try_from(v: ReceiptInput) -> Result<Self, Self::Error> {
        let value = Self {
            ticket: v.ticket,
            kind: v.kind,
            fingerprint: v.fingerprint,
            admitted_at: v.admitted_at,
            policy_revision: v.policy_revision,
            window_secs: v.window_secs,
            details_after_terminal_secs: v.details_after_terminal_secs,
            outcome: v.outcome,
            archive_scope: v.archive_scope,
        };
        value.validate()?;
        Ok(value)
    }
}
