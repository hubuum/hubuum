//! Protected task receipts and bounded, exact-identity detail retention.

use std::time::{Duration, Instant};

use diesel::pg::Pg;
use diesel::prelude::*;
use diesel::sql_types::{BigInt, Bool, Integer, Jsonb, Nullable, Text, Uuid as SqlUuid};
use diesel_async::RunQueryDsl;
use hubuum_domain::{IdentityReference, TaskIdentity};
use hubuum_storage_core::*;
use serde::Deserialize;
use serde_json::Value;
use uuid::Uuid;

use super::task_rows::{TaskRow, identity_expression};
use crate::schema::tasks;
use crate::{PostgresConnection, PostgresRuntime, PostgresStorageError};

mod admission;
pub(crate) mod authority;
mod backfill;
mod expiry;
mod purge;
mod recovery;
pub use admission::activate_task_submission;
pub(crate) use admission::{capture_invocation_on, emit_invocation_on};
pub use backfill::{backfill_task_receipts, list_legacy_task_receipts};
pub use expiry::{expire_task_receipts, select_expired_task_receipts};
pub use purge::{
    list_pending_task_purges, prepare_expired_task_outputs, prepare_task_details_purge,
    purge_task_details_batch,
};
pub use recovery::reapply_task_retention;

const ADMISSION_LOG: &str = "hubuum::task_admission";

/// Round cumulative time once at each boundary so adjacent phases add up.
/// Skip clock reads when the diagnostic filter is disabled.
struct AdmissionClock {
    started: Option<Instant>,
    elapsed_us: u64,
}

impl AdmissionClock {
    fn start() -> Self {
        Self {
            started: tracing::event_enabled!(target: ADMISSION_LOG, tracing::Level::DEBUG)
                .then(Instant::now),
            elapsed_us: 0,
        }
    }

    fn mark(&mut self) -> u64 {
        let Some(started) = self.started else {
            return 0;
        };
        self.advance(started.elapsed())
    }

    fn advance(&mut self, elapsed: Duration) -> u64 {
        let micros = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX);
        let delta = micros.saturating_sub(self.elapsed_us);
        self.elapsed_us += delta;
        delta
    }
}

#[derive(QueryableByName)]
pub(crate) struct MaterialRow {
    #[diesel(sql_type = Jsonb)]
    pub(crate) material: Value,
}

#[derive(QueryableByName)]
struct OptionalMaterialRow {
    #[diesel(sql_type = Nullable<Jsonb>)]
    material: Option<Value>,
}

#[derive(QueryableByName)]
struct ChangedRow {
    #[diesel(sql_type = Bool)]
    changed: bool,
}

#[derive(Deserialize)]
pub(crate) struct ControlHeader {
    pub(crate) revision: TaskControlRevision,
    pub(crate) activation: TaskReceiptActivation,
    pub(crate) policy: Option<TaskRetentionPolicy>,
    pub(crate) receipt_count: u32,
    pub(crate) lineage: Uuid,
    pub(crate) epoch: Uuid,
}

pub(crate) fn decode<T: serde::de::DeserializeOwned>(
    material: Value,
) -> Result<T, PostgresStorageError> {
    serde_json::from_value(material).map_err(|error| {
        PostgresStorageError::invalid_persisted_value("task retention authority", error)
    })
}

pub(crate) fn canonical<T: serde::Serialize>(value: &T) -> Result<String, PostgresStorageError> {
    serde_json::to_string(value)
        .map_err(|_| PostgresStorageError::internal("Cannot encode task retention authority"))
}

pub(crate) async fn read_on(
    connection: &mut PostgresConnection,
) -> Result<ControlHeader, PostgresStorageError> {
    let row = diesel::sql_query("SELECT public.hubuum_task_retention_read() AS material")
        .get_result::<MaterialRow>(connection)
        .await?;
    decode(row.material)
}

/// Acquire before task capacity, domain/class locks, task rows or child rows.
/// Settlement is allowed while application exposure is quarantined.
pub(crate) async fn lock_on(
    connection: &mut PostgresConnection,
) -> Result<ControlHeader, PostgresStorageError> {
    let row = diesel::sql_query("SELECT public.hubuum_task_retention_lock() AS material")
        .get_result::<MaterialRow>(connection)
        .await?;
    decode(row.material)
}

/// Fence the lease against recovery. A concurrent settlement may advance
/// the revision, so the caller cannot use this header to change a receipt.
pub(super) async fn lock_claim_on(
    connection: &mut PostgresConnection,
) -> Result<(), PostgresStorageError> {
    let row = diesel::sql_query("SELECT public.hubuum_task_claim_lock() AS material")
        .get_result::<MaterialRow>(connection)
        .await?;
    decode::<ControlHeader>(row.material)?;
    Ok(())
}

/// A single import holds this writer lock through its only settlement.
/// Recovery, which can advance the revision repeatedly, reads it per task.
pub(super) async fn lock_settlement_on(
    connection: &mut PostgresConnection,
) -> Result<ControlHeader, PostgresStorageError> {
    let row = diesel::sql_query("SELECT public.hubuum_task_settlement_lock() AS material")
        .get_result::<MaterialRow>(connection)
        .await?;
    decode(row.material)
}

pub(crate) async fn task_identity_on(
    connection: &mut PostgresConnection,
    task_id: i32,
) -> Result<TaskIdentity, PostgresStorageError> {
    let evidence = task_identity_evidence_on(connection, task_id).await?;
    task_identity(&evidence)
}

fn task_identity(evidence: &StorageIdentityEvidence) -> Result<TaskIdentity, PostgresStorageError> {
    match evidence.subject() {
        Some(StorageIdentitySubject::Task {
            identity: IdentityReference::Known { identity },
        }) => Ok(identity),
        _ => Err(PostgresStorageError::conflict(
            "Task retention requires a known stable task identity",
        )),
    }
}

pub(crate) async fn task_identity_evidence_on(
    connection: &mut PostgresConnection,
    task_id: i32,
) -> Result<StorageIdentityEvidence, PostgresStorageError> {
    let row =
        diesel::sql_query("SELECT logical_identity AS material FROM public.tasks WHERE id=$1")
            .bind::<Integer, _>(task_id)
            .get_result::<MaterialRow>(connection)
            .await?;
    decode(row.material)
}

pub(crate) enum TaskKeySlot {
    Fresh,
    Receipt(Box<TaskReceipt>),
    Erased(ErasedReceiptReservation),
}

pub(crate) async fn task_key_slot_on(
    connection: &mut PostgresConnection,
    identity: &TaskSubmissionIdentity,
) -> Result<TaskKeySlot, PostgresStorageError> {
    lookup_key_on(connection, identity, KeyLookup::Read).await
}

pub(super) enum KeyLookup {
    Read,
    LockCapacityIfFresh,
}

async fn lookup_key_on(
    connection: &mut PostgresConnection,
    identity: &TaskSubmissionIdentity,
    lookup: KeyLookup,
) -> Result<TaskKeySlot, PostgresStorageError> {
    #[derive(QueryableByName)]
    struct KeySlot {
        #[diesel(sql_type = Nullable<Jsonb>)]
        receipt: Option<Value>,
        #[diesel(sql_type = Nullable<Jsonb>)]
        reservation: Option<Value>,
    }
    // Keep this statement separate from the retention lock. A contender
    // needs a new snapshot after waiting for the previous writer to commit.
    // Materialize both reads once and skip capacity entirely on a replay.
    let statement = match lookup {
        KeyLookup::Read => {
            "SELECT public.hubuum_task_receipt_read($1,$2) AS receipt,
                    public.hubuum_reserved_task_key($2) AS reservation"
        }
        KeyLookup::LockCapacityIfFresh => {
            "WITH slot AS MATERIALIZED (
                 SELECT public.hubuum_task_receipt_read($1,$2) AS receipt,
                        public.hubuum_reserved_task_key($2) AS reservation
             ) SELECT receipt, reservation,
                      CASE WHEN receipt IS NULL AND reservation IS NULL
                           THEN public.hubuum_task_capacity_lock() END
               FROM slot"
        }
    };
    let row = diesel::sql_query(statement)
        .bind::<SqlUuid, _>(Uuid::from_bytes(*identity.principal().as_bytes()))
        .bind::<Text, _>(identity.protected_key().as_str())
        .get_result::<KeySlot>(connection)
        .await?;
    match (row.receipt, row.reservation) {
        (None, None) => Ok(TaskKeySlot::Fresh),
        (Some(receipt), None) => Ok(TaskKeySlot::Receipt(Box::new(decode(receipt)?))),
        (None, Some(reserved)) => Ok(TaskKeySlot::Erased(decode(reserved)?)),
        _ => Err(PostgresStorageError::unavailable(
            "The protected key has conflicting retention records",
        )),
    }
}

pub(crate) async fn receipt_on(
    connection: &mut PostgresConnection,
    identity: &TaskSubmissionIdentity,
) -> Result<Option<TaskReceipt>, PostgresStorageError> {
    match task_key_slot_on(connection, identity).await? {
        TaskKeySlot::Fresh => Ok(None),
        TaskKeySlot::Receipt(receipt) => Ok(Some(*receipt)),
        TaskKeySlot::Erased(_) => Err(PostgresStorageError::idempotency_key_reserved(
            "The original receipt matching material has been erased",
        )),
    }
}

pub(crate) async fn receipt_for_task_on(
    connection: &mut PostgresConnection,
    identity: TaskIdentity,
) -> Result<Option<TaskReceipt>, PostgresStorageError> {
    let row = diesel::sql_query("SELECT public.hubuum_task_receipt_for_task($1) AS material")
        .bind::<SqlUuid, _>(Uuid::from_bytes(*identity.as_bytes()))
        .get_result::<OptionalMaterialRow>(connection)
        .await?;
    row.material.map(decode).transpose()
}

fn visible_task(identity: TaskIdentity) -> tasks::BoxedQuery<'static, Pg> {
    tasks::table
        .filter(identity_expression().eq(identity.to_string()))
        .filter(diesel::dsl::sql::<Bool>(
            "public.hubuum_task_details_visible(id)",
        ))
        .into_boxed()
}

pub(super) async fn resolve_on(
    connection: &mut PostgresConnection,
    header: &ControlHeader,
    lookup: &TaskSubmissionLookup,
    mode: KeyLookup,
) -> Result<TaskSubmissionResolution, PostgresStorageError> {
    match header.activation {
        TaskReceiptActivation::Disabled => return Ok(TaskSubmissionResolution::ProtectionDisabled),
        TaskReceiptActivation::Backfilling { .. } => {
            return Err(PostgresStorageError::unavailable(
                "Protected task admission is being activated",
            ));
        }
        TaskReceiptActivation::Protected { .. } => {}
    }
    let receipt = match lookup_key_on(connection, lookup.identity(), mode).await? {
        TaskKeySlot::Fresh => return Ok(TaskSubmissionResolution::Fresh),
        TaskKeySlot::Receipt(receipt) => receipt,
        TaskKeySlot::Erased(reserved) => {
            let now = super::database_now(connection).await?.and_utc();
            return reserved
                .resolve_submission(now)
                .map_err(PostgresStorageError::from);
        }
    };
    let now = super::database_now(connection).await?.and_utc();
    if receipt.expires_at().is_some_and(|expiry| expiry <= now) {
        return Ok(TaskSubmissionResolution::ExpiryProtectionRequired(
            receipt.reference().generation(),
        ));
    }
    if lookup.kind() != receipt.kind() {
        return Err(PostgresStorageError::idempotency_conflict(
            "Idempotency key is already in use for a different task kind",
        ));
    }
    if matches!(receipt.fingerprint(), TaskFingerprint::LegacyUnverifiable)
        || (matches!(receipt.fingerprint(), TaskFingerprint::LegacyV1(_))
            && lookup.legacy_v1().is_none())
    {
        return Ok(TaskSubmissionResolution::LegacyUnverifiable(
            receipt.expired_projection(),
        ));
    }
    if !lookup.matches(receipt.kind(), receipt.fingerprint()) {
        return Err(PostgresStorageError::idempotency_conflict(
            "Idempotency key is already in use for a different task submission",
        ));
    }
    #[cfg(feature = "integration-test-support")]
    crate::reach_fault_point(
        crate::PostgresFaultPoint::TaskSubmissionAfterReceiptRead,
        Some(connection),
    )
    .await?;
    let Some(task) = visible_task(receipt.reference().task())
        .select(TaskRow::as_select())
        .first::<TaskRow>(connection)
        .await
        .optional()?
    else {
        return Ok(TaskSubmissionResolution::DetailsExpired(
            receipt.expired_projection(),
        ));
    };
    let matches_outcome = match receipt.outcome() {
        TaskReceiptOutcome::MayExecute => StorageTaskStatus::from_persisted(&task.status)
            .is_some_and(|status| !status.is_terminal()),
        TaskReceiptOutcome::Terminal {
            status,
            finished_at,
            ..
        } => {
            task.status == status.as_status().as_str()
                && task.finished_at.map(|value| value.and_utc()) == Some(*finished_at)
        }
        TaskReceiptOutcome::RecoveryUnknown { settled_at } => {
            task.status == StorageTaskStatus::Failed.as_str()
                && task.finished_at.map(|value| value.and_utc()) == Some(*settled_at)
        }
    };
    if !matches_outcome {
        return Ok(TaskSubmissionResolution::DetailsExpired(
            receipt.expired_projection(),
        ));
    }
    let row = diesel::sql_query("SELECT receipt_checkpoint IS NOT NULL AS changed FROM public.tasks WHERE id=$1 AND receipt_generation=$2")
        .bind::<Integer,_>(task.id)
        .bind::<SqlUuid,_>(receipt.reference().generation().value())
        .get_result::<ChangedRow>(connection).await.optional()?;
    if row.is_some_and(|row| !row.changed) && receipt.outcome() == &TaskReceiptOutcome::MayExecute {
        Ok(TaskSubmissionResolution::PendingProtection(
            receipt.ticket().clone(),
        ))
    } else {
        Ok(TaskSubmissionResolution::Available(Box::new(
            task.into_storage()?,
        )))
    }
}

pub async fn lookup_task_submission(
    runtime: &PostgresRuntime,
    lookup: TaskSubmissionLookup,
) -> Result<TaskSubmissionResolution, PostgresStorageError> {
    // A worker can settle the task and receipt between statements. Pairing
    // a pre-settlement receipt with the new terminal row would report a false
    // detail expiry. Fresh admission still rechecks under the retention lock.
    runtime
        .with_read_only_snapshot(async move |connection| {
            let header = read_on(connection).await?;
            resolve_on(connection, &header, &lookup, KeyLookup::Read).await
        })
        .await
}

/// Only these fields are needed to issue a receipt. The task's full
/// payload stays in PostgreSQL until a caller actually needs a ready task.
#[derive(Queryable)]
pub(super) struct PendingTaskRow {
    pub(super) id: i32,
    created_at: chrono::NaiveDateTime,
    application: Value,
}

pub(super) async fn record_admission_on(
    connection: &mut PostgresConnection,
    header: &ControlHeader,
    task: PendingTaskRow,
    evidence: &StorageIdentityEvidence,
    binding: &TaskReceiptBinding,
    archive_scope: Option<HistoryArchiveReceiptScope>,
) -> Result<TaskAdmissionTicket, PostgresStorageError> {
    let policy = header.policy.as_ref().ok_or_else(|| {
        PostgresStorageError::unavailable("Protected task retention policy is missing")
    })?;
    if header.receipt_count >= policy.max_receipts()
        || 2 + (u64::from(header.receipt_count) + 1) * 1025 > policy.max_receipt_bytes()
    {
        return Err(PostgresStorageError::unavailable(
            "Task receipt capacity is exhausted",
        ));
    }
    if header.activation.key_fingerprint() != Some(binding.key_fingerprint()) {
        return Err(PostgresStorageError::unavailable(
            "Task control signing key does not match",
        ));
    }
    let application = crate::backend::deletion_control::decode_application(task.application)?;
    let receipt = TaskReceipt::admit(
        TaskReceiptAdmission::new(
            binding.lookup().clone(),
            task_identity(evidence)?,
            application.fence().incarnation(),
            task.created_at.and_utc(),
        )?,
        policy,
        header.revision.next()?,
    )?
    .with_archive_scope(archive_scope)?;
    diesel::sql_query("SELECT public.hubuum_task_receipt_admit($1,$2,$3,$4) AS changed")
        .bind::<Integer, _>(task.id)
        .bind::<BigInt, _>(header.revision.value())
        .bind::<Text, _>(canonical(&receipt)?)
        .bind::<Text, _>(binding.key_fingerprint().as_str())
        .get_result::<ChangedRow>(connection)
        .await?;
    Ok(receipt.ticket().clone())
}

/// The caller already owns the coordinator before acquiring domain/task locks.
pub(crate) async fn settle_on(
    connection: &mut PostgresConnection,
    task: &TaskRow,
) -> Result<(), PostgresStorageError> {
    #[derive(QueryableByName)]
    struct SettlementRow {
        #[diesel(sql_type = Jsonb)]
        header: Value,
        #[diesel(sql_type = Nullable<Jsonb>)]
        evidence: Option<Value>,
        #[diesel(sql_type = Nullable<Jsonb>)]
        receipt: Option<Value>,
    }

    // Recovery can settle several tasks in one transaction. Each settlement
    // needs the revision left by its predecessor. The coordinator and task
    // are already locked, so one snapshot covers all three reads.
    let row = diesel::sql_query(
        "SELECT h.header, t.logical_identity AS evidence,
                CASE WHEN t.id IS NOT NULL THEN public.hubuum_task_receipt_for_task(
                    (t.logical_identity #>> '{subject,identity,identity}')::uuid
                ) END AS receipt
         FROM public.hubuum_task_retention_read() AS h(header)
         LEFT JOIN public.tasks t ON t.id=$1 AND h.header #>> '{activation,state}' <> 'disabled'",
    )
    .bind::<Integer, _>(task.id)
    .get_result::<SettlementRow>(connection)
    .await?;
    LockedSettlement::new(decode(row.header)?, row.evidence, row.receipt)?
        .settle(connection, task)
        .await
}

/// The task identity and receipt were read while holding both the writer
/// lock and the live task. Consume the revision at most once.
pub(super) struct LockedSettlement {
    revision: TaskControlRevision,
    receipt: Option<TaskReceipt>,
}

impl LockedSettlement {
    pub(super) fn new(
        header: ControlHeader,
        evidence: Option<Value>,
        receipt: Option<Value>,
    ) -> Result<Self, PostgresStorageError> {
        let receipt = if matches!(header.activation, TaskReceiptActivation::Disabled) {
            None
        } else {
            let evidence = evidence.ok_or_else(|| {
                PostgresStorageError::database("Terminal task has no logical identity evidence")
            })?;
            let identity = task_identity(&decode(evidence)?)?;
            let receipt = receipt.map(decode::<TaskReceipt>).transpose()?;
            if receipt
                .as_ref()
                .is_some_and(|r| r.reference().task() != identity)
            {
                return Err(PostgresStorageError::conflict(
                    "Task receipt does not match the terminal task identity",
                ));
            }
            receipt
        };
        Ok(Self {
            revision: header.revision,
            receipt,
        })
    }

    pub(super) async fn settle(
        self,
        connection: &mut PostgresConnection,
        task: &TaskRow,
    ) -> Result<(), PostgresStorageError> {
        let Some(receipt) = self.receipt else {
            return Ok(());
        };
        let status = StorageTaskStatus::from_persisted(&task.status)
            .ok_or_else(|| PostgresStorageError::database("Invalid terminal task status"))?;
        let finished_at = task
            .finished_at
            .ok_or_else(|| {
                PostgresStorageError::database("Terminal task has no original completion clock")
            })?
            .and_utc();
        let outcome = TaskReceiptOutcome::Terminal {
            status: StorageTaskTerminalStatus::try_from_status(status)?,
            finished_at,
            remote_side_effect: (receipt.kind() == StorageTaskKind::RemoteCall).then_some(
                if task.remote_dispatched_at.is_some() {
                    TaskRemoteSideEffectState::PossiblySent
                } else if task.execution_deadline_at.is_some() {
                    TaskRemoteSideEffectState::NotSent
                } else {
                    TaskRemoteSideEffectState::LegacyUnknown
                },
            ),
        };
        let settled = receipt.settle(outcome)?;
        if settled == receipt {
            return Ok(());
        }
        diesel::sql_query("SELECT public.hubuum_task_receipt_settle($1,$2,$3) AS changed")
            .bind::<Integer, _>(task.id)
            .bind::<BigInt, _>(self.revision.value())
            .bind::<Text, _>(canonical(&settled)?)
            .get_result::<ChangedRow>(connection)
            .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn admission_phases_preserve_fractional_microseconds_across_boundaries() {
        let mut clock = AdmissionClock::start();
        let phases = [800, 1_400, 2_100].map(|ns| clock.advance(Duration::from_nanos(ns)));
        assert_eq!(phases, [0, 1, 1]);
        assert_eq!(clock.elapsed_us, phases.iter().sum::<u64>());
    }
}
