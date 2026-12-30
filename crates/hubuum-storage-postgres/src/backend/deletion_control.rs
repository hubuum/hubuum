use async_trait::async_trait;
use chrono::{DateTime, NaiveDateTime, Utc};
use diesel::sql_types::{
    Array, BigInt, Bool, Integer, Jsonb, Nullable, Text, Timestamp, Uuid as SqlUuid,
};
use diesel::{QueryableByName, sql_query};
use diesel_async::RunQueryDsl;
use futures_util::TryStreamExt;
use hubuum_storage_core::*;
use serde::Deserialize;
use serde_json::Value;
use uuid::Uuid;

use super::PostgresStorage;
use super::history_lifecycle::lock_history_control_on;
use crate::{PostgresConnection, PostgresStorageError};

#[derive(QueryableByName)]
struct AuditClock {
    #[diesel(sql_type = Timestamp)]
    recorded_at: NaiveDateTime,
}

#[derive(QueryableByName)]
struct ReclaimedInputs {
    #[diesel(sql_type = Integer)]
    count: i32,
}

async fn audit_time(
    connection: &mut PostgresConnection,
) -> Result<DateTime<Utc>, PostgresStorageError> {
    Ok(
        sql_query("SELECT clock_timestamp() AT TIME ZONE 'UTC' AS recorded_at")
            .get_result::<AuditClock>(connection)
            .await?
            .recorded_at
            .and_utc(),
    )
}

#[derive(QueryableByName)]
struct CaptureRow {
    #[diesel(sql_type = Jsonb)]
    material: Value,
    #[diesel(sql_type = Text)]
    system_identifier: String,
    #[diesel(sql_type = Text)]
    wal_file: String,
    #[diesel(sql_type = Text)]
    lsn: String,
    #[diesel(sql_type = Jsonb)]
    application: Value,
}

#[derive(QueryableByName)]
struct ControlRow {
    #[diesel(sql_type = Jsonb)]
    material: Value,
}

#[derive(QueryableByName)]
struct AllowedRow {
    #[diesel(sql_type = Bool)]
    allowed: bool,
}

#[derive(QueryableByName)]
struct HistoryCopyRow {
    #[diesel(sql_type = BigInt)]
    history_id: i64,
    #[diesel(sql_type = Jsonb)]
    logical_identity: Value,
    #[diesel(sql_type = Bool)]
    closed: bool,
    #[diesel(sql_type = Timestamp)]
    observed_at: NaiveDateTime,
}

#[derive(QueryableByName)]
struct OptionalControlRow {
    #[diesel(sql_type = Nullable<Jsonb>)]
    material: Option<Value>,
}

#[derive(Deserialize)]
struct ApplicationRow {
    incarnation: Uuid,
    revision: i64,
    reapplication_revision: Option<i64>,
    released_revision: Option<i64>,
    checkpoint: Option<DeletionCheckpointIdentity>,
}

pub(crate) fn decode_application(
    material: Value,
) -> Result<ApplicationControlState, PostgresStorageError> {
    let row: ApplicationRow = serde_json::from_value(material)
        .map_err(|_| PostgresStorageError::database("Persisted application control is invalid"))?;
    let fence = ApplicationFence::new(row.incarnation, row.revision)?;
    let receipt = row
        .reapplication_revision
        .map(|revision| {
            ApplicationFence::new(row.incarnation, revision).map(ApplicationReapplication::new)
        })
        .transpose()?;
    Ok(ApplicationControlState::new(
        fence,
        receipt,
        row.released_revision,
        row.checkpoint,
    )?)
}

pub(crate) async fn read_application_on(
    connection: &mut PostgresConnection,
) -> Result<ApplicationControlState, PostgresStorageError> {
    let row = sql_query("SELECT public.hubuum_application_control_read() AS material")
        .get_result::<ControlRow>(connection)
        .await?;
    decode_application(row.material)
}

pub(crate) async fn capture_application_execution_on(
    connection: &mut PostgresConnection,
    owner: Option<RuntimeOwner>,
) -> Result<StorageExecutionPermit, PostgresStorageError> {
    let row = sql_query("SELECT public.hubuum_capture_application_execution($1,$2) AS material")
        .bind::<Nullable<SqlUuid>, _>(owner.as_ref().map(RuntimeOwner::id))
        .bind::<Nullable<SqlUuid>, _>(owner.as_ref().map(RuntimeOwner::ownership_token))
        .get_result::<OptionalControlRow>(connection)
        .await?;
    let material = row.material.ok_or_else(|| {
        PostgresStorageError::unavailable(
            "Application quarantine or retired runtime prevents admission",
        )
    })?;
    read_authority_on(connection).await?;
    Ok(StorageExecutionPermit::new(
        owner,
        decode_application(material)?.fence(),
    ))
}

async fn read_authority_on(
    connection: &mut PostgresConnection,
) -> Result<DeletionControlState, PostgresStorageError> {
    let authority = sql_query("SELECT public.hubuum_deletion_control_read() AS material")
        .get_result::<ControlRow>(connection)
        .await?;
    serde_json::from_value(authority.material).map_err(|_| {
        PostgresStorageError::database(
            "Persisted deletion authority is invalid; admission remains blocked",
        )
    })
}

async fn acknowledge_runtime_drain_on(
    connection: &mut PostgresConnection,
    owner: &RuntimeOwner,
    fence: ApplicationFence,
) -> Result<(), PostgresStorageError> {
    let row = sql_query("SELECT public.hubuum_acknowledge_runtime_drain($1,$2,$3,$4) AS allowed")
        .bind::<SqlUuid, _>(owner.id())
        .bind::<SqlUuid, _>(owner.ownership_token())
        .bind::<SqlUuid, _>(fence.incarnation())
        .bind::<BigInt, _>(fence.revision())
        .get_result::<AllowedRow>(connection)
        .await?;
    if !row.allowed {
        return Err(PostgresStorageError::conflict(
            "Runtime ownership or application drain generation changed",
        ));
    }
    Ok(())
}

/// Run before any restore-table write, sharing the coordinator's acquisition.
pub(crate) async fn acknowledge_coordinator_drain_on(
    connection: &mut PostgresConnection,
    owner: &RuntimeOwner,
    local_work_is_settled: &(dyn Fn() -> bool + Send + Sync),
) -> Result<(), PostgresStorageError> {
    // This existing helper pins authority even when exposure is closed. The
    // subsequent reads and callback therefore refer to one protected fence.
    sql_query("SELECT public.hubuum_deletion_execution_allowed() AS allowed")
        .get_result::<AllowedRow>(connection)
        .await?;
    let application = read_application_on(connection).await?;
    let authority = read_authority_on(connection).await?;
    if !application.is_released_for(&authority) && local_work_is_settled() {
        acknowledge_runtime_drain_on(connection, owner, application.fence()).await?;
    }
    Ok(())
}

async fn lock_authority(
    connection: &mut PostgresConnection,
    expected: &DeletionControlState,
) -> Result<(), PostgresStorageError> {
    let row =
        sql_query("SELECT material FROM hubuum_control.deletion_authority WHERE id=1 FOR UPDATE")
            .get_result::<ControlRow>(connection)
            .await?;
    let current: DeletionControlState = serde_json::from_value(row.material)
        .map_err(|_| PostgresStorageError::database("Persisted deletion authority is invalid"))?;
    if &current != expected {
        return Err(PostgresStorageError::conflict(
            "Deletion authority changed; recapture before retrying",
        ));
    }
    Ok(())
}

pub(crate) async fn require_drained(
    connection: &mut PostgresConnection,
    fence: ApplicationFence,
) -> Result<(), PostgresStorageError> {
    let row = sql_query("SELECT NOT EXISTS (SELECT 1 FROM hubuum_control.runtime_registrations WHERE drained_incarnation IS DISTINCT FROM $1 OR drained_revision IS DISTINCT FROM $2) AS allowed")
        .bind::<SqlUuid,_>(fence.incarnation()).bind::<BigInt,_>(fence.revision()).get_result::<AllowedRow>(connection).await?;
    if !row.allowed {
        return Err(PostgresStorageError::unavailable(
            "Registered or uncertain runtimes have not drained this application generation",
        ));
    }
    Ok(())
}

async fn lock_archive_copy_inventory(
    connection: &mut PostgresConnection,
) -> Result<(), PostgresStorageError> {
    // Recovery can change individual obligations even under quarantine.
    sql_query(
        "LOCK TABLE hubuum_control.history_archive_catalogs,
        hubuum_control.history_archive_captures,
        hubuum_control.history_archive_reclaimed_pins,
        hubuum_control.history_archive_publication_claims,
        hubuum_control.history_archive_reconciled_handoffs,
        hubuum_control.history_warm_migration_attempts,
        hubuum_control.history_archive_migrated_custody,
        hubuum_control.history_archive_retired_sources,
        hubuum_control.history_archive_source_retirements,
        hubuum_control.archive_retrieval_attempts,
        public.artifact_task_owners IN SHARE MODE NOWAIT",
    )
    .execute(connection)
    .await?;
    Ok(())
}

async fn exact_closed_history_copy(
    connection: &mut PostgresConnection,
    request: &HotObjectHistoryDeletion,
    history: &HistoryLifecycleControl,
) -> Result<Option<i64>, PostgresStorageError> {
    let unresolved=sql_query("SELECT EXISTS (SELECT 1 FROM public.hubuumobject WHERE logical_identity #>> '{subject,kind}' IS DISTINCT FROM 'resource' OR logical_identity #>> '{subject,identity,state}' IS DISTINCT FROM 'known' OR logical_identity #>> '{subject,identity,identity}' IS NULL OR (logical_identity #>> '{subject,identity,identity}')::uuid = '00000000-0000-0000-0000-000000000000'::uuid OR logical_identity #>> '{subject,version}' IS NULL OR (logical_identity #>> '{subject,version}')::uuid = '00000000-0000-0000-0000-000000000000'::uuid UNION ALL SELECT 1 FROM public.hubuumobject_history WHERE logical_identity #>> '{subject,kind}' IS DISTINCT FROM 'resource' OR logical_identity #>> '{subject,identity,state}' IS DISTINCT FROM 'known' OR logical_identity #>> '{subject,identity,identity}' IS NULL OR (logical_identity #>> '{subject,identity,identity}')::uuid = '00000000-0000-0000-0000-000000000000'::uuid OR logical_identity #>> '{subject,version}' IS NULL OR (logical_identity #>> '{subject,version}')::uuid = '00000000-0000-0000-0000-000000000000'::uuid) AS allowed")
        .get_result::<AllowedRow>(connection).await?;
    if unresolved.allowed {
        return Err(PostgresStorageError::conflict(
            "Unresolved current or historical identity prevents safe deletion reapplication",
        ));
    }
    require_no_restored_descendant(connection, request).await?;
    let live = sql_query("SELECT EXISTS (SELECT 1 FROM public.hubuumobject WHERE (logical_identity #>> '{subject,version}')::uuid=$1) AS allowed")
        .bind::<SqlUuid,_>(Uuid::from_bytes(*request.target().version().as_bytes())).get_result::<AllowedRow>(connection).await?;
    if live.allowed {
        return Err(PostgresStorageError::conflict(
            "Retained deletion targets a live object version",
        ));
    }
    let rows = sql_query("SELECT history_id, logical_identity, valid_to IS NOT NULL AS closed, clock_timestamp() AT TIME ZONE 'UTC' AS observed_at FROM public.hubuumobject_history WHERE (logical_identity #>> '{subject,version}')::uuid = $1 LIMIT 2 FOR UPDATE")
        .bind::<SqlUuid, _>(Uuid::from_bytes(*request.target().version().as_bytes())).load::<HistoryCopyRow>(connection).await?;
    if rows.len() > 1 {
        return Err(PostgresStorageError::conflict(
            "History version identity is ambiguous",
        ));
    }
    let Some(row) = rows.into_iter().next() else {
        return Ok(None);
    };
    let identity: StorageIdentityEvidence =
        serde_json::from_value(row.logical_identity).map_err(|_| {
            PostgresStorageError::conflict("History copy identity is invalid or unresolved")
        })?;
    if !row.closed
        || identity
            .subject()
            .and_then(|subject| subject.record_identity())
            != Some(request.target())
    {
        return Err(PostgresStorageError::conflict(
            "History cleanup requires the exact closed resource/version identity",
        ));
    }
    history
        .authority()
        .check_object_erasure_holds(&identity, row.observed_at.and_utc())?;
    Ok(Some(row.history_id))
}

async fn require_no_restored_descendant(
    connection: &mut PostgresConnection,
    request: &HotObjectHistoryDeletion,
) -> Result<(), PostgresStorageError> {
    // Stream candidates: a resource may retain arbitrarily many versions. The
    // exact source key also finds inconsistent descendants on another resource,
    // which must not be silently certified as absent.
    let rows = sql_query("SELECT logical_identity AS material FROM public.hubuumobject WHERE (logical_identity #>> '{subject,identity,identity}')::uuid=$1 OR logical_identity->'references' ? $2 UNION ALL SELECT logical_identity AS material FROM public.hubuumobject_history WHERE (logical_identity #>> '{subject,identity,identity}')::uuid=$1 OR logical_identity->'references' ? $2")
        .bind::<SqlUuid, _>(Uuid::from_bytes(*request.target().resource().as_bytes()))
        .bind::<Text, _>(format!("/restore_source_versions/{}", request.target().version()))
        .load_stream::<ControlRow>(connection)
        .await?;
    futures_util::pin_mut!(rows);
    while let Some(row) = rows.try_next().await? {
        let evidence: StorageIdentityEvidence = serde_json::from_value(row.material)
            .map_err(|_| PostgresStorageError::conflict("Restored copy provenance is invalid"))?;
        let identity = evidence
            .subject()
            .and_then(|subject| subject.record_identity())
            .ok_or_else(|| {
                PostgresStorageError::conflict("Restored copy identity is unresolved")
            })?;
        if evidence
            .restore_source_versions()
            .contains(request.target().version())
            || (identity.resource() == request.target().resource()
                && identity.version() != request.target().version()
                && evidence.has_unknown_restore_source())
        {
            return Err(PostgresStorageError::conflict(
                "A restored version may retain the deleted source; exact closed-copy cleanup cannot certify its removal",
            ));
        }
    }
    Ok(())
}

async fn store_control(
    connection: &mut PostgresConnection,
    state: &DeletionControlState,
) -> Result<(), PostgresStorageError> {
    state
        .encode()
        .map_err(|error| PostgresStorageError::validation_failed(error.to_string()))?;
    let previous = read_authority_on(connection).await?;
    for event in state.new_audit_events_since(&previous)? {
        crate::operations::event_record::append_retained_lifecycle_event(connection, &event)
            .await?;
    }
    let material = serde_json::to_value(state)
        .map_err(|_| PostgresStorageError::database("Cannot encode deletion authority"))?;
    let changed = sql_query("UPDATE hubuum_control.deletion_authority SET material=$1 WHERE id=1 AND material IS DISTINCT FROM $1")
        .bind::<Jsonb, _>(material)
        .execute(connection)
        .await?;
    if changed != 0 {
        sql_query("UPDATE hubuum_control.application_control SET reapplication_revision=NULL, released_revision=NULL, checkpoint=NULL WHERE id=1").execute(connection).await?;
    }
    Ok(())
}

async fn archive_withdrawal_inventory(
    connection: &mut PostgresConnection,
    request: &ArchiveCatalogWithdrawal,
) -> Result<HistoryArchiveRewriteInventory, PostgresStorageError> {
    lock_authority(connection, request.expected()).await?;
    let history = lock_history_control_on(connection).await?;
    let fence = read_application_on(connection).await?.fence();
    if fence != request.fence() {
        return Err(PostgresStorageError::conflict(
            "Application image changed before archive catalog withdrawal",
        ));
    }
    require_drained(connection, fence).await?;
    let decision = request.decision();
    let targets = HistoryArchiveRewriteTargets::try_new(decision.targets().iter().copied())?;
    history
        .authority()
        .check_archive_erasure_holds(&targets, audit_time(connection).await?)?;
    lock_archive_copy_inventory(connection).await?;
    let inventory =
        super::history_archive::read_rewrite_inventory(connection, &targets, fence).await?;
    Ok(inventory)
}

#[async_trait]
impl DeletionControlStorage for PostgresStorage {
    async fn observe_deletion_checkpoint(
        &self,
        observation: DeletionAuditObservation,
    ) -> Result<DeletionControlState, StorageError> {
        self.runtime()
            .with_control_transaction(async move |connection| {
                lock_authority(connection, observation.expected()).await?;
                let change = observation.expected().record_audit_protection(
                    observation.checkpoint().clone(),
                    audit_time(connection).await?,
                    observation.protection(),
                )?;
            let application = if observation.protection() == DeletionAuditProtection::Completion {
                read_application_on(connection).await?.with_completed_audit(&change)?
            } else { None };
                store_control(connection, change.next()).await?;
            if let Some(application) = application {
                sql_query("UPDATE hubuum_control.application_control SET reapplication_revision=$1 WHERE id=1")
                    .bind::<BigInt, _>(application.fence().revision()).execute(connection).await?;
            }
                Ok::<_, PostgresStorageError>(change.next().clone())
            })
            .await
            .map_err(StorageError::from)
    }
    async fn read_deletion_control(&self) -> Result<DeletionControlState, StorageError> {
        self.runtime()
            .with_control_connection(async |connection| {
                let row = sql_query("SELECT public.hubuum_deletion_control_read() AS material")
                    .get_result::<ControlRow>(connection)
                    .await?;
                serde_json::from_value(row.material).map_err(|_| {
                    PostgresStorageError::database(
                        "Persisted deletion authority is invalid; keep recovery quarantined",
                    )
                })
            })
            .await
            .map_err(StorageError::from)
    }

    async fn capture_deletion_control(&self) -> Result<DeletionControlCapture, StorageError> {
        self.runtime().with_control_connection(async |connection| {
            // One statement binds a committed control snapshot to the physical
            // cluster/timeline position. This privileged capability is not used
            // by ordinary runtime requests and is unavailable on a standby.
            let row = sql_query("WITH position AS MATERIALIZED (SELECT pg_current_wal_insert_lsn() AS lsn) SELECT material, (pg_control_system()).system_identifier::text AS system_identifier, pg_walfile_name(position.lsn) AS wal_file, position.lsn::text AS lsn, public.hubuum_application_control_read() AS application FROM hubuum_control.deletion_authority CROSS JOIN position WHERE id = 1")
                .get_result::<CaptureRow>(connection).await?;
            let state: DeletionControlState = serde_json::from_value(row.material)
                .map_err(|_| PostgresStorageError::database("Persisted deletion authority is invalid; keep recovery quarantined"))?;
            let application = decode_application(row.application)?;
            let capture = DeletionControlCapture::new(state,
                DeletionRecoveryPosition::postgresql(row.system_identifier, row.wal_file, row.lsn)
                    .map_err(|error| PostgresStorageError::invalid_persisted_value("deletion recovery coordinates", error))?);
            Ok::<_, PostgresStorageError>(match application.reapplication().filter(|receipt| receipt.fence() == application.fence()) { Some(receipt) => capture.with_reapplication(receipt.clone())?, None => capture })
        }).await.map_err(StorageError::from)
    }

    async fn register_runtime_isolated(
        &self,
        isolation: Option<RuntimeIsolationDomain>,
    ) -> Result<RuntimeRegistration, StorageError> {
        let registration = RuntimeRegistration::generate();
        self.runtime()
            .with_control_transaction(async move |connection| {
                let result = sql_query(
                    "SELECT public.hubuum_register_runtime_isolated($1,$2,$3) AS allowed",
                )
                .bind::<SqlUuid, _>(registration.id())
                .bind::<SqlUuid, _>(registration.ownership_token())
                .bind::<Nullable<Jsonb>, _>(
                    isolation
                        .map(serde_json::to_value)
                        .transpose()
                        .map_err(|_| {
                            PostgresStorageError::internal("Cannot encode isolation domain")
                        })?,
                )
                .get_result::<AllowedRow>(connection)
                .await?;
                if !result.allowed {
                    return Err(PostgresStorageError::unavailable(
                        "Application quarantine or runtime capacity prevents startup",
                    ));
                }
                let authority =
                    sql_query("SELECT public.hubuum_deletion_control_read() AS material")
                        .get_result::<ControlRow>(connection)
                        .await?;
                serde_json::from_value::<DeletionControlState>(authority.material).map_err(
                    |_| {
                        PostgresStorageError::database(
                            "Persisted deletion authority is invalid; startup remains blocked",
                        )
                    },
                )?;
                Ok::<_, PostgresStorageError>(registration)
            })
            .await
            .map_err(StorageError::from)
    }

    async fn capture_application_execution(
        &self,
        owner: Option<RuntimeOwner>,
    ) -> Result<StorageExecutionPermit, StorageError> {
        self.runtime()
            .with_control_transaction(async move |connection| {
                capture_application_execution_on(connection, owner).await
            })
            .await
            .map_err(StorageError::from)
    }

    async fn capture_application_execution_with_maintenance(
        &self,
        owner: Option<RuntimeOwner>,
    ) -> Result<ApplicationWorkAdmission, StorageError> {
        if self
            .runtime()
            .runtime_owner()
            .is_some_and(|bound| Some(bound) != owner.as_ref())
        {
            return Err(StorageError::unavailable(
                "Worker admission requires its bound runtime owner",
            ));
        }
        let inherited = self
            .current_execution_scope()
            .application_access_override()
            .cloned();
        self.runtime().with_control_transaction(async move |connection| {
            let permit = if let Some(permit) = inherited {
                if permit.owner() != owner.as_ref() {
                    return Err(PostgresStorageError::unavailable("Inherited worker permit belongs to another runtime"));
                }
                let allowed = sql_query("SELECT public.hubuum_application_execution_allowed($1,$2,$3,$4) AS allowed")
                    .bind::<Nullable<SqlUuid>, _>(owner.as_ref().map(RuntimeOwner::id))
                    .bind::<Nullable<SqlUuid>, _>(owner.as_ref().map(RuntimeOwner::ownership_token))
                    .bind::<SqlUuid, _>(permit.fence().incarnation())
                    .bind::<BigInt, _>(permit.fence().revision())
                    .get_result::<AllowedRow>(connection).await?;
                if !allowed.allowed {
                    return Err(PostgresStorageError::unavailable("Inherited worker permit is stale, retired, or quarantined"));
                }
                permit
            } else {
                capture_application_execution_on(connection, owner).await?
            };
            let maintenance = crate::operations::maintenance::maintenance_state_on_connection(connection).await?;
            Ok::<_, PostgresStorageError>(ApplicationWorkAdmission::new(permit, maintenance))
        }).await.map_err(StorageError::from)
    }

    async fn read_application_control(&self) -> Result<ApplicationControlState, StorageError> {
        self.runtime()
            .with_control_connection(async |connection| read_application_on(connection).await)
            .await
            .map_err(StorageError::from)
    }

    async fn acknowledge_runtime_drain(
        &self,
        owner: RuntimeOwner,
        fence: ApplicationFence,
    ) -> Result<(), StorageError> {
        self.runtime()
            .with_control_transaction(async move |connection| {
                acknowledge_runtime_drain_on(connection, &owner, fence).await
            })
            .await
            .map_err(StorageError::from)
    }

    async fn reapply_deletion_decisions(
        &self,
        expected: DeletionControlState,
        fence: ApplicationFence,
        checkpoint: DeletionCheckpointIdentity,
    ) -> Result<ApplicationReapplication, StorageError> {
        self.runtime().with_control_transaction(async move |connection| {
            lock_authority(connection,&expected).await?;
            let application = read_application_on(connection).await?;
            if application.fence()!=fence { return Err(PostgresStorageError::conflict("Application image changed before reapplication")); }
            require_drained(connection, fence).await?;
            let history = super::history_lifecycle::require_history_exposure_safe_on(connection).await?;
            if expected.intents().values().any(|intent| intent.reviewed_inventory().is_some()) {
                lock_archive_copy_inventory(connection).await?;
            }
            let mut targets = Vec::new();
            for (intent_id,intent) in expected.intents() {
                if intent.bindings().len()!=intent.copies().len() || intent.bindings().is_empty() {
                    return Err(PostgresStorageError::conflict("Unknown retained copies prevent reapplication"));
                }
                for (copy,binding) in intent.bindings() {
                    let request=HotObjectHistoryDeletion::new(*intent_id,*copy,binding.target())?;
                    if intent.reviewed_inventory().is_some() {
                        super::history_archive::read_copy_history_on(connection, binding.target(), fence).await?.require_reviewed_hot_copy_cleanup()?;
                    }
                    // Validate all obligations before any physical removal.
                    let row=exact_closed_history_copy(connection,&request,&history).await?;
                    targets.push((request,row));
                }
            }
            let mut state=expected.clone();
            for (request,row) in targets {
                let cleanup=HotObjectHistoryCleanup::new(state.clone(),request,checkpoint.clone())?;
                let change=state.record_hot_object_history_removed(&cleanup, audit_time(connection).await?)?;
                if let Some(id)=row { sql_query("DELETE FROM public.hubuumobject_history WHERE history_id=$1").bind::<BigInt,_>(id).execute(connection).await?; }
                state=change.next().clone();
            }
            if state==expected && let Some(receipt)=application.reapplication().filter(|receipt|receipt.fence()==fence) { return Ok::<_,PostgresStorageError>(receipt.clone()); }
            let change=state.record_application_reapplication()?;
            store_control(connection,change.next()).await?;
            let receipt=ApplicationReapplication::new(ApplicationFence::new(fence.incarnation(),change.next().revision())?);
            sql_query("UPDATE hubuum_control.application_control SET reapplication_revision=$1 WHERE id=1")
                .bind::<BigInt,_>(receipt.revision()).execute(connection).await?;
            Ok(receipt)
        }).await.map_err(StorageError::from)
    }

    async fn release_application_exposure(
        &self,
        proof: ApplicationExposureProof,
        checkpoint: DeletionCheckpointIdentity,
    ) -> Result<(), StorageError> {
        self.runtime().with_control_transaction(async move |connection| {
            sql_query("SELECT material FROM hubuum_control.deletion_authority WHERE id=1 FOR UPDATE").get_result::<ControlRow>(connection).await?;
            if !read_authority_on(connection).await?.has_required_audit_completion() {
                return Err(PostgresStorageError::conflict("Required deletion audit completion remains unprotected"));
            }
            let history=super::history_lifecycle::require_history_exposure_safe_on(connection).await?;
            super::history_lifecycle::require_history_expiry_reapplied_on(connection, &history).await?;
            let receipt=proof.deletion();
            let history_required=!history.authority().expiry().is_empty();
            if (history_required && proof.history().is_none()) || proof.history().is_some_and(|protected| {
                !protected.matches(history.authority(),receipt.fence(),&checkpoint)
            }) {
                return Err(PostgresStorageError::conflict("Protected history authority does not cover this exact exposure release"));
            }
            let tasks=crate::operations::task_retention::lock_on(connection).await?;
            if !matches!(tasks.activation,TaskReceiptActivation::Disabled) {
                let task_proof=proof.tasks().ok_or_else(||PostgresStorageError::conflict("Task retention reconciliation is required before exposure"))?;
                let valid=sql_query("SELECT EXISTS(SELECT 1 FROM hubuum_control.task_retention_control WHERE id=1 AND revision=$1 AND reapplied_revision=$1 AND reapplied_incarnation=$2) AS allowed")
                    .bind::<BigInt,_>(task_proof.task_revision().value()).bind::<SqlUuid,_>(task_proof.incarnation()).get_result::<AllowedRow>(connection).await?.allowed;
                if !valid { return Err(PostgresStorageError::conflict("Task retention reconciliation does not cover the current application")); }
            }
            let application=read_application_on(connection).await?;
            application.release(receipt, checkpoint.clone()).map_err(|error|PostgresStorageError::conflict(error.to_string()))?;
            let pending=sql_query("SELECT pending_restore AS allowed FROM hubuum_control.application_control WHERE id=1").get_result::<AllowedRow>(connection).await?.allowed;
            if pending {
                sql_query("SELECT set_config('hubuum.reconcile_task_capacity','on',true)").execute(connection).await?;
                crate::operations::computed_fields::enqueue_restored_computed_rebuilds_on_connection(connection).await?;
                crate::operations::schema_evolution::enqueue_restored_schema_work_on(connection).await?;
                sql_query("SELECT set_config('hubuum.reconcile_task_capacity','off',true)").execute(connection).await?;
            }
            sql_query("UPDATE public.system_maintenance SET generation=0,state='normal',restore_job_id=NULL,entered_at=NULL,updated_at=timezone('UTC',clock_timestamp()) WHERE id=1 AND EXISTS (SELECT 1 FROM hubuum_control.application_control WHERE id=1 AND pending_restore)").execute(connection).await?;
            sql_query("SELECT pg_notify('hubuum_maintenance','normal') WHERE EXISTS (SELECT 1 FROM hubuum_control.application_control WHERE id=1 AND pending_restore)").execute(connection).await?;
            sql_query("UPDATE hubuum_control.application_control SET released_revision=$1,checkpoint=$2,pending_restore=FALSE WHERE id=1")
                .bind::<BigInt,_>(receipt.revision()).bind::<Text,_>(checkpoint.as_str()).execute(connection).await?;
            Ok::<_,PostgresStorageError>(())
        }).await.map_err(StorageError::from)
    }

    async fn recover_application_control(
        &self,
        change: DeletionControlChange,
        isolation: RuntimeIsolationDomain,
    ) -> Result<ApplicationFence, StorageError> {
        self.runtime().with_control_transaction(async move |connection| {
            lock_authority(connection,change.previous()).await?;
            crate::operations::task_retention::lock_on(connection).await?;
            sql_query("UPDATE hubuum_control.deletion_authority SET material=material WHERE id=1").execute(connection).await?;
            let domain=serde_json::to_value(isolation).map_err(|_|PostgresStorageError::internal("Cannot encode isolation domain"))?;
            let row=sql_query("SELECT NOT EXISTS (SELECT 1 FROM hubuum_control.runtime_registrations WHERE (isolation - 'renderer_isolation') IS DISTINCT FROM ($1 - 'renderer_isolation') OR (isolation ? 'renderer_isolation' AND (jsonb_typeof(isolation->'renderer_isolation') <> 'string' OR isolation->>'renderer_isolation' NOT IN ('parent_only','inherited_lock_v1')))) AS allowed")
                .bind::<Jsonb,_>(domain.clone()).get_result::<AllowedRow>(connection).await?;
            if !row.allowed { return Err(PostgresStorageError::unavailable("Unknown runtime isolation ownership prevents recovery")); }
            let row=sql_query("SELECT NOT EXISTS (SELECT 1 FROM hubuum_control.history_publication_owners WHERE (isolation - 'renderer_isolation') IS DISTINCT FROM ($1 - 'renderer_isolation') OR (isolation ? 'renderer_isolation' AND (jsonb_typeof(isolation->'renderer_isolation') <> 'string' OR isolation->>'renderer_isolation' NOT IN ('parent_only','inherited_lock_v1')))) AS allowed")
                .bind::<Jsonb,_>(domain.clone()).get_result::<AllowedRow>(connection).await?;
            if !row.allowed { return Err(PostgresStorageError::unavailable("Unknown publication isolation ownership prevents recovery")); }
            let row=sql_query("SELECT NOT EXISTS(SELECT 1 FROM hubuum_control.history_publication_producers c LEFT JOIN hubuum_control.history_publication_owners p ON p.id=c.publication_id AND p.ownership_token=c.publication_ownership WHERE p.id IS NULL) AND NOT EXISTS(SELECT 1 FROM hubuum_control.history_archive_publication_claims c LEFT JOIN hubuum_control.history_publication_owners p ON p.id=c.publication_id AND p.ownership_token=c.publication_ownership WHERE p.id IS NULL) AS allowed").get_result::<AllowedRow>(connection).await?;
            if !row.allowed { return Err(PostgresStorageError::unavailable("Orphaned publication obligations prevent recovery")); }
            // Fail rather than wait in an exact-settlement lock cycle. The
            // authority UPDATE already excludes new productive admissions.
            sql_query("SELECT id FROM hubuum_control.history_publication_owners ORDER BY id FOR UPDATE NOWAIT").execute(connection).await?;
            sql_query("SELECT publication_id FROM hubuum_control.history_publication_producers ORDER BY publication_id FOR UPDATE NOWAIT").execute(connection).await?;
            // Only the original runtime can attest inherited renderer locks;
            // recovery cannot promote an older parent-only owner. All claimed
            // provider outcomes remain charged after local process isolation.
            sql_query("DELETE FROM hubuum_control.history_publication_producers c WHERE NOT c.publication_claimed AND EXISTS(SELECT 1 FROM hubuum_control.history_publication_owners p WHERE p.id=c.publication_id AND (p.kind IN ('task_output','backup','archive_read') OR (p.kind IN ('http_response','export') AND p.isolation->>'renderer_isolation'='inherited_lock_v1'))) AND NOT EXISTS(SELECT 1 FROM hubuum_control.history_archive_publication_claims a WHERE a.publication_id=c.publication_id)").execute(connection).await?;
            sql_query("DELETE FROM hubuum_control.history_publication_owners p WHERE (p.kind IN ('task_output','backup','archive_read') OR (p.kind IN ('http_response','export') AND p.isolation->>'renderer_isolation'='inherited_lock_v1')) AND NOT EXISTS(SELECT 1 FROM hubuum_control.history_archive_publication_claims a WHERE a.publication_id=p.id) AND NOT EXISTS(SELECT 1 FROM hubuum_control.history_publication_producers c WHERE c.publication_id=p.id)").execute(connection).await?;
            sql_query("DELETE FROM hubuum_control.runtime_registrations").execute(connection).await?;
            sql_query("DELETE FROM hubuum_control.task_execution_claims").execute(connection).await?;
            crate::operations::lifecycle_delivery::invalidate_recovered_reviews(connection).await?;
            store_control(connection,change.next()).await?;
            let fence=ApplicationFence::new(Uuid::new_v4(),change.next().revision())?;
            sql_query("UPDATE hubuum_control.application_control SET incarnation=$1,reapplication_revision=NULL,released_revision=NULL,checkpoint=NULL WHERE id=1")
                .bind::<SqlUuid,_>(fence.incarnation()).execute(connection).await?;
            sql_query("UPDATE hubuum_control.task_retention_control SET reapplied_incarnation=NULL,reapplied_revision=NULL WHERE id=1").execute(connection).await?;
            if read_application_on(connection).await? != ApplicationControlState::quarantined(fence) {
                return Err(PostgresStorageError::conflict("Recovery did not persist the quarantined application incarnation"));
            }
            Ok::<_,PostgresStorageError>(fence)
        }).await.map_err(StorageError::from)
    }

    async fn unregister_runtime(
        &self,
        registration: RuntimeRegistration,
    ) -> Result<(), StorageError> {
        self.runtime()
            .with_control_transaction(async move |connection| {
                let result =
                    sql_query("SELECT public.hubuum_unregister_runtime($1, $2) AS allowed")
                        .bind::<SqlUuid, _>(registration.id())
                        .bind::<SqlUuid, _>(registration.ownership_token())
                        .get_result::<AllowedRow>(connection)
                        .await?;
                if !result.allowed {
                    return Err(PostgresStorageError::conflict(
                        "Runtime registration ownership differs; registration retained",
                    ));
                }
                Ok::<_, PostgresStorageError>(())
            })
            .await
            .map_err(StorageError::from)
    }

    async fn prepare_archive_erasure(
        &self,
        expected: DeletionControlState,
        intent: Uuid,
        targets: HistoryArchiveRewriteTargets,
        review: ArchiveErasureInspection,
    ) -> Result<DeletionControlState, StorageError> {
        self.runtime()
            .with_control_transaction(async move |connection| {
                lock_authority(connection, &expected).await?;
                let history = lock_history_control_on(connection).await?;
                let fence = read_application_on(connection).await?.fence();
                require_drained(connection, fence).await?;
                history
                    .authority()
                    .check_archive_erasure_holds(&targets, audit_time(connection).await?)?;
                if expected.intents().contains_key(&intent) {
                    expected
                        .archive_erasure(intent)?
                        .matches_inspection(&targets, &review)?;
                    return Ok(expected);
                }
                lock_archive_copy_inventory(connection).await?;
                if let Some(window) = review.window() {
                    let catalog = super::history_archive::load_protected_catalog(
                        connection,
                        window.window().resource(),
                    )
                    .await?;
                    window.check_catalog(&catalog, fence)?;
                }
                let inventory =
                    super::history_archive::read_rewrite_inventory(connection, &targets, fence)
                        .await?;
                let decision =
                    ArchiveErasureDecision::from_inventory(&targets, fence, review, inventory)?;
                let change = expected.record_archive_erasure(intent, decision)?;
                store_control(connection, change.next()).await?;
                Ok::<_, PostgresStorageError>(change.next().clone())
            })
            .await
            .map_err(StorageError::from)
    }

    async fn observe_archive_survivors(
        &self,
        request: &ArchiveSurvivorHandoff,
    ) -> Result<ArchiveSurvivorCatalogBatch, StorageError> {
        self.runtime()
            .with_control_transaction(async move |connection| {
                let inventory =
                    archive_withdrawal_inventory(connection, request.withdrawal()).await?;
                request
                    .withdrawal()
                    .decision()
                    .confirm_locations(inventory, request.withdrawal().fence())?;
                let catalog =
                    super::history_archive::load_protected_catalog(connection, request.resource())
                        .await?;
                Ok::<_, PostgresStorageError>(request.observe(&catalog)?)
            })
            .await
            .map_err(StorageError::from)
    }

    async fn handoff_archive_survivors(
        &self,
        request: ArchiveSurvivorHandoff,
        expected: HistoryArchiveCatalogGeneration,
        replacements: Vec<HistoryArchiveDescriptor>,
    ) -> Result<(), StorageError> {
        self.runtime()
            .with_control_transaction(async move |connection| {
                let inventory =
                    archive_withdrawal_inventory(connection, request.withdrawal()).await?;
                request
                    .withdrawal()
                    .decision()
                    .confirm_locations(inventory, request.withdrawal().fence())?;
                let catalog =
                    super::history_archive::load_protected_catalog(connection, request.resource())
                        .await?;
                let update = request.update(&catalog, expected, replacements)?;
                super::history_archive::store_protected_catalog(connection, expected, &update)
                    .await?;
                #[cfg(feature = "integration-test-support")]
                crate::reach_fault_point(
                    crate::PostgresFaultPoint::ArchiveSurvivorsBeforeHandoffCommit,
                    Some(connection),
                )
                .await?;
                Ok::<_, PostgresStorageError>(())
            })
            .await
            .map_err(StorageError::from)
    }

    async fn authorize_archive_segment_retirement(
        &self,
        request: ArchiveSegmentRetirementRequest,
    ) -> Result<ArchiveSegmentRetirementOutcome, StorageError> {
        self.runtime()
            .with_control_transaction(async move |connection| {
                let inventory =
                    archive_withdrawal_inventory(connection, request.withdrawal()).await?;
                match request.plan(inventory)? {
                    ArchiveSegmentRetirementPlan::ReclaimExpiredInputs(ids) => {
                        // Use normal capture expiry, including its pin-history and
                        // retrieval triggers, under the protected inventory lock.
                        sql_query("SELECT id FROM hubuum_control.history_archive_capture_capacity WHERE id=1 FOR UPDATE")
                            .execute(connection).await?;
                        let reclaimed = sql_query(
                            "WITH expired AS (
                                SELECT id FROM hubuum_control.history_archive_captures
                                WHERE id=ANY($1) AND expires_at<=clock_timestamp() AND NOT publication_claimed
                                ORDER BY expires_at,id LIMIT 16 FOR UPDATE
                             ), removed AS (
                                DELETE FROM hubuum_control.history_archive_captures c USING expired
                                WHERE c.id=expired.id RETURNING c.bytes
                             )
                             UPDATE hubuum_control.history_archive_capture_capacity
                             SET captures=captures-(SELECT count(*)::integer FROM removed),
                                 bytes=bytes-(SELECT COALESCE(sum(bytes),0) FROM removed)
                             WHERE id=1 RETURNING (SELECT count(*)::integer FROM removed) AS count"
                        ).bind::<Array<SqlUuid>,_>(ids.into_iter().collect::<Vec<_>>())
                         .get_result::<ReclaimedInputs>(connection).await?;
                        Ok::<_, PostgresStorageError>(ArchiveSegmentRetirementOutcome::after_input_reclamation(reclaimed.count as usize)?)
                    }
                    ArchiveSegmentRetirementPlan::Authorize(approved) => {
                        store_control(connection, &approved).await?;
                        Ok(ArchiveSegmentRetirementOutcome::Authorized(approved))
                    }
                }
            })
            .await
            .map_err(StorageError::from)
    }

    async fn withdraw_archive_catalogs(
        &self,
        request: ArchiveCatalogWithdrawal,
    ) -> Result<ArchiveCatalogWithdrawalOutcome, StorageError> {
        self.runtime()
            .with_control_transaction(async move |connection| {
                let inventory = archive_withdrawal_inventory(connection, &request).await?;
                let decision = request.decision();
                let fence = request.fence();
                decision.confirm_locations(inventory, fence)?;
                let removed =
                    super::history_archive::withdraw_protected_catalogs(connection, decision)
                        .await?;
                #[cfg(feature = "integration-test-support")]
                crate::reach_fault_point(
                    crate::PostgresFaultPoint::ArchiveWithdrawalBeforeReceipt,
                    Some(connection),
                )
                .await?;
                let outcome = request.record_outcome(removed, audit_time(connection).await?)?;
                store_control(connection, outcome.state()).await?;
                Ok::<_, PostgresStorageError>(outcome)
            })
            .await
            .map_err(StorageError::from)
    }

    async fn prepare_hot_object_history_deletion(
        &self,
        expected: DeletionControlState,
        request: HotObjectHistoryDeletion,
    ) -> Result<DeletionControlState, StorageError> {
        self.runtime()
            .with_control_transaction(async move |connection| {
                lock_authority(connection, &expected).await?;
                let history = lock_history_control_on(connection).await?;
                let inventory = if request.requires_inventory(&expected) {
                    lock_archive_copy_inventory(connection).await?;
                    let fence = read_application_on(connection).await?.fence();
                    Some(super::history_archive::read_copy_history_on(connection, request.target(), fence).await?)
                } else {
                    None
                };
                let mut change = expected
                    .record_hot_object_history_intent_with_inventory(&request, inventory.as_ref())
                    .map_err(|error| PostgresStorageError::conflict(error.to_string()))?;
                let row = exact_closed_history_copy(connection, &request, &history).await?;
                if row.is_none() && !expected.intents().contains_key(&request.intent()) {
                    return Err(PostgresStorageError::not_found(
                        "Exact closed history version was not found",
                    ));
                }
                if !expected.intents().contains_key(&request.intent()) {
                    let row = sql_query("SELECT logical_identity AS material FROM public.hubuumobject_history WHERE history_id=$1")
                        .bind::<BigInt, _>(row.expect("new intent requires a closed row"))
                        .get_result::<ControlRow>(connection).await?;
                    let evidence: StorageIdentityEvidence = serde_json::from_value(row.material)
                        .map_err(|_| PostgresStorageError::conflict("Historical collection identity is unresolved"))?;
                    let collection = match evidence.references().get("/collection_id") {
                        Some(StorageCapturedIdentity::Resource { family: StorageIdentityResourceKind::Collection, reference }) => reference.known_identity(),
                        _ => None,
                    }.ok_or_else(|| PostgresStorageError::conflict("Historical collection identity is unresolved"))?;
                    change = change.with_hot_history_audit(&request, collection, audit_time(connection).await?)?;
                }
                store_control(connection, change.next()).await?;
                Ok::<_, PostgresStorageError>(change.next().clone())
            })
            .await
            .map_err(StorageError::from)
    }

    async fn cleanup_hot_object_history(
        &self,
        request: HotObjectHistoryCleanup,
    ) -> Result<DeletionControlState, StorageError> {
        self.runtime().with_control_transaction(async move |connection| {
            lock_authority(connection, request.expected()).await?;
            let history = lock_history_control_on(connection).await?;
            let fence=read_application_on(connection).await?.fence();
            require_drained(connection, fence).await?;
            // Always inspect the physical copy, even for an existing Removed
            // receipt: primary recovery may have brought the old version back.
            if request.expected().intents()[&request.request().intent()].reviewed_inventory().is_some() {
                lock_archive_copy_inventory(connection).await?;
                super::history_archive::read_copy_history_on(connection, request.request().target(), fence).await?.require_reviewed_hot_copy_cleanup()?;
            }
            let row = exact_closed_history_copy(connection, request.request(), &history).await?;
            let change = request.expected().record_hot_object_history_removed(&request, audit_time(connection).await?)
                .map_err(|error| PostgresStorageError::conflict(error.to_string()))?;
            if let Some(id) = row {
                let removed = sql_query("DELETE FROM public.hubuumobject_history WHERE history_id=$1 AND valid_to IS NOT NULL AND (logical_identity #>> '{subject,version}')::uuid = $2 AND (logical_identity #>> '{subject,identity,identity}')::uuid = $3")
                    .bind::<BigInt, _>(id)
                    .bind::<SqlUuid, _>(Uuid::from_bytes(*request.request().target().version().as_bytes()))
                    .bind::<SqlUuid, _>(Uuid::from_bytes(*request.request().target().resource().as_bytes()))
                    .execute(connection).await?;
                if removed != 1 { return Err(PostgresStorageError::conflict("History copy changed during cleanup")); }
            }
            store_control(connection, change.next()).await?;
            Ok::<_, PostgresStorageError>(change.next().clone())
        }).await.map_err(StorageError::from)
    }

    async fn commit_deletion_control(
        &self,
        change: DeletionControlChange,
    ) -> Result<(), StorageError> {
        self.runtime()
            .with_control_transaction(async move |connection| {
                lock_authority(connection, change.previous()).await?;
                store_control(connection, change.next()).await?;
                #[cfg(feature = "integration-test-support")]
                crate::reach_fault_point(
                    crate::PostgresFaultPoint::DeletionControlBeforeReceiptCommit,
                    Some(connection),
                )
                .await?;
                Ok::<_, PostgresStorageError>(())
            })
            .await
            .map_err(StorageError::from)
    }
}
