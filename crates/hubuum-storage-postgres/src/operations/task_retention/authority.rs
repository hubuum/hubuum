//! Administrative replacement and consistent capture of protected task state.

use super::*;
use serde::de::DeserializeOwned;

#[derive(Deserialize)]
struct Capture {
    history_lifecycle: HistoryLifecycleAuthority,
    task_control: TaskControlState,
    deletion: DeletionControlState,
    application: Value,
    system_identifier: String,
    wal_file: String,
    lsn: String,
    task_reapplication: Option<TaskControlReapplication>,
}

#[derive(QueryableByName)]
struct EncodedMaterial {
    #[diesel(sql_type = Text)]
    material: String,
}

impl EncodedMaterial {
    fn decode<T: DeserializeOwned>(self) -> Result<T, PostgresStorageError> {
        serde_json::from_str(&self.material).map_err(|error| {
            PostgresStorageError::invalid_persisted_value("task retention authority", error)
        })
    }
}

pub(crate) async fn state_on(
    connection: &mut PostgresConnection,
) -> Result<TaskControlState, PostgresStorageError> {
    let row = diesel::sql_query("SELECT public.hubuum_task_control_read()::text AS material")
        .get_result::<EncodedMaterial>(connection)
        .await?;
    row.decode()
}

#[derive(Default)]
struct CaptureTiming {
    setup_us: u64,
    query_us: u64,
    decode_us: u64,
    bytes: usize,
}

pub(crate) async fn capture_control_checkpoint(
    runtime: &PostgresRuntime,
) -> Result<ControlCheckpointCapture, PostgresStorageError> {
    let mut clock = AdmissionClock::start();
    let mut timing = CaptureTiming::default();
    let capture = runtime
        .with_control_connection(async |connection| {
            timing.setup_us = clock.mark();
            // Include transfer and driver text materialization in the query phase.
            let row =
                diesel::sql_query("SELECT public.hubuum_task_control_capture()::text AS material")
                    .get_result::<EncodedMaterial>(connection)
                    .await?;
            timing.query_us = clock.mark();
            timing.bytes = row.material.len();
            let capture = decode_capture(row)?;
            timing.decode_us = clock.mark();
            Ok::<_, PostgresStorageError>(capture)
        })
        .await?;
    if clock.started.is_some() {
        let finish_us = clock.mark();
        tracing::debug!(
            target: ADMISSION_LOG,
            message = "PostgreSQL checkpoint capture completed",
            total_us = clock.elapsed_us,
            setup_us = timing.setup_us,
            query_us = timing.query_us,
            decode_us = timing.decode_us,
            finish_us,
            bytes = timing.bytes,
        );
    }
    Ok(capture)
}

fn decode_capture(row: EncodedMaterial) -> Result<ControlCheckpointCapture, PostgresStorageError> {
    // Decode the complete bounded snapshot directly into its validated types.
    // A generic JSON value would allocate a second tree for every receipt before
    // performing exactly the same fallible domain deserialization.
    let capture: Capture = row.decode()?;
    let application = crate::backend::deletion_control::decode_application(capture.application)?;
    let mut deletion = DeletionControlCapture::new(
        capture.deletion,
        DeletionRecoveryPosition::postgresql(
            capture.system_identifier,
            capture.wal_file,
            capture.lsn,
        )?,
    );
    if let Some(receipt) = application
        .reapplication()
        .filter(|receipt| receipt.fence() == application.fence())
    {
        deletion = deletion.with_reapplication(receipt.clone())?;
    }
    let mut combined = ControlCheckpointCapture::new(deletion, capture.task_control)?
        .with_history_lifecycle(capture.history_lifecycle);
    if let Some(receipt) = capture.task_reapplication {
        combined = combined.with_task_reapplication(receipt)?;
    }
    Ok(combined)
}

pub(crate) async fn lock_expected_on(
    connection: &mut PostgresConnection,
    expected: &TaskControlState,
) -> Result<(), PostgresStorageError> {
    lock_on(connection).await?;
    if state_on(connection).await? != *expected {
        return Err(PostgresStorageError::conflict(
            "Task retention authority changed; recapture before retrying",
        ));
    }
    Ok(())
}

/// Replace only the reviewed generation and its byte charge under the task
/// control lock. Other receipts, holds and purge manifests can be numerous.
pub(crate) async fn store_receipt_erasure_on(
    connection: &mut PostgresConnection,
    key: &ProtectedTaskKey,
    reservation: &ErasedReceiptReservation,
    revision: TaskControlRevision,
) -> Result<(), PostgresStorageError> {
    let encoded = canonical(&serde_json::json!({"reserved_key":key,"reservation":reservation}))?;
    let changed = diesel::sql_query(
        "WITH removed AS (
            DELETE FROM hubuum_control.task_receipts WHERE protected_key=$1 AND generation=$2
            RETURNING encoded_bytes
         ), previous AS (
            SELECT encoded_bytes FROM hubuum_control.erased_task_key_reservations
            WHERE protected_key=$1 AND generation=$2
         ), saved AS (
            INSERT INTO hubuum_control.erased_task_key_reservations AS k
                (protected_key,generation,expires_at,material,encoded_bytes)
            SELECT $1,$2,$3,$4::text::jsonb->'reservation',octet_length($4::text)
            WHERE EXISTS (SELECT FROM removed) OR EXISTS (SELECT FROM previous)
            ON CONFLICT (protected_key) DO UPDATE SET material=EXCLUDED.material, encoded_bytes=EXCLUDED.encoded_bytes
            WHERE k.generation=EXCLUDED.generation AND k.expires_at=EXCLUDED.expires_at
            RETURNING encoded_bytes
         ) UPDATE hubuum_control.task_retention_control
           SET revision=$5, receipt_bytes=receipt_bytes+saved.encoded_bytes
                -COALESCE((SELECT encoded_bytes FROM removed),(SELECT encoded_bytes FROM previous))
           FROM saved WHERE id=1 AND revision=$5-1"
    ).bind::<Text,_>(key.as_str()).bind::<SqlUuid,_>(reservation.generation().value())
        .bind::<diesel::sql_types::Timestamptz,_>(reservation.expires_at()).bind::<Text,_>(encoded)
        .bind::<BigInt,_>(revision.value()).execute(connection).await?;
    if changed != 1 {
        return Err(PostgresStorageError::conflict(
            "The reviewed receipt changed during erasure",
        ));
    }
    Ok(())
}

/// Privileged administration/recovery only. No runtime SECURITY DEFINER wrapper
/// permits wholesale replacement of protected receipt or deletion material.
pub(crate) async fn store_state_on(
    connection: &mut PostgresConnection,
    state: &TaskControlState,
) -> Result<(), PostgresStorageError> {
    state.validate()?;
    let value = serde_json::to_value(state)
        .map_err(|_| PostgresStorageError::internal("Cannot encode task control"))?;
    let reservations = state
        .reserved_keys()
        .iter()
        .map(|(key, reservation)| {
            canonical(&serde_json::json!({"reserved_key":key,"reservation":reservation}))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let reserved_bytes = reservations.iter().map(String::len).sum::<usize>();
    let receipt_bytes = state
        .receipts()
        .iter()
        .try_fold(reserved_bytes, |sum, receipt| {
            receipt.encoded_bytes().map(|bytes| sum + bytes)
        })?;
    let retention_bytes=canonical(&serde_json::json!({"policies":state.policies(),"holds":state.holds(),"purge_batches":state.purge_batches()}))?.len();
    diesel::sql_query("DELETE FROM hubuum_control.task_purge_targets")
        .execute(connection)
        .await?;
    diesel::sql_query("DELETE FROM hubuum_control.task_receipts")
        .execute(connection)
        .await?;
    diesel::sql_query("DELETE FROM hubuum_control.erased_task_key_reservations")
        .execute(connection)
        .await?;
    diesel::sql_query("DELETE FROM hubuum_control.task_retention_policies")
        .execute(connection)
        .await?;
    diesel::sql_query("DELETE FROM hubuum_control.task_retention_holds")
        .execute(connection)
        .await?;
    diesel::sql_query("DELETE FROM hubuum_control.task_purge_batches")
        .execute(connection)
        .await?;
    // Canonical strings supply exact encoded bytes without JSONB whitespace.
    let records = state
        .receipts()
        .iter()
        .map(canonical)
        .collect::<Result<Vec<_>, _>>()?;
    diesel::sql_query("INSERT INTO hubuum_control.task_receipts(task_identity,principal_identity,protected_key,generation,material,encoded_bytes,expires_at) SELECT (r #>> '{ticket,receipt,task}')::uuid,(r #>> '{ticket,receipt,submission,principal}')::uuid,r #>> '{ticket,receipt,submission,protected_key}',(r #>> '{ticket,receipt,generation}')::uuid,r,octet_length(encoded),CASE WHEN r #>> '{outcome,state}'='may_execute' THEN NULL ELSE COALESCE(r #>> '{outcome,finished_at}',r #>> '{outcome,settled_at}')::timestamptz+make_interval(secs=>(r->>'window_secs')::double precision) END FROM unnest($1::text[]) encoded CROSS JOIN LATERAL (SELECT encoded::jsonb r) record")
        .bind::<diesel::sql_types::Array<Text>,_>(records).execute(connection).await?;
    diesel::sql_query("INSERT INTO hubuum_control.erased_task_key_reservations(protected_key,generation,expires_at,material,encoded_bytes)
        SELECT r->>'reserved_key',(r#>>'{reservation,generation}')::uuid,(r#>>'{reservation,expires_at}')::timestamptz,
        r->'reservation',octet_length(encoded)
        FROM unnest($1::text[]) encoded CROSS JOIN LATERAL (SELECT encoded::jsonb r) record")
        .bind::<diesel::sql_types::Array<Text>,_>(reservations).execute(connection).await?;
    let policies = state
        .policies()
        .values()
        .map(canonical)
        .collect::<Result<Vec<_>, _>>()?;
    diesel::sql_query("INSERT INTO hubuum_control.task_retention_policies(revision,material,encoded_bytes) SELECT (encoded::jsonb->>'revision')::bigint,encoded::jsonb,octet_length(encoded) FROM unnest($1::text[]) encoded")
        .bind::<diesel::sql_types::Array<Text>,_>(policies).execute(connection).await?;
    let holds = state
        .holds()
        .values()
        .map(canonical)
        .collect::<Result<Vec<_>, _>>()?;
    diesel::sql_query("INSERT INTO hubuum_control.task_retention_holds(id,task_identity,material,encoded_bytes) SELECT (encoded::jsonb->>'id')::uuid,(encoded::jsonb->>'task')::uuid,encoded::jsonb,octet_length(encoded) FROM unnest($1::text[]) encoded")
        .bind::<diesel::sql_types::Array<Text>,_>(holds).execute(connection).await?;
    let batches = state
        .purge_batches()
        .values()
        .map(canonical)
        .collect::<Result<Vec<_>, _>>()?;
    diesel::sql_query("INSERT INTO hubuum_control.task_purge_batches(id,material,encoded_bytes) SELECT (encoded::jsonb #>> '{ticket,manifest,id}')::uuid,encoded::jsonb,octet_length(encoded) FROM unnest($1::text[]) encoded")
        .bind::<diesel::sql_types::Array<Text>,_>(batches).execute(connection).await?;
    diesel::sql_query("INSERT INTO hubuum_control.task_purge_targets(task_identity,scope,batch_id) SELECT task::uuid,b.material #>> '{ticket,manifest,scope}',b.id FROM hubuum_control.task_purge_batches b CROSS JOIN LATERAL jsonb_array_elements_text(b.material #> '{ticket,manifest,tasks}') task")
        .execute(connection).await?;
    diesel::sql_query("UPDATE hubuum_control.task_retention_control SET revision=$1,activation=$2,receipt_expiry_floor=$3,current_policy_revision=$4,receipt_count=$5,receipt_bytes=$6,retention_bytes=$7,hold_release_revision=$8 WHERE id=1")
        .bind::<BigInt,_>(state.revision().value()).bind::<Jsonb,_>(&value["activation"])
        .bind::<diesel::sql_types::Timestamptz,_>(state.receipt_expiry_floor())
        .bind::<BigInt,_>(state.policy().revision().value()).bind::<Integer,_>(state.receipt_count() as i32)
        .bind::<BigInt,_>(receipt_bytes as i64).bind::<BigInt,_>(retention_bytes as i64).bind::<BigInt,_>(state.hold_release_revision().value()).execute(connection).await?;
    Ok(())
}
