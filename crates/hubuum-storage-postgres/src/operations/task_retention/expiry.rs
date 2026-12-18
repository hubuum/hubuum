use super::*;
use diesel::sql_types::Timestamptz;
use std::collections::BTreeMap;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReservedKeyExpiry {
    reserved_key: ProtectedTaskKey,
    reservation: ErasedReceiptReservation,
}

#[derive(QueryableByName)]
struct RevisionRow {
    #[diesel(sql_type = BigInt)]
    revision: i64,
}

pub async fn select_expired_task_receipts(
    runtime: &PostgresRuntime,
    request: ReceiptExpirySelection,
) -> Result<Option<ReceiptExpiryBatch>, PostgresStorageError> {
    runtime
        .with_control_transaction(async move |connection| {
            let header = lock_on(connection).await?;
            let rows =
                diesel::sql_query("SELECT public.hubuum_task_receipts_expired($1) AS material")
                    .bind::<Integer, _>(request.limit() as i32)
                    .load::<MaterialRow>(connection)
                    .await?;
            if rows.is_empty() {
                return Ok::<_, PostgresStorageError>(None);
            }
            let mut receipts = Vec::new();
            let mut reserved = BTreeMap::new();
            for row in rows {
                if row.material.get("reserved_key").is_some() {
                    let entry: ReservedKeyExpiry = decode(row.material)?;
                    reserved.insert(entry.reserved_key, entry.reservation);
                } else {
                    receipts.push(decode::<TaskReceipt>(row.material)?.reference().clone());
                }
            }
            receipts.sort_by(|a, b| a.submission().cmp(b.submission()));
            let floor = super::super::task_execution::database_now(connection)
                .await?
                .and_utc();
            Ok(Some(ReceiptExpiryBatch::with_reservations(
                header.revision,
                floor,
                receipts,
                reserved,
            )?))
        })
        .await
}

pub async fn expire_task_receipts(
    runtime: &PostgresRuntime,
    request: ProtectedReceiptExpiry,
) -> Result<TaskControlRevision, PostgresStorageError> {
    runtime
        .with_control_transaction(async move |connection| {
            let batch = request.batch();
            let checkpoint = request.checkpoint();
            let mut targets = batch
                .receipts()
                .iter()
                .map(serde_json::to_value)
                .collect::<Result<Vec<_>, _>>()
                .map_err(|_| {
                    PostgresStorageError::internal("Cannot encode receipt expiry batch")
                })?;
            targets.extend(batch.reservations().iter().map(|(key, reservation)| {
                serde_json::json!({"reserved_key":key,"reservation":reservation})
            }));
            let revision = diesel::sql_query(
                "SELECT public.hubuum_task_receipts_expire($1,$2,$3,$4,$5,$6) AS revision",
            )
            .bind::<BigInt, _>(batch.expected_revision().value())
            .bind::<Timestamptz, _>(batch.floor())
            .bind::<Jsonb, _>(Value::Array(targets))
            .bind::<BigInt, _>(checkpoint.task_revision().value())
            .bind::<SqlUuid, _>(checkpoint.lineage())
            .bind::<SqlUuid, _>(checkpoint.epoch())
            .get_result::<RevisionRow>(connection)
            .await?
            .revision;
            Ok::<_, PostgresStorageError>(TaskControlRevision::new(revision)?)
        })
        .await
}
