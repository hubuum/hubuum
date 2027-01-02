//! One snapshot for registration and each later access to an ordered timeline.
use super::*;
use crate::operations::database_now;
use diesel::sql_types::Array;
use hubuum_storage_core::HistoryArchiveTimelineFragments;
use sha2::{Digest, Sha256};
use std::fmt::Write as _;

fn changed() -> PostgresStorageError {
    PostgresStorageError::conflict("Archive timeline changed. Request a new window")
}

/// Read the catalog once under its ordinary publication lock. Observe every
/// source before taking the shared capacity lock. A refused save commits the
/// earlier pins and expired-pin cleanup, just like ordered point admissions.
pub(super) async fn capture_batch_on(
    connection: &mut PostgresConnection,
    batch: HistoryArchiveTimelineBatch<'_>,
) -> Result<HistoryArchiveTimelineAdmissions, PostgresStorageError> {
    let permit = batch.permit();
    let first = &batch.requests()[0];
    let catalog = catalog::load(
        connection,
        first.selection().resource(),
        true,
        permit.application(),
    )
    .await?;
    if catalog.generation() != first.generation() {
        return Err(changed());
    }
    let mut prepared = Vec::with_capacity(batch.requests().len());
    for request in batch.requests() {
        // Keep preparation failures in order. A later invalid projection
        // must not mask an earlier refusal or discard its saved prefix.
        let capture = capture_input_on(connection, request, &catalog, permit)
            .await
            .map_err(StorageError::from)
            .and_then(|(input, now)| {
                HistoryArchiveCapture::capture_for_execution(
                    request.clone(),
                    &catalog,
                    permit,
                    input,
                    now,
                    None,
                )
            });
        let stop = capture.is_err();
        prepared.push(capture);
        if stop {
            break;
        }
    }
    let mut pins = Vec::with_capacity(prepared.len());
    for result in prepared {
        let capture = match result {
            Ok(pin) => pin,
            Err(error) => return Ok(batch.refused(pins, error)?),
        };
        if !save_on(connection, &capture, None, permit.application()).await? {
            return Ok(batch.refused(pins, capture.staging_budget_error())?);
        }
        pins.push(capture);
    }
    Ok(batch.complete(pins)?)
}

#[derive(QueryableByName)]
struct Decision {
    #[diesel(sql_type = Bool)]
    unchanged: bool,
    #[diesel(sql_type = Timestamptz)]
    observed_at: DateTime<Utc>,
}

pub(super) struct Evidence<'a> {
    check: &'a HistoryArchiveTimelineCheck<'a>,
    shared: Value,
    pins: Value,
}

impl<'a> Evidence<'a> {
    /// Project one bounded capture at a time before opening the transaction.
    /// The checked pins share an execution, subject and generation. Send
    /// these once, preserving all other fields including the exact charge.
    pub(super) fn new(
        check: &'a HistoryArchiveTimelineCheck<'a>,
    ) -> Result<Self, PostgresStorageError> {
        let mut shared = serde_json::Map::new();
        let mut pins = Vec::with_capacity(check.pins().len());
        for &capture in check.pins() {
            let mut pin = serde_json::to_value(capture)
                .map_err(|e| PostgresStorageError::invalid_persisted_value("timeline pin", e))?;
            let fields = pin.as_object_mut().ok_or_else(changed)?;
            for key in ["execution", "principal", "generation", "runtime", "fence"] {
                let value = fields.remove(key).ok_or_else(changed)?;
                if pins.is_empty() {
                    shared.insert(key.to_owned(), value);
                } else if shared.get(key) != Some(&value) {
                    return Err(changed());
                }
            }
            if let Some(row) = capture.hot() {
                let mut digest = String::with_capacity(64);
                for byte in Sha256::digest(row.collection().description().as_bytes()) {
                    write!(digest, "{byte:02x}").expect("writing to a String cannot fail");
                }
                *pin.pointer_mut("/hot/payload/description")
                    .ok_or_else(changed)? = Value::String(digest);
            }
            pins.push(pin);
        }
        Ok(Self {
            check,
            shared: Value::Object(shared),
            pins: Value::Array(pins),
        })
    }

    async fn validate_scope_on(
        &self,
        connection: &mut PostgresConnection,
    ) -> Result<(), PostgresStorageError> {
        let check = self.check;
        path::check_access(
            connection,
            check.principal(),
            check.actor(),
            check.local_admin(),
            &[(check.collection(), check.resource(), check.current_name())],
            None,
        )
        .await?;
        // Compare the logical catalog, including legacy and packed rows.
        // A generation alone would not catch a substituted descriptor.
        let catalog = catalog::load(
            connection,
            check.resource(),
            false,
            check.permit().application(),
        )
        .await?;
        if &catalog != check.catalog() {
            return Err(changed());
        }
        Ok(())
    }

    pub(super) async fn validate_on(
        self,
        connection: &mut PostgresConnection,
    ) -> Result<(), PostgresStorageError> {
        self.validate_scope_on(connection).await?;
        self.validate_pins_on(connection).await
    }

    pub(super) async fn validate_pins_on(
        &self,
        connection: &mut PostgresConnection,
    ) -> Result<(), PostgresStorageError> {
        let decision = archive_execution!(
            sql_query(
                "SELECT * FROM public.hubuum_history_archive_validate_timeline(
                    $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,COALESCE($11,'infinity'::timestamptz),$12,$13,$14,$15,$16)"
            ),
            self.check.permit()
        )
        .bind::<SqlUuid, _>(Uuid::from_bytes(*self.check.resource().as_bytes()))
        .bind::<SqlUuid, _>(Uuid::from_bytes(*self.check.actor().as_bytes()))
        .bind::<Jsonb, _>(&self.shared)
        .bind::<Jsonb, _>(&self.pins)
        .bind::<Nullable<SqlUuid>, _>(self.check.checkpoint())
        .get_result::<Decision>(connection)
        .await
        .optional()?;
        self.enforce(decision)
    }

    pub(super) async fn stage_on(
        &self,
        connection: &mut PostgresConnection,
        stage: &HistoryArchiveTimelineStage<'_>,
    ) -> Result<(), PostgresStorageError> {
        self.validate_scope_on(connection).await?;
        self.stage_pins_on(connection, stage).await?;
        require_archive_task_lease(
            connection,
            self.check.permit().execution_scope().task_lease(),
        )
        .await?;
        self.check
            .validate_time(database_now(connection).await?.and_utc())?;
        Ok(())
    }

    pub(super) async fn stage_pins_on(
        &self,
        connection: &mut PostgresConnection,
        stage: &HistoryArchiveTimelineStage<'_>,
    ) -> Result<(), PostgresStorageError> {
        let decision = archive_execution!(
            sql_query(
                "SELECT * FROM public.hubuum_history_archive_stage_timeline(
                    $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,COALESCE($11,'infinity'::timestamptz),
                    $12,$13,$14,$15,$16,$17,$18)"
            ),
            self.check.permit()
        )
        .bind::<SqlUuid, _>(Uuid::from_bytes(*self.check.resource().as_bytes()))
        .bind::<SqlUuid, _>(Uuid::from_bytes(*self.check.actor().as_bytes()))
        .bind::<Jsonb, _>(&self.shared)
        .bind::<Jsonb, _>(&self.pins)
        .bind::<SqlUuid, _>(stage.id())
        .bind::<Binary, _>(stage.header())
        .bind::<Array<Nullable<Binary>>, _>(stage.rows())
        .get_result::<Decision>(connection)
        .await
        .optional()?;
        self.enforce(decision)
    }

    fn enforce(&self, decision: Option<Decision>) -> Result<(), PostgresStorageError> {
        let decision = decision
            .ok_or_else(|| PostgresStorageError::not_found("History request unavailable"))?;
        self.check.validate_time(decision.observed_at)?;
        if !decision.unchanged {
            return Err(changed());
        }
        Ok(())
    }
}

#[derive(QueryableByName)]
struct StoredMember {
    #[diesel(sql_type = Text)]
    material: String,
    #[diesel(sql_type = Nullable<Binary>)]
    header: Option<Vec<u8>>,
    #[diesel(sql_type = Nullable<Binary>)]
    body: Option<Vec<u8>>,
}

/// Load only an enrolled checkpoint. The original producer and runtime are
/// part of the captured evidence and must never be replaced by this reader.
pub(super) async fn load_on(
    connection: &mut PostgresConnection,
    id: Uuid,
    principal: PrincipalIdentity,
    permit: &HistoryArchiveExecutionPermit,
) -> Result<Option<HistoryArchiveTimelineSnapshot>, PostgresStorageError> {
    let mut members = archive_execution!(
        sql_query(
            "SELECT material, header, body FROM public.hubuum_history_archive_load_timeline(
                $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,COALESCE($11,'infinity'::timestamptz),$12,$13)
             ORDER BY ordinal"
        ),
        permit
    )
    .bind::<SqlUuid, _>(id)
    .bind::<SqlUuid, _>(Uuid::from_bytes(*principal.as_bytes()))
    .load::<StoredMember>(connection)
    .await?;
    let Some(first) = members.first_mut() else {
        return Ok(None);
    };
    let header = first.header.take().ok_or_else(changed)?;
    let mut pins = Vec::with_capacity(members.len());
    let mut rows = Vec::with_capacity(members.len());
    for member in members {
        pins.push(decode::<HistoryArchiveCapture>(&member.material)?);
        rows.push(member.body);
    }
    let catalog = catalog::load(
        connection,
        pins[0].selection().resource(),
        false,
        permit.application(),
    )
    .await?;
    let now = database_now(connection).await?.and_utc();
    let snapshot = HistoryArchiveTimelineFragments::new(header, rows)?
        .restore(id, principal, catalog, pins, permit, now)?;
    Ok(Some(snapshot))
}
