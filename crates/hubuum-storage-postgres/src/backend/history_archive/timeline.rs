//! One read-only snapshot for all direct timeline pins and live grants.
use super::*;
use sha2::{Digest, Sha256};
use std::fmt::Write as _;

fn changed() -> PostgresStorageError {
    PostgresStorageError::conflict("Archive timeline changed. Request a new window")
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

    pub(super) async fn validate_on(
        self,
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
        self.validate_pins_on(connection).await?;
        if &catalog != check.catalog() {
            return Err(changed());
        }
        Ok(())
    }

    pub(super) async fn validate_pins_on(
        &self,
        connection: &mut PostgresConnection,
    ) -> Result<(), PostgresStorageError> {
        let decision = archive_execution!(
            sql_query(
                "SELECT * FROM public.hubuum_history_archive_validate_timeline(
                    $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,COALESCE($11,'infinity'::timestamptz),$12,$13,$14,$15)"
            ),
            self.check.permit()
        )
        .bind::<SqlUuid, _>(Uuid::from_bytes(*self.check.resource().as_bytes()))
        .bind::<SqlUuid, _>(Uuid::from_bytes(*self.check.actor().as_bytes()))
        .bind::<Jsonb, _>(&self.shared)
        .bind::<Jsonb, _>(&self.pins)
        .get_result::<Decision>(connection)
        .await
        .optional()?
        .ok_or_else(|| PostgresStorageError::not_found("History request unavailable"))?;
        self.check.validate_time(decision.observed_at)?;
        if !decision.unchanged {
            return Err(changed());
        }
        Ok(())
    }
}
