//! The events settings row serializes policy changes, slot edits, admission
//! and actual purge. Never release a charge merely because transport finished.
use super::runtime_settings::lock_event_settings;
use super::{event_record::append_event, history::history_identity};
use crate::PostgresRevision;
use crate::schema::{lifecycle_delivery_reservations as rows, lifecycle_delivery_slots as slots};
use crate::{PostgresConnection, PostgresRuntime, PostgresStorageError, validate_persisted};
use chrono::{DateTime, Utc};
use diesel::prelude::*;
use diesel_async::RunQueryDsl;
use hubuum_domain::{CollectionId, PrincipalIdentity, ResourceIdentity, ResourceRevision};
use hubuum_events_core::{EntityType, EventEnvelope};
use hubuum_storage_core::{
    LifecycleDeliveryBudget, LifecycleDeliveryChange, LifecycleDeliveryScope,
    LifecycleDeliverySlot, LifecycleGap, LifecycleGapAcknowledgement, LifecycleGapHistory,
    LifecycleGapReview, LifecycleGapTarget, lifecycle_visibility_deadline,
};
use std::collections::BTreeMap;
use uuid::Uuid;

fn uuid(identity: ResourceIdentity) -> Uuid {
    Uuid::from_bytes(*identity.as_bytes())
}

fn collection(scope: LifecycleDeliveryScope) -> Option<Uuid> {
    match scope {
        LifecycleDeliveryScope::System => None,
        LifecycleDeliveryScope::Collection { collection_uuid } => Some(uuid(collection_uuid)),
    }
}

fn scope(value: Option<Uuid>) -> Result<LifecycleDeliveryScope, PostgresStorageError> {
    match value {
        None => Ok(LifecycleDeliveryScope::System),
        Some(id) => Ok(LifecycleDeliveryScope::Collection {
            collection_uuid: validate_persisted(
                "lifecycle scope",
                ResourceIdentity::from_bytes(*id.as_bytes()),
            )?,
        }),
    }
}

#[derive(Queryable, Selectable)]
#[diesel(table_name = slots)]
struct Slot {
    subscription_uuid: Uuid,
    collection_uuid: Option<Uuid>,
    gap_seconds: i32,
    retire_at: Option<DateTime<Utc>>,
    gap_revision: i64,
    omitted: Option<i64>,
    first_observed: Option<DateTime<Utc>>,
    last_observed: Option<DateTime<Utc>>,
    gap_until: Option<DateTime<Utc>>,
    gap_id: Uuid,
    source_generation: Uuid,
    acknowledged_revision: Option<i64>,
    acknowledged_configuration: Option<i64>,
    acknowledged_generation: Option<Uuid>,
    acknowledged_actor: Option<Uuid>,
}

impl Slot {
    fn decode(self) -> Result<LifecycleDeliverySlot, PostgresStorageError> {
        let gap = match (self.first_observed, self.last_observed, self.gap_until) {
            (None, None, None) if self.gap_revision == 0 && self.omitted == Some(0) => None,
            (Some(first), Some(last), Some(until)) => Some(LifecycleGap::try_new(
                self.gap_revision,
                self.omitted,
                first,
                last,
                until,
            )?),
            _ => return Err(PostgresStorageError::database("Invalid lifecycle gap")),
        };
        let resource = |id: Uuid| {
            validate_persisted(
                "lifecycle identity",
                ResourceIdentity::from_bytes(*id.as_bytes()),
            )
        };
        let review = match (
            self.acknowledged_revision,
            self.acknowledged_configuration,
            self.acknowledged_generation,
            self.acknowledged_actor,
        ) {
            (None, None, None, None) => None,
            (Some(revision), Some(configuration), Some(generation), Some(actor)) => {
                Some(LifecycleGapReview::new(
                    validate_persisted("reviewed revision", ResourceRevision::new(revision))?,
                    validate_persisted(
                        "reviewed configuration",
                        ResourceRevision::new(configuration),
                    )?,
                    resource(generation)?,
                    validate_persisted(
                        "reviewer",
                        PrincipalIdentity::from_bytes(*actor.as_bytes()),
                    )?,
                ))
            }
            _ => {
                return Err(PostgresStorageError::database(
                    "Incomplete lifecycle acknowledgement",
                ));
            }
        };
        Ok(LifecycleDeliverySlot::from_retained(
            scope(self.collection_uuid)?,
            self.gap_seconds,
            self.retire_at,
            gap,
            LifecycleGapHistory::new(
                resource(self.gap_id)?,
                resource(self.source_generation)?,
                review,
            ),
        )?)
    }
}

async fn lookup(
    conn: &mut PostgresConnection,
    id: Uuid,
) -> Result<Option<LifecycleDeliverySlot>, PostgresStorageError> {
    slots::table
        .find(id)
        .select(Slot::as_select())
        .first(conn)
        .await
        .optional()?
        .map(Slot::decode)
        .transpose()
}

pub(crate) async fn read(
    runtime: &PostgresRuntime,
    subscription: ResourceIdentity,
) -> Result<Option<LifecycleDeliverySlot>, PostgresStorageError> {
    runtime
        .with_read_connection(async |conn| lookup(conn, uuid(subscription)).await)
        .await
}

pub(crate) async fn change(
    runtime: &PostgresRuntime,
    subscription: ResourceIdentity,
    change: LifecycleDeliveryChange,
) -> Result<(), PostgresStorageError> {
    let id = uuid(subscription);
    runtime
        .with_transaction(async |conn| -> Result<_, PostgresStorageError> {
            let settings = lock_event_settings(conn).await?;
            let policy = settings.lifecycle_delivery_limits();
            match change {
                LifecycleDeliveryChange::Reserve { scope } => {
                    let existing = lookup(conn, id).await?;
                    let retained = slots::table.count().get_result::<i64>(conn).await?;
                    let slot =
                        LifecycleDeliverySlot::reserve(existing, scope, policy, retained as u64)?;
                    if existing.is_none() {
                        diesel::insert_into(slots::table)
                            .values((
                                slots::subscription_uuid.eq(id),
                                slots::collection_uuid.eq(collection(scope)),
                                slots::gap_seconds.eq(slot.gap_seconds()),
                            ))
                            .execute(conn)
                            .await?;
                    }
                }
                LifecycleDeliveryChange::Acknowledge(request) => {
                    let mut slot = lookup(conn, id).await?.ok_or_else(|| {
                        PostgresStorageError::not_found("Lifecycle slot not found")
                    })?;
                    let current = lock_target(conn, request).await?;
                    if let Some(event) =
                        slot.acknowledge(subscription, request, current, Utc::now())?
                    {
                        persist_gap(conn, id, slot).await?;
                        append_event(conn, &event).await?;
                    }
                }
                LifecycleDeliveryChange::Retire => {
                    let mut current = lookup(conn, id).await?.ok_or_else(|| {
                        PostgresStorageError::not_found("Lifecycle slot not found")
                    })?;
                    current.retire(Utc::now(), policy)?;
                    diesel::update(slots::table.find(id))
                        .set(slots::retire_at.eq(current.retire_at()))
                        .execute(conn)
                        .await?;
                }
                LifecycleDeliveryChange::Complete { event } => {
                    let key = (event.as_uuid(), id);
                    let seconds = rows::table
                        .find(key)
                        .select(rows::visibility_seconds)
                        .first::<i32>(conn)
                        .await
                        .optional()?
                        .ok_or_else(|| {
                            PostgresStorageError::not_found("Lifecycle reservation not found")
                        })?;
                    let after = lifecycle_visibility_deadline(Utc::now(), seconds)?;
                    diesel::update(rows::table.find(key).filter(rows::purge_after.is_null()))
                        .set(rows::purge_after.eq(Some(after)))
                        .execute(conn)
                        .await?;
                }
            }
            Ok(())
        })
        .await
}

#[derive(Insertable)]
#[diesel(table_name=rows)]
struct Reservation {
    event_uuid: Uuid,
    subscription_uuid: Uuid,
    visibility_seconds: i32,
}

async fn insert_reservations(
    conn: &mut PostgresConnection,
    pending: &[Reservation],
) -> Result<(), PostgresStorageError> {
    let inserted = diesel::insert_into(rows::table)
        .values(pending)
        .execute(conn)
        .await?;
    if inserted != pending.len() {
        return Err(PostgresStorageError::conflict(
            "Incomplete lifecycle reservation",
        ));
    }
    Ok(())
}

pub(super) async fn fanout(
    conn: &mut PostgresConnection,
    events: &[EventEnvelope],
) -> Result<(), PostgresStorageError> {
    if !events
        .iter()
        .any(|event| event.entity_type() == EntityType::Lifecycle)
    {
        return Ok(());
    }
    let settings = lock_event_settings(conn).await?;
    let mut active = BTreeMap::<_, Vec<_>>::new();
    for row in slots::table
        .filter(slots::retire_at.is_null())
        .order(slots::subscription_uuid.asc())
        .select(Slot::as_select())
        .load::<Slot>(conn)
        .await?
    {
        let id = row.subscription_uuid;
        let slot = row.decode()?;
        active.entry(slot.scope()).or_default().push((id, slot));
    }
    if active.is_empty() {
        return Ok(());
    }
    let mut budget = LifecycleDeliveryBudget::new(settings.lifecycle_delivery_limits(), Utc::now());
    // Include terminal rows and rows owned by tombstones. Read the counts
    // once for this batch, then charge subsequent inserts in memory.
    for (key, count) in rows::table
        .inner_join(slots::table)
        .group_by(slots::collection_uuid)
        .select((slots::collection_uuid, diesel::dsl::count_star()))
        .load::<(Option<Uuid>, i64)>(conn)
        .await?
    {
        budget.charge(scope(key)?, count as u64)?;
    }
    let mut changed = BTreeMap::new();
    let mut pending = Vec::new();
    for event in events {
        let Some(key) = LifecycleDeliveryScope::for_dispatch(event)? else {
            continue;
        };
        let Some(matches) = active.get_mut(&key) else {
            continue;
        };
        for (id, slot) in matches {
            if let Some(visibility_seconds) = budget.admit(slot)? {
                pending.push(Reservation {
                    event_uuid: event.event_id(),
                    subscription_uuid: *id,
                    visibility_seconds,
                });
                if pending.len() == 1024 {
                    insert_reservations(conn, &pending).await?;
                    pending.clear();
                }
            } else {
                changed.insert(*id, *slot);
            }
        }
    }
    if !pending.is_empty() {
        insert_reservations(conn, &pending).await?;
    }
    for (id, slot) in changed {
        persist_gap(conn, id, slot).await?;
    }
    Ok(())
}

async fn lock_target(
    conn: &mut PostgresConnection,
    request: LifecycleGapAcknowledgement,
) -> Result<LifecycleGapTarget, PostgresStorageError> {
    use crate::schema::{collections, event_subscriptions as sub, principals};
    use serde_json::Value;
    let (revision, identity, collection) = sub::table
        .find(request.subscription().id())
        .for_share()
        .select((sub::revision, sub::logical_identity, sub::collection_id))
        .first::<(PostgresRevision, Option<Value>, Option<i32>)>(conn)
        .await?;
    let actor = principals::table
        .find(request.actor().id())
        .for_share()
        .select(principals::logical_identity)
        .first::<Option<Value>>(conn)
        .await?;
    let collection = if let Some(id) = collection {
        let evidence = collections::table
            .find(id)
            .for_share()
            .select(collections::logical_identity)
            .first::<Option<Value>>(conn)
            .await?;
        Some((CollectionId::new(id)?, history_identity(evidence)?))
    } else {
        None
    };
    Ok(LifecycleGapTarget::resolve(
        &history_identity(identity)?,
        revision.into_domain(),
        &history_identity(actor)?,
        collection.as_ref().map(|(id, evidence)| (*id, evidence)),
    )?)
}

async fn persist_gap(
    conn: &mut PostgresConnection,
    id: Uuid,
    slot: LifecycleDeliverySlot,
) -> Result<(), PostgresStorageError> {
    let acknowledged = slot.latest_acknowledgement();
    let gap = slot
        .gap()
        .ok_or_else(|| PostgresStorageError::internal("Missing lifecycle gap"))?;
    let written = diesel::update(slots::table.find(id))
        .set((
            slots::gap_revision.eq(gap.revision()),
            slots::omitted.eq(gap.omitted()),
            slots::first_observed.eq(Some(gap.first())),
            slots::last_observed.eq(Some(gap.last())),
            slots::gap_until.eq(Some(gap.until())),
            slots::gap_seconds.eq(slot.gap_seconds()),
            slots::acknowledged_revision.eq(acknowledged.map(|a| a.revision().get())),
            slots::acknowledged_configuration.eq(acknowledged.map(|a| a.configuration().get())),
            slots::acknowledged_generation.eq(acknowledged.map(|a| uuid(a.generation()))),
            slots::acknowledged_actor
                .eq(acknowledged.map(|a| Uuid::from_bytes(*a.actor().as_bytes()))),
        ))
        .execute(conn)
        .await?;
    if written != 1 {
        return Err(PostgresStorageError::conflict(
            "Lifecycle gap not persisted",
        ));
    }
    Ok(())
}

/// The caller still owns the archive claim and has just purged its source rows.
/// Compare the immutable audit scope, never the current integer collection ID.
pub(super) async fn advance_sources(
    conn: &mut PostgresConnection,
    claim: Uuid,
) -> Result<(), PostgresStorageError> {
    lock_event_settings(conn).await?;
    diesel::sql_query(
        "WITH scopes AS (
            SELECT DISTINCT fact #> '{metadata,lifecycle,scope}' AS scope
            FROM event_retention_batches b, LATERAL jsonb_array_elements(b.event_documents) fact
            WHERE b.claim_id=$1 AND fact->>'entity_type'='lifecycle'
        )
        UPDATE lifecycle_delivery_slots s SET source_generation=gen_random_uuid()
        FROM scopes WHERE (scope->>'kind'='system' AND s.collection_uuid IS NULL)
            OR (scope->>'kind'='collection' AND scope->>'collection_uuid'=s.collection_uuid::text)",
    )
    .bind::<diesel::sql_types::Uuid, _>(claim)
    .execute(conn)
    .await?;
    Ok(())
}

pub(super) async fn purge(
    conn: &mut PostgresConnection,
    limit: i64,
) -> Result<(), PostgresStorageError> {
    use diesel::sql_types::BigInt;
    lock_event_settings(conn).await?;
    let removed = diesel::sql_query("DELETE FROM lifecycle_delivery_reservations WHERE (event_uuid,subscription_uuid) IN (
        SELECT event_uuid,subscription_uuid FROM lifecycle_delivery_reservations
        WHERE purge_after<=CURRENT_TIMESTAMP ORDER BY purge_after,event_uuid,subscription_uuid LIMIT $1)")
        .bind::<BigInt, _>(limit).execute(conn).await?;
    diesel::sql_query("DELETE FROM lifecycle_delivery_slots WHERE subscription_uuid IN (
        SELECT s.subscription_uuid FROM lifecycle_delivery_slots s WHERE retire_at<=CURRENT_TIMESTAMP
        AND NOT EXISTS (SELECT FROM lifecycle_delivery_reservations r WHERE r.subscription_uuid=s.subscription_uuid)
        ORDER BY retire_at,subscription_uuid LIMIT $1)")
        .bind::<BigInt, _>(limit - removed as i64).execute(conn).await?;
    Ok(())
}
