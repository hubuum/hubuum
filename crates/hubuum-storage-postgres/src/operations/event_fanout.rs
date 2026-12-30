use hubuum_events_core::EventSubscriptionScope;
use std::collections::HashSet;

use super::database_now;
use chrono::NaiveDateTime;
use diesel::PgExpressionMethods;
use diesel::dsl::sql;
use diesel::prelude::{BoolExpressionMethods, ExpressionMethods, JoinOnDsl, QueryDsl};
use diesel::sql_types::{Nullable, Timestamp};
use diesel::{QueryResult, Queryable};
use diesel_async::RunQueryDsl;
use hubuum_domain::{CollectionId, EventDeliveryStatus, EventFanoutSettings, PrincipalId, TaskId};
use hubuum_events_core::{
    Action, ActorKind, CorrelationId, EntityType, EventEntityId, EventEnvelope, EventSequence,
    EventSubscriptionFilter, Provenance, ProvenanceActor, ProvenancePrincipal, is_valid_pair,
};
use hubuum_storage_core::StorageEventFanoutOutcome;
use serde_json::Value;
use uuid::Uuid;

use crate::operations::maintenance::maintenance_state_on_connection;
use crate::{PostgresConnection, PostgresRuntime, PostgresStorageError};

fn invalid_fanout_event(error: impl std::fmt::Debug) -> PostgresStorageError {
    PostgresStorageError::invalid_persisted_value("event fan-out envelope", error)
}

fn invalid_fanout_subscription(error: impl std::fmt::Debug) -> PostgresStorageError {
    PostgresStorageError::invalid_persisted_value("event fan-out subscription", error)
}

#[derive(Queryable)]
struct FanoutEventRow {
    id: i64,
    event_id: Uuid,
    occurred_at: NaiveDateTime,
    entity_type: String,
    entity_id: Option<i32>,
    entity_name: Option<String>,
    collection_id: Option<i32>,
    action: String,
    actor_user_id: Option<i32>,
    actor_kind: String,
    request_id: Option<Uuid>,
    correlation_id: Option<String>,
    summary: String,
    before: Option<Value>,
    after: Option<Value>,
    metadata: Value,
    schema_version: i32,
    initiator_user_id: Option<i32>,
    task_id: Option<i32>,
    trace_id: Option<String>,
    trace_span_id: Option<String>,
    trace_flags: Option<i16>,
    trace_context_version: Option<i16>,
}

impl TryFrom<FanoutEventRow> for EventEnvelope {
    type Error = PostgresStorageError;

    fn try_from(row: FanoutEventRow) -> Result<Self, Self::Error> {
        let entity_type = EntityType::parse(&row.entity_type).map_err(invalid_fanout_event)?;
        let action = Action::parse(&row.action).map_err(invalid_fanout_event)?;
        let actor_kind = ActorKind::parse(&row.actor_kind).map_err(invalid_fanout_event)?;
        let actor_user_id = row
            .actor_user_id
            .map(PrincipalId::new)
            .transpose()
            .map_err(invalid_fanout_event)?;
        let initiator_user_id = row
            .initiator_user_id
            .map(PrincipalId::new)
            .transpose()
            .map_err(invalid_fanout_event)?;
        let actor = ProvenanceActor {
            kind: Some(actor_kind.as_str().to_string()),
            principal: actor_user_id.map(|principal_id| ProvenancePrincipal {
                principal_id,
                name: None,
            }),
        };
        let initiator = initiator_user_id.map(|principal_id| ProvenancePrincipal {
            principal_id,
            name: None,
        });
        let trace_link = super::event_rows::trace_link_from_columns(
            row.trace_id,
            row.trace_span_id,
            row.trace_flags,
            row.trace_context_version,
        )?;
        Self::builder()
            .id(EventSequence::new(row.id).map_err(invalid_fanout_event)?)
            .event_id(row.event_id)
            .occurred_at(row.occurred_at.and_utc())
            .entity_type(entity_type)
            .entity_id(
                row.entity_id
                    .map(EventEntityId::new)
                    .transpose()
                    .map_err(invalid_fanout_event)?,
            )
            .entity_name(row.entity_name)
            .collection_id(
                row.collection_id
                    .map(CollectionId::new)
                    .transpose()
                    .map_err(invalid_fanout_event)?,
            )
            .action(action)
            .actor_user_id(actor_user_id)
            .actor_kind(actor_kind)
            .provenance(Provenance {
                actor,
                initiator,
                task_id: row
                    .task_id
                    .map(TaskId::new)
                    .transpose()
                    .map_err(invalid_fanout_event)?,
            })
            .request_id(row.request_id)
            .correlation_id(
                row.correlation_id
                    .map(CorrelationId::new)
                    .transpose()
                    .map_err(invalid_fanout_event)?,
            )
            .trace_link(trace_link)
            .summary(row.summary)
            .before(row.before)
            .after(row.after)
            .metadata(row.metadata)
            .schema_version(row.schema_version)
            .try_build()
            .map_err(invalid_fanout_event)
    }
}

#[derive(Queryable)]
struct FanoutSubscriptionRow {
    id: i32,
    collection_id: Option<i32>,
    entity_types: Value,
    actions: Value,
    filter: Value,
}

struct CompiledEventSubscription {
    id: i32,
    scope: EventSubscriptionScope,
    entity_types: HashSet<EntityType>,
    actions: HashSet<Action>,
    filter: EventSubscriptionFilter,
}

impl TryFrom<FanoutSubscriptionRow> for CompiledEventSubscription {
    type Error = PostgresStorageError;

    fn try_from(subscription: FanoutSubscriptionRow) -> Result<Self, Self::Error> {
        let entity_type_values: Vec<String> =
            decode_persisted_json(subscription.entity_types, "entity types")?;
        let action_values: Vec<String> = decode_persisted_json(subscription.actions, "actions")?;
        if entity_type_values.is_empty() || action_values.is_empty() {
            return Err(invalid_fanout_subscription(
                "entity types and actions must not be empty",
            ));
        }
        let entity_types = entity_type_values
            .iter()
            .map(|value| EntityType::parse(value).map_err(invalid_fanout_subscription))
            .collect::<Result<HashSet<_>, _>>()?;
        let actions = action_values
            .iter()
            .map(|value| Action::parse(value).map_err(invalid_fanout_subscription))
            .collect::<Result<HashSet<_>, _>>()?;
        if entity_types.len() != entity_type_values.len() || actions.len() != action_values.len() {
            return Err(invalid_fanout_subscription(
                "entity types and actions must not contain duplicates",
            ));
        }
        if entity_types.iter().any(|entity_type| {
            actions
                .iter()
                .any(|action| !is_valid_pair(*entity_type, *action))
        }) {
            return Err(invalid_fanout_subscription(
                "entity type and action pairs must be valid",
            ));
        }
        let filter: EventSubscriptionFilter = decode_persisted_json(subscription.filter, "filter")?;
        filter.validate().map_err(invalid_fanout_subscription)?;
        Ok(Self {
            id: subscription.id,
            scope: subscription
                .collection_id
                .map(CollectionId::new)
                .transpose()
                .map_err(invalid_fanout_subscription)?
                .map_or(
                    EventSubscriptionScope::System,
                    EventSubscriptionScope::Collection,
                ),
            entity_types,
            actions,
            filter,
        })
    }
}

impl CompiledEventSubscription {
    fn matches(&self, event: &EventEnvelope) -> bool {
        self.entity_types.contains(&event.entity_type())
            && self.actions.contains(&event.action())
            && self.scope.matches(event)
            && self.filter.matches(event)
    }
}

fn decode_persisted_json<T>(value: Value, field: &str) -> Result<T, PostgresStorageError>
where
    T: serde::de::DeserializeOwned,
{
    serde_json::from_value(value).map_err(|error| {
        PostgresStorageError::database(format!(
            "Invalid persisted event subscription {field}: {error}"
        ))
    })
}

/// Claim and fan out one bounded batch of pending events.
pub async fn process_event_fanout_batch(
    runtime: &PostgresRuntime,
    settings: EventFanoutSettings,
) -> Result<StorageEventFanoutOutcome, PostgresStorageError> {
    let claim = claim_pending_events(runtime, settings).await?;
    dispatch_events(runtime, &claim.ids, Some(claim.token)).await
}

struct FanoutClaim {
    ids: Vec<i64>,
    token: Uuid,
}

async fn claim_pending_events(
    runtime: &PostgresRuntime,
    settings: EventFanoutSettings,
) -> Result<FanoutClaim, PostgresStorageError> {
    use crate::schema::events::dsl::{
        dispatched_at, events, fanout_claim_token, fanout_locked_until, id, occurred_at,
    };

    let claim_token = Uuid::new_v4();
    let ids = runtime
        .with_transaction(
            async |connection| -> Result<Vec<i64>, PostgresStorageError> {
                if !maintenance_state_on_connection(connection)
                    .await?
                    .is_normal()
                {
                    return Ok(Vec::new());
                }

                let now = database_now(connection).await?;
                let event_ids = events
                    .filter(dispatched_at.is_null())
                    .filter(
                        fanout_locked_until
                            .is_null()
                            .or(fanout_locked_until.lt(now)),
                    )
                    .order((occurred_at.asc(), id.asc()))
                    .for_update()
                    .skip_locked()
                    .limit(settings.query_batch_size())
                    .select(id)
                    .load::<i64>(connection)
                    .await?;
                if event_ids.is_empty() {
                    return Ok(Vec::new());
                }

                let lock_deadline = settings.lock_deadline(now).ok_or_else(|| {
                    PostgresStorageError::database(
                        "Event fan-out lock timeout exceeds the PostgreSQL timestamp range",
                    )
                })?;

                diesel::update(events.filter(id.eq_any(&event_ids)))
                    .set((
                        fanout_locked_until.eq(Some(lock_deadline)),
                        fanout_claim_token.eq(Some(claim_token)),
                    ))
                    .returning(id)
                    .get_results::<i64>(connection)
                    .await
                    .map_err(PostgresStorageError::from)
            },
        )
        .await?;
    Ok(FanoutClaim {
        ids,
        token: claim_token,
    })
}

/// Fan out one event. Intended for adapter integration tests and test support.
#[doc(hidden)]
#[cfg(feature = "integration-test-support")]
pub async fn fanout_event(
    runtime: &PostgresRuntime,
    event_id: i64,
) -> Result<usize, PostgresStorageError> {
    dispatch_events(runtime, &[event_id], None)
        .await
        .map(|outcome| outcome.processed())
}

async fn dispatch_events(
    runtime: &PostgresRuntime,
    event_ids: &[i64],
    token: Option<Uuid>,
) -> Result<StorageEventFanoutOutcome, PostgresStorageError> {
    use crate::schema::events::dsl::{
        action, actor_kind, actor_user_id, after, before, collection_id, correlation_id,
        dispatched_at, entity_id, entity_name, entity_type, event_id, events, fanout_claim_token,
        fanout_locked_until, id, initiator_user_id, metadata, occurred_at, request_id,
        schema_version, summary, task_id, trace_context_version, trace_flags, trace_id,
        trace_span_id,
    };

    if event_ids.is_empty() {
        return Ok(StorageEventFanoutOutcome::new(0, Vec::new()));
    }

    runtime
        .with_transaction(
            async |connection| -> Result<StorageEventFanoutOutcome, PostgresStorageError> {
                if !maintenance_state_on_connection(connection)
                    .await?
                    .is_normal()
                {
                    return Ok(StorageEventFanoutOutcome::new(0, Vec::new()));
                }
                // Lock only work still owned by this worker. An expired batch
                // can have been reassigned while the first worker was paused.
                let owned = || {
                    fanout_claim_token.is_not_distinct_from(token).and(
                        fanout_locked_until
                            .is_null()
                            .and(fanout_claim_token.is_null())
                            .or(fanout_locked_until.gt(sql::<Nullable<Timestamp>>(
                                "clock_timestamp() AT TIME ZONE 'UTC'",
                            ))),
                    )
                };
                let envelopes = events
                    .filter(id.eq_any(event_ids))
                    .filter(dispatched_at.is_null())
                    .filter(owned())
                    .order(id.asc())
                    .for_update()
                    .select((
                        id,
                        event_id,
                        occurred_at,
                        entity_type,
                        entity_id,
                        entity_name,
                        collection_id,
                        action,
                        actor_user_id,
                        actor_kind,
                        request_id,
                        correlation_id,
                        summary,
                        before,
                        after,
                        metadata,
                        schema_version,
                        initiator_user_id,
                        task_id,
                        trace_id,
                        trace_span_id,
                        trace_flags,
                        trace_context_version,
                    ))
                    .load::<FanoutEventRow>(connection)
                    .await?
                    .into_iter()
                    .map(EventEnvelope::try_from)
                    .collect::<Result<Vec<_>, _>>()?;
                if envelopes.is_empty() {
                    return Ok(StorageEventFanoutOutcome::new(0, Vec::new()));
                }
                super::lifecycle_delivery::fanout(connection, &envelopes).await?;
                let processed = envelopes.len();

                let trace_links = envelopes
                    .iter()
                    .filter_map(|envelope| envelope.trace_link().cloned())
                    .collect();

                let candidate_collection_ids = candidate_subscription_collection_ids(&envelopes);
                let subscriptions =
                    load_enabled_subscriptions(connection, &candidate_collection_ids)
                        .await?
                        .into_iter()
                        .map(CompiledEventSubscription::try_from)
                        .collect::<Result<Vec<_>, _>>()?;
                let mut inserted = 0;
                let mut processed_event_ids = Vec::with_capacity(envelopes.len());
                for envelope in &envelopes {
                    let subscription_ids = subscriptions
                        .iter()
                        .filter(|subscription| subscription.matches(envelope))
                        .map(|subscription| subscription.id)
                        .collect::<Vec<_>>();
                    inserted +=
                        insert_delivery_rows(connection, envelope.id().get(), &subscription_ids)
                            .await?;
                    processed_event_ids.push(envelope.id().get());
                }

                let updated = diesel::update(
                    events
                        .filter(id.eq_any(processed_event_ids))
                        .filter(owned()),
                )
                .set((
                    dispatched_at.eq(sql::<Nullable<Timestamp>>(
                        "clock_timestamp() AT TIME ZONE 'UTC'",
                    )),
                    fanout_locked_until.eq::<Option<NaiveDateTime>>(None),
                    fanout_claim_token.eq::<Option<Uuid>>(None),
                ))
                .execute(connection)
                .await?;
                if updated != processed {
                    return Err(PostgresStorageError::conflict(
                        "Event fan-out claim expired during dispatch",
                    ));
                }
                if inserted > 0 {
                    notify_event_delivery(connection).await?;
                }
                Ok(StorageEventFanoutOutcome::new(processed, trace_links))
            },
        )
        .await
}

fn candidate_subscription_collection_ids(events: &[EventEnvelope]) -> Vec<i32> {
    let mut collection_ids = HashSet::new();
    for event in events {
        collection_ids.extend(event.collection_id());
        collection_ids.extend(event.related_collection_ids());
    }
    collection_ids.into_iter().map(CollectionId::id).collect()
}

async fn load_enabled_subscriptions(
    connection: &mut PostgresConnection,
    collection_ids: &[i32],
) -> Result<Vec<FanoutSubscriptionRow>, PostgresStorageError> {
    use crate::schema::{event_sinks, event_subscriptions};

    event_subscriptions::table
        .inner_join(event_sinks::table.on(event_sinks::id.eq(event_subscriptions::sink_id)))
        .filter(event_subscriptions::enabled.eq(true))
        .filter(event_sinks::enabled.eq(true))
        .filter(diesel::dsl::sql::<diesel::sql_types::Bool>("((event_subscriptions.collection_id IS NULL AND event_sinks.collection_id IS NULL) OR event_sinks.collection_id = event_subscriptions.collection_id OR (event_sinks.collection_id IS NULL AND EXISTS (SELECT 1 FROM event_sink_collection_grants g WHERE g.sink_id=event_sinks.id AND g.collection_id=event_subscriptions.collection_id))) IS TRUE"))
        .filter(
            event_subscriptions::collection_id
                .eq_any(collection_ids)
                .or(event_subscriptions::collection_id.is_null()),
        )
        .select((
            event_subscriptions::id,
            event_subscriptions::collection_id,
            event_subscriptions::entity_types,
            event_subscriptions::actions,
            event_subscriptions::filter,
        ))
        .load::<FanoutSubscriptionRow>(connection)
        .await
        .map_err(PostgresStorageError::from)
}

async fn insert_delivery_rows(
    connection: &mut PostgresConnection,
    event_id_value: i64,
    subscription_ids: &[i32],
) -> Result<usize, PostgresStorageError> {
    use crate::schema::event_deliveries::dsl::{
        event_deliveries, event_id, status, subscription_id,
    };

    if subscription_ids.is_empty() {
        return Ok(0);
    }

    let rows = subscription_ids
        .iter()
        .map(|subscription_id_value| {
            (
                event_id.eq(event_id_value),
                subscription_id.eq(*subscription_id_value),
                status.eq(EventDeliveryStatus::Pending.as_str()),
            )
        })
        .collect::<Vec<_>>();

    diesel::insert_into(event_deliveries)
        .values(rows)
        .on_conflict_do_nothing()
        .execute(connection)
        .await
        .map_err(PostgresStorageError::from)
}

async fn notify_event_delivery(connection: &mut PostgresConnection) -> QueryResult<usize> {
    diesel::sql_query("SELECT pg_notify($1, $2)")
        .bind::<diesel::sql_types::Text, _>("hubuum_event_delivery")
        .bind::<diesel::sql_types::Text, _>("")
        .execute(connection)
        .await
}

#[cfg(all(test, feature = "integration-test-support"))]
mod tests {
    use super::*;
    use crate::test_support::integration_test_pool;
    use diesel_async::SimpleAsyncConnection;

    #[tokio::test]
    async fn stale_fanout_cannot_dispatch_or_release_a_reclaimed_event() {
        // One session keeps the test queue isolated from other worker tests.
        let pool = integration_test_pool(1);
        let runtime = PostgresRuntime::unobserved(pool.clone());
        pool.get()
            .await
            .unwrap()
            .batch_execute(
                "CREATE TEMP TABLE events AS SELECT * FROM public.events WITH NO DATA;
             INSERT INTO events (id, occurred_at) VALUES (1, clock_timestamp() AT TIME ZONE 'UTC')",
            )
            .await
            .unwrap();
        let settings = EventFanoutSettings::new(1, 30_000).unwrap();
        let first = claim_pending_events(&runtime, settings).await.unwrap();
        assert_eq!(first.ids, vec![1]);
        assert!(
            claim_pending_events(&runtime, settings)
                .await
                .unwrap()
                .ids
                .is_empty()
        );
        pool.get().await.unwrap().batch_execute(
            "UPDATE pg_temp.events SET fanout_locked_until = (clock_timestamp() AT TIME ZONE 'UTC') - interval '1 second'"
        ).await.unwrap();
        assert_eq!(
            dispatch_events(&runtime, &first.ids, Some(first.token))
                .await
                .unwrap()
                .processed(),
            0
        );
        let next = claim_pending_events(&runtime, settings).await.unwrap();
        assert_eq!(next.ids, first.ids);
        assert_ne!(next.token, first.token);
        assert_eq!(
            dispatch_events(&runtime, &first.ids, Some(first.token))
                .await
                .unwrap()
                .processed(),
            0
        );
        use crate::schema::events::dsl::{dispatched_at, events, fanout_claim_token};
        let mut connection = pool.get().await.unwrap();
        let ownership = events
            .select((dispatched_at, fanout_claim_token))
            .first::<(Option<NaiveDateTime>, Option<Uuid>)>(&mut connection)
            .await
            .unwrap();
        assert_eq!(ownership, (None, Some(next.token)));
    }
}
