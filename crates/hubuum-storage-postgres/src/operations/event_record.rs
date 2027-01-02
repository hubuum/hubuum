use chrono::NaiveDateTime;
use std::collections::HashMap;

use diesel::dsl::sql;
use diesel::prelude::{ExpressionMethods, QueryDsl};
use diesel::sql_types::{Bool, Integer, Jsonb, Text, Uuid as SqlUuid};
use diesel::{Insertable, OptionalExtension, SelectableHelper};
use diesel_async::RunQueryDsl;
use hubuum_domain::CollectionId;
#[cfg(feature = "integration-test-support")]
use hubuum_events_core::{Action, EntityType, EventEntityId};
use hubuum_events_core::{CorrelationId, NewEvent};
use hubuum_storage_core::{HistoryArchiveRequestEvent, StorageRecordedEvent};
use uuid::Uuid;

#[cfg(feature = "integration-test-support")]
use crate::PostgresRuntime;
use crate::{PostgresConnection, PostgresStorageError};

use super::event_rows::StoredEventProjection;

#[derive(Insertable)]
#[diesel(table_name = crate::schema::events)]
struct NewEventRow<'event> {
    event_id: Uuid,
    occurred_at: Option<NaiveDateTime>,
    entity_type: &'static str,
    entity_id: Option<i32>,
    entity_name: Option<&'event str>,
    collection_id: Option<i32>,
    action: &'static str,
    actor_user_id: Option<i32>,
    actor_kind: &'static str,
    initiator_user_id: Option<i32>,
    task_id: Option<i32>,
    request_id: Option<Uuid>,
    correlation_id: Option<&'event str>,
    summary: &'event str,
    before: Option<&'event serde_json::Value>,
    after: Option<&'event serde_json::Value>,
    metadata: &'event serde_json::Value,
    schema_version: i32,
    trace_id: Option<&'event str>,
    trace_span_id: Option<&'event str>,
    trace_flags: Option<i16>,
    trace_context_version: Option<i16>,
}

impl<'event> From<&'event NewEvent> for NewEventRow<'event> {
    fn from(event: &'event NewEvent) -> Self {
        Self {
            event_id: event.event_id().as_uuid(),
            occurred_at: event.occurred_at().map(|time| time.naive_utc()),
            entity_type: event.entity_type().as_str(),
            entity_id: event.entity_id().map(Into::into),
            entity_name: event.entity_name(),
            collection_id: event.collection_id().map(Into::into),
            action: event.action().as_str(),
            actor_user_id: event.actor_user_id().map(Into::into),
            actor_kind: event.actor_kind().as_str(),
            initiator_user_id: event.initiator_user_id().map(Into::into),
            task_id: event.task_id().map(Into::into),
            request_id: event.request_id(),
            correlation_id: event.correlation_id().map(CorrelationId::as_str),
            summary: event.summary(),
            before: event.before(),
            after: event.after(),
            metadata: event.metadata(),
            schema_version: event.schema_version(),
            trace_id: event.trace_link().map(|link| link.trace_id()),
            trace_span_id: event.trace_link().map(|link| link.span_id()),
            trace_flags: event.trace_link().map(|link| i16::from(link.trace_flags())),
            trace_context_version: event.trace_link().map(|link| i16::from(link.version())),
        }
    }
}

/// Append one validated event on the caller-owned PostgreSQL transaction.
pub async fn append_event(
    connection: &mut PostgresConnection,
    event: &NewEvent,
) -> Result<StorageRecordedEvent, PostgresStorageError> {
    let row = diesel::insert_into(crate::schema::events::table)
        .values(NewEventRow::from(event))
        .returning(StoredEventProjection::as_returning())
        .get_result::<StoredEventProjection>(connection)
        .await?;
    recorded_event(row)
}

diesel::define_sql_function! {
    #[sql_name = "public.hubuum_record_task_execution_claim"]
    fn persist_task_claim(task: Integer, token: SqlUuid) -> Jsonb;
}

/// Record the execution fence only for an inserted validation event. Both
/// writes roll back if either the stored event or the fence is malformed.
pub(super) async fn append_task_claim_event(
    connection: &mut PostgresConnection,
    event: &NewEvent,
    token: Uuid,
) -> Result<serde_json::Value, PostgresStorageError> {
    let task = event
        .task_id()
        .ok_or_else(|| PostgresStorageError::internal("Task claim event has no task provenance"))?;
    let (row, material) = diesel::insert_into(crate::schema::events::table)
        .values(NewEventRow::from(event))
        .returning((
            StoredEventProjection::as_returning(),
            persist_task_claim(task.id(), token),
        ))
        .get_result::<(StoredEventProjection, serde_json::Value)>(connection)
        .await?;
    recorded_event(row)?;
    Ok(material)
}

fn recorded_event(
    row: StoredEventProjection,
) -> Result<StorageRecordedEvent, PostgresStorageError> {
    log_event_append(&row);
    row.into_audit_event(&HashMap::new())
}

/// Resolve the immutable collection inside the publication transaction. The row
/// lock keeps its correspondence valid until the event trigger captures it.
pub(crate) async fn append_archive_request_event(
    connection: &mut PostgresConnection,
    fact: HistoryArchiveRequestEvent,
) -> Result<Uuid, PostgresStorageError> {
    use crate::schema::collections::dsl::{collections, id, logical_identity};
    let rows = collections
        .filter(
            sql::<Bool>("logical_identity #>> '{subject,identity,identity}' = ")
                .bind::<Text, _>(Uuid::from_bytes(*fact.collection().as_bytes()).to_string()),
        )
        .select((id, logical_identity))
        .limit(2)
        .for_share()
        .load::<(i32, Option<serde_json::Value>)>(connection)
        .await?;
    let current = match rows.as_slice() {
        [] => None,
        [(key, evidence)] => Some((
            CollectionId::new(*key)?,
            super::history::history_identity(evidence.clone())?,
        )),
        _ => {
            return Err(PostgresStorageError::conflict(
                "Archive audit collection correspondence is ambiguous",
            ));
        }
    };
    let event = fact.for_current_collection(
        current
            .as_ref()
            .map(|(collection, evidence)| (*collection, evidence)),
    )?;
    append_retained_lifecycle_event(connection, &event).await?;
    Ok(event.event_id().as_uuid())
}

/// Rehydrate original lifecycle facts under the deletion-authority lock. A
/// surviving canonical row must match exactly; recovery never creates another
/// logical success or replaces conflicting history.
pub(crate) async fn append_retained_lifecycle_event(
    connection: &mut PostgresConnection,
    event: &NewEvent,
) -> Result<(), PostgresStorageError> {
    use crate::schema::events::dsl::{event_id, events};
    let stored = events
        .filter(event_id.eq(event.event_id().as_uuid()))
        .select(StoredEventProjection::as_select())
        .first::<StoredEventProjection>(connection)
        .await
        .optional()?;
    if let Some(stored) = stored {
        let existing = stored.into_envelope(&HashMap::new())?;
        // A previously published system-only fact keeps its original visibility on replay.
        if existing.entity_type() != event.entity_type()
            || existing.action() != event.action()
            || Some(existing.occurred_at()) != event.occurred_at()
            || existing.actor_kind() != event.actor_kind()
            || existing.entity_id().is_some()
            || existing.entity_name().is_some()
            || (existing.collection_id().is_some()
                && existing.collection_id() != event.collection_id())
            || existing.actor_user_id().is_some()
            || existing.provenance().initiator.is_some()
            || existing.provenance().task_id.is_some()
            || existing.request_id().is_some()
            || existing.correlation_id().is_some()
            || existing.trace_link().is_some()
            || existing.schema_version() != event.schema_version()
            || existing.audit_document() != *event.document()
        {
            return Err(PostgresStorageError::database(
                "Retained lifecycle event conflicts with canonical history",
            ));
        }
    } else {
        append_event(connection, event).await?;
    }
    Ok(())
}

/// Append a bounded batch of validated events in one PostgreSQL statement.
pub async fn append_events(
    connection: &mut PostgresConnection,
    events: &[NewEvent],
) -> Result<Vec<StorageRecordedEvent>, PostgresStorageError> {
    if events.is_empty() {
        return Ok(Vec::new());
    }
    let rows = events.iter().map(NewEventRow::from).collect::<Vec<_>>();
    let persisted = diesel::insert_into(crate::schema::events::table)
        .values(rows)
        .returning(StoredEventProjection::as_returning())
        .get_results::<StoredEventProjection>(connection)
        .await?;
    for event in &persisted {
        log_event_append(event);
    }
    persisted
        .into_iter()
        .map(|event| event.into_audit_event(&HashMap::new()))
        .collect()
}

fn log_event_append(event: &StoredEventProjection) {
    tracing::debug!(
        backend = "postgresql",
        operation = "append_event",
        event_id = event.fields.id,
        entity_type = event.fields.entity_type,
        entity_id = event.fields.entity_id,
        actor_user_id = event.fields.actor_user_id,
        "PostgreSQL event append completed"
    );
}

#[cfg(feature = "integration-test-support")]
pub(crate) async fn list_events_for_test(
    runtime: &PostgresRuntime,
    entity_type_value: EntityType,
    entity_id_value: EventEntityId,
    action_value: Option<Action>,
) -> Result<Vec<StorageRecordedEvent>, PostgresStorageError> {
    runtime
        .with_connection(async move |connection| {
            use crate::schema::events::dsl::{action, entity_id, entity_type, events, id};

            let mut query = events
                .filter(entity_type.eq(entity_type_value.as_str()))
                .filter(entity_id.eq(entity_id_value.get()))
                .into_boxed();
            if let Some(action_value) = action_value {
                query = query.filter(action.eq(action_value.as_str()));
            }
            query
                .order(id.asc())
                .select(StoredEventProjection::as_select())
                .load::<StoredEventProjection>(connection)
                .await?
                .into_iter()
                .map(|event| event.into_audit_event(&HashMap::new()))
                .collect()
        })
        .await
}

#[cfg(feature = "integration-test-support")]
pub(crate) async fn count_events_for_test(
    runtime: &PostgresRuntime,
    entity_type_value: EntityType,
    entity_id_value: EventEntityId,
    action_value: Option<Action>,
) -> Result<i64, PostgresStorageError> {
    runtime
        .with_connection(async move |connection| {
            use crate::schema::events::dsl::{action, entity_id, entity_type, events};

            let mut query = events
                .filter(entity_type.eq(entity_type_value.as_str()))
                .filter(entity_id.eq(entity_id_value.get()))
                .into_boxed();
            if let Some(action_value) = action_value {
                query = query.filter(action.eq(action_value.as_str()));
            }
            Ok::<_, PostgresStorageError>(query.count().get_result::<i64>(connection).await?)
        })
        .await
}

#[cfg(feature = "integration-test-support")]
pub(crate) async fn list_events_by_type_for_test(
    runtime: &PostgresRuntime,
    entity_type_value: EntityType,
) -> Result<Vec<StorageRecordedEvent>, PostgresStorageError> {
    runtime
        .with_connection(async move |connection| {
            use crate::schema::events::dsl::{entity_type, events, id};

            events
                .filter(entity_type.eq(entity_type_value.as_str()))
                .order(id.asc())
                .select(StoredEventProjection::as_select())
                .load::<StoredEventProjection>(connection)
                .await?
                .into_iter()
                .map(|event| event.into_audit_event(&HashMap::new()))
                .collect()
        })
        .await
}
