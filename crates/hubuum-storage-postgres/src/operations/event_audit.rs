use hubuum_storage_core::StorageHistoryCollectionScope;
use std::collections::HashMap;

use diesel::dsl::{case_when, sql};
use diesel::pg::Pg;
use diesel::prelude::{
    BoolExpressionMethods, ExpressionMethods, PgJsonbExpressionMethods, QueryDsl,
};
use diesel::query_builder::{AstPass, Query, QueryFragment, QueryId};
use diesel::result::QueryResult;
use diesel::sql_types::{Array, BigInt, Bool, Integer, Nullable, Uuid as SqlUuid};
use diesel::{OptionalExtension, QueryableByName, Selectable, sql_query};
use diesel_async::RunQueryDsl;
use hubuum_domain::{ResourceIdentity, TaskIdentity, VersionIdentity};
use hubuum_events_core::{Action, EntityType};
use hubuum_query::{FilterField, QueryOptions};
use hubuum_storage_core::{
    LifecycleAuditMembership, ProtectedErasureMembership, StorageAuditEvent,
    StorageAuditEventFilters, StorageAuditEventListQuery, StorageAuditPageBudget,
    StorageAuditSubject, StoragePage, StorageRecordIdentity,
};
use serde_json::json;
use uuid::Uuid;

use crate::cursor::{CursorSqlField, CursorSqlType};
use crate::operations::dynamic_sql::BoundSqlPredicate;
use crate::operations::structured_search::{StructuredResourceKind, structured_filter_predicate};
use crate::{PostgresConnection, PostgresRuntime, PostgresStorageError};

use super::event_rows::{StoredEventFields, StoredEventProjection, enrich_audit_page};

diesel::define_sql_function! {
    #[sql_name = "public.hubuum_audit_event_source_bytes"]
    fn audit_source_bytes(seq: BigInt, snapshots: Bool) -> Nullable<BigInt>;
}

#[derive(QueryableByName)]
struct ErasureMemberRow {
    #[diesel(sql_type = SqlUuid)]
    operation: Uuid,
    #[diesel(sql_type = SqlUuid)]
    membership: Uuid,
    #[diesel(sql_type = SqlUuid)]
    collection: Uuid,
    #[diesel(sql_type = SqlUuid)]
    resource: Uuid,
    #[diesel(sql_type = SqlUuid)]
    version: Uuid,
}

impl ErasureMemberRow {
    fn into_membership(self) -> Result<ProtectedErasureMembership, PostgresStorageError> {
        let invalid =
            |_| PostgresStorageError::database("Invalid retained erasure member identity");
        let collection =
            ResourceIdentity::from_bytes(*self.collection.as_bytes()).map_err(invalid)?;
        let resource = ResourceIdentity::from_bytes(*self.resource.as_bytes()).map_err(invalid)?;
        let version = VersionIdentity::from_bytes(*self.version.as_bytes()).map_err(invalid)?;
        ProtectedErasureMembership::new(
            self.operation,
            self.membership,
            collection,
            StorageRecordIdentity::new(resource, version),
        )
        .map_err(|_| PostgresStorageError::database("Invalid retained erasure membership identity"))
    }
}

pub async fn read_protected_erasure_membership(
    runtime: &PostgresRuntime,
    event: Uuid,
) -> Result<Option<ProtectedErasureMembership>, PostgresStorageError> {
    runtime
        .with_control_connection(async |connection| {
            let row = sql_query("SELECT * FROM public.hubuum_read_erasure_audit_member($1)")
                .bind::<SqlUuid, _>(event)
                .get_result::<ErasureMemberRow>(connection)
                .await
                .optional()?;
            row.map(ErasureMemberRow::into_membership).transpose()
        })
        .await
}

pub async fn read_archive_movement_membership(
    runtime: &PostgresRuntime,
    event: Uuid,
    scope: StorageHistoryCollectionScope,
) -> Result<Option<LifecycleAuditMembership>, PostgresStorageError> {
    let ids = match scope {
        StorageHistoryCollectionScope::All => None,
        StorageHistoryCollectionScope::Visible(ids) if ids.is_empty() => return Ok(None),
        StorageHistoryCollectionScope::Visible(ids) => {
            Some(ids.into_iter().map(|id| id.id()).collect::<Vec<_>>())
        }
    };
    let load = async |connection: &mut PostgresConnection| {
        movement_member_on(connection, event, ids.as_deref()).await
    };
    if ids.is_some() {
        runtime.with_connection(load).await
    } else {
        runtime.with_control_connection(load).await
    }
}

pub(super) async fn movement_member_on(
    connection: &mut PostgresConnection,
    event: Uuid,
    ids: Option<&[i32]>,
) -> Result<Option<LifecycleAuditMembership>, PostgresStorageError> {
    #[derive(QueryableByName)]
    struct MovementMember {
        #[diesel(sql_type = SqlUuid)]
        run: Uuid,
        #[diesel(sql_type = SqlUuid)]
        publication: Uuid,
        #[diesel(sql_type = SqlUuid)]
        resource: Uuid,
        #[diesel(sql_type = SqlUuid)]
        version: Uuid,
    }
    let row = sql_query(
        "SELECT m.* FROM public.hubuum_read_archive_movement_member($1) m
              WHERE $2::integer[] IS NULL OR EXISTS (
                SELECT 1 FROM public.collections c WHERE c.id = ANY($2) AND
                  c.logical_identity #>> '{subject,identity,identity}' = m.resource::text)",
    )
    .bind::<SqlUuid, _>(event)
    .bind::<Nullable<Array<Integer>>, _>(ids)
    .get_result::<MovementMember>(connection)
    .await
    .optional()?;
    row.map(|r| {
        let invalid =
            |_| PostgresStorageError::database("Invalid archive movement membership identity");
        let run = TaskIdentity::from_bytes(*r.run.as_bytes()).map_err(invalid)?;
        let resource = ResourceIdentity::from_bytes(*r.resource.as_bytes()).map_err(invalid)?;
        let version = VersionIdentity::from_bytes(*r.version.as_bytes()).map_err(invalid)?;
        LifecycleAuditMembership::collection_archive_movement(
            run,
            r.publication,
            StorageRecordIdentity::new(resource, version),
        )
        .map_err(PostgresStorageError::from)
    })
    .transpose()
}

// Count the limited match query as a subquery so the limit applies to input
// rows. Only the scalar count crosses the database connection.
#[derive(QueryId)]
struct AuditCount<Q>(Q);

impl<Q> Query for AuditCount<Q> {
    type SqlType = BigInt;
}

impl<Q: QueryFragment<Pg>> QueryFragment<Pg> for AuditCount<Q> {
    fn walk_ast<'bind>(&'bind self, mut out: AstPass<'_, 'bind, Pg>) -> QueryResult<()> {
        out.push_sql("SELECT count(*) FROM (");
        self.0.walk_ast(out.reborrow())?;
        out.push_sql(") AS visible_audit_candidates");
        Ok(())
    }
}

/// List visibility-scoped audit events from one consistent PostgreSQL snapshot.
pub async fn list_audit_events(
    runtime: &PostgresRuntime,
    query: StorageAuditEventListQuery,
) -> Result<StoragePage<StorageAuditEvent>, PostgresStorageError> {
    let include_total = query.options().include_total();
    let accessible_collection_ids = query
        .accessible_collection_ids()
        .iter()
        .map(|id| id.id())
        .collect::<Vec<_>>();
    runtime
        .with_read_only_snapshot(
            async |connection| -> Result<StoragePage<StorageAuditEvent>, PostgresStorageError> {
                let structured_predicate = match query.options().structured_filter() {
                    Some(expression) => Some(
                        structured_filter_predicate(
                            connection,
                            expression,
                            StructuredResourceKind::AuditEvent,
                            None,
                        )
                        .await?,
                    ),
                    None => None,
                };
                let total = if include_total {
                    let matches = build_audit_event_query(
                        &accessible_collection_ids,
                        query.include_collection_less(),
                        query.filters(),
                        query.options(),
                        structured_predicate.clone(),
                    )?
                    .select(crate::schema::events::id)
                    .limit(StorageAuditEventListQuery::MAX_TOTAL_CANDIDATES + 1);
                    let total = AuditCount(matches).get_result::<i64>(connection).await?;
                    Some(StorageAuditEventListQuery::check_exact_total(total)?)
                } else {
                    None
                };

                let mut records = build_audit_event_query(
                    &accessible_collection_ids,
                    query.include_collection_less(),
                    query.filters(),
                    query.options(),
                    structured_predicate,
                )?;
                let fields = query
                    .options()
                    .sort()
                    .iter()
                    .map(|sort| audit_event_cursor_field(&sort.field))
                    .collect::<Result<Vec<_>, _>>()?;
                crate::apply_query_options_with_fields!(
                    records,
                    query.options(),
                    fields,
                    crate::cursor::CursorTieBreaker::new(
                        FilterField::Id,
                        true,
                        audit_event_cursor_field(&FilterField::Id)?,
                    )
                );
                use crate::schema::events::dsl as e;
                let direct = || {
                    sql::<Bool>("(coalesce(events.collection_id = ANY(")
                        .bind::<Array<Integer>, _>(&accessible_collection_ids)
                        .sql("),false) OR (events.collection_id IS NULL AND ")
                        .bind::<Bool, _>(query.include_collection_less())
                        .sql("))")
                };
                let candidates = records
                    .select((e::id, audit_source_bytes(e::id, direct())))
                    .limit(query.page_candidate_limit() as i64)
                    .load::<(i64, Option<i64>)>(connection)
                    .await?;
                StorageAuditEventListQuery::check_exact_total(candidates.len() as i64)?;
                let mut budget = StorageAuditPageBudget::default();
                let mut ids = Vec::with_capacity(candidates.len());
                for (id, size) in candidates {
                    let bytes = size
                        .and_then(|bytes| usize::try_from(bytes).ok())
                        .ok_or_else(|| {
                            PostgresStorageError::database("Missing audit page source measurement")
                        })?;
                    budget.charge(bytes)?;
                    ids.push(id);
                }
                if ids.is_empty() {
                    return crate::persisted_page(Vec::new(), total);
                }
                let event_rows = e::events
                    .filter(e::id.eq_any(&ids))
                    .select((
                        <StoredEventFields as Selectable<Pg>>::construct_selection(),
                        case_when(direct(), e::before),
                        case_when(direct(), e::after),
                    ))
                    .load::<StoredEventProjection>(connection)
                    .await?;
                let principal_names =
                    enrich_audit_page(connection, &event_rows, &mut budget).await?;
                let mut by_id = event_rows
                    .into_iter()
                    .map(|row| (row.fields.id, row))
                    .collect::<HashMap<_, _>>();
                let rows = ids
                    .into_iter()
                    .map(|id| {
                        by_id
                            .remove(&id)
                            .ok_or_else(|| {
                                PostgresStorageError::database("Missing admitted audit row")
                            })?
                            .into_audit_event(&principal_names)
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                crate::persisted_page(rows, total)
            },
        )
        .await
}

fn build_audit_event_query(
    accessible_collection_ids: &[i32],
    include_collection_less: bool,
    filters: &StorageAuditEventFilters,
    options: &QueryOptions,
    structured_predicate: Option<BoundSqlPredicate>,
) -> Result<crate::schema::events::BoxedQuery<'static, diesel::pg::Pg>, PostgresStorageError> {
    use crate::schema::event_related_collections::dsl as related;
    use crate::schema::events::dsl::{
        action, actor_kind, actor_user_id, after_revision, before_revision, collection_id,
        entity_id, entity_type, event_id, events, id as event_row_id, initiator_user_id, metadata,
        occurred_at,
    };

    let mut query = events.into_boxed();
    if let Some(id) = filters.event_id_value() {
        query = query.filter(event_id.eq(id.as_uuid()));
    }
    if let Some(member) = filters.member_value() {
        let resource = member.resource().map(|id| Uuid::from_bytes(*id.as_bytes()));
        let version = member.version().map(|id| Uuid::from_bytes(*id.as_bytes()));
        query = query.filter(sql::<Bool>("events.event_id IN (SELECT event_uuid FROM public.hubuum_lifecycle_member_events(")
            .bind::<Nullable<SqlUuid>,_>(resource).sql(",")
            .bind::<Nullable<SqlUuid>,_>(version).sql(",")
            .bind::<Array<Integer>,_>(accessible_collection_ids.to_vec()).sql(",")
            .bind::<Bool,_>(include_collection_less).sql("))"))
            .filter(entity_type.eq(EntityType::Lifecycle.as_str()))
            .filter(metadata.contains(json!({"lifecycle": {"projection": "audit"}})));
    }
    if let Some(predicate) = structured_predicate {
        query = query.filter(predicate);
    }
    if !include_collection_less && accessible_collection_ids.is_empty() {
        return Ok(query.filter(event_row_id.eq(-1_i64)));
    }

    let accessible_collection_ids = accessible_collection_ids.to_vec();
    let related_is_visible = diesel::dsl::exists(
        related::event_related_collections
            .filter(related::event_id.eq(event_row_id))
            .filter(related::collection_id.eq_any(accessible_collection_ids.iter().copied())),
    );
    // A lifecycle event belongs to exactly one audit scope. Ordinary relation
    // events may additionally be visible through their related collections.
    let related = entity_type
        .ne(EntityType::Lifecycle.as_str())
        .and(related_is_visible);
    let lifecycle_collection_matches = sql::<Bool>(
        "EXISTS (SELECT 1 FROM collections c WHERE c.id = events.collection_id
         AND events.logical_identity #>> '{references,/collection_id,family}' = 'collection'
         AND c.logical_identity #>> '{subject,identity,identity}' =
             events.logical_identity #>> '{references,/collection_id,reference,identity}')",
    );
    let direct = collection_id
        .eq_any(accessible_collection_ids.iter().copied())
        .and(
            entity_type
                .ne(EntityType::Lifecycle.as_str())
                .or(lifecycle_collection_matches),
        );
    query = if include_collection_less {
        let system =
            collection_id
                .is_null()
                .and(
                    entity_type
                        .ne(EntityType::Lifecycle.as_str())
                        .or(sql::<Bool>(
                            "events.logical_identity #> '{references,/collection_id}' IS NULL",
                        )),
                );
        query.filter(direct.or(system).or(related))
    } else {
        query.filter(direct.or(related))
    };
    if let Some(lifecycle) = filters.lifecycle_value() {
        let mut document = json!({"projection": "audit"});
        if let Some(name) = lifecycle.name() {
            document["name"] = name.into();
        }
        if let Some(operation) = lifecycle.operation() {
            document["operation_id"] = operation.to_string().into();
        }
        query = query
            .filter(entity_type.eq(EntityType::Lifecycle.as_str()))
            .filter(metadata.contains(json!({"lifecycle": document})));
    }

    if let Some(value) = filters.entity_type_value() {
        query = query.filter(entity_type.eq(value.as_str()));
    }
    if let Some(value) = filters.entity_id_value() {
        query = query.filter(entity_id.eq(Some(value.get())));
    }
    if let Some(subject) = filters.involving_value() {
        let (subject_type, subject_id, relation_type, from_key, to_key) = match subject {
            StorageAuditSubject::Class(id) => (
                EntityType::Class,
                id.id(),
                EntityType::ClassRelation,
                "from_class_id",
                "to_class_id",
            ),
            StorageAuditSubject::Object(id) => (
                EntityType::Object,
                id.id(),
                EntityType::ObjectRelation,
                "from_object_id",
                "to_object_id",
            ),
        };
        query = query.filter(
            entity_type
                .eq(subject_type.as_str())
                .and(entity_id.eq(Some(subject_id)))
                .or(entity_type.eq(relation_type.as_str()).and(
                    metadata
                        .contains(json!({from_key: subject_id}))
                        .or(metadata.contains(json!({to_key: subject_id}))),
                )),
        );
    }
    if let Some(value) = filters.action_value() {
        query = query.filter(action.eq(value.as_str()));
    }
    if let Some(value) = filters.actor_kind_value() {
        query = query.filter(actor_kind.eq(value.as_str()));
    }
    if let Some(value) = filters.actor_user_id_value() {
        query = query.filter(actor_user_id.eq(Some(value.id())));
    }
    if let Some(value) = filters.initiator_user_id_value() {
        let queued_events = diesel::alias!(crate::schema::events as queued_events);
        let value = value.id();
        let queued_initiator = queued_events
            .field(crate::schema::events::initiator_user_id)
            .eq(Some(value))
            .or(queued_events
                .field(crate::schema::events::actor_user_id)
                .eq(Some(value)));
        let queued_fallback = diesel::dsl::exists(
            queued_events
                .filter(
                    queued_events
                        .field(crate::schema::events::entity_type)
                        .eq(EntityType::Task.as_str()),
                )
                .filter(
                    queued_events
                        .field(crate::schema::events::action)
                        .eq(Action::Queued.as_str()),
                )
                .filter(
                    queued_events
                        .field(crate::schema::events::entity_id)
                        .eq(crate::schema::events::entity_id),
                )
                .filter(queued_initiator),
        );
        query = query.filter(
            initiator_user_id.eq(Some(value)).or(entity_type
                .eq(EntityType::Task.as_str())
                .and(queued_fallback)),
        );
    }
    if let Some(value) = filters.collection_id_value() {
        query = query.filter(collection_id.eq(Some(value.id())));
    }
    if let Some(value) = filters.occurred_after_value() {
        query = query.filter(occurred_at.ge(value.naive_utc()));
    }
    if let Some(value) = filters.occurred_before_value() {
        query = query.filter(occurred_at.le(value.naive_utc()));
    }

    for parameter in options.filters() {
        match *parameter.field() {
            FilterField::BeforeRevision => {
                crate::postgres_revision_filter!(query, parameter, before_revision)
            }
            FilterField::AfterRevision => {
                crate::postgres_revision_filter!(query, parameter, after_revision)
            }
            _ => {
                return Err(PostgresStorageError::invalid_input(format!(
                    "Field '{}' is not searchable for events",
                    *parameter.field()
                )));
            }
        }
    }
    Ok(query)
}

fn audit_event_cursor_field(field: &FilterField) -> Result<CursorSqlField, PostgresStorageError> {
    Ok(match field {
        FilterField::Id => CursorSqlField {
            column: "events.id",
            sql_type: CursorSqlType::BigInt,
            nullable: false,
        },
        FilterField::OccurredAt => CursorSqlField {
            column: "events.occurred_at",
            sql_type: CursorSqlType::DateTime,
            nullable: false,
        },
        _ => {
            return Err(PostgresStorageError::invalid_input(format!(
                "Field '{field}' is not orderable for events"
            )));
        }
    })
}
