use std::num::NonZeroUsize;

use diesel::dsl::array;
use diesel::pg::sql_types::Record;
use diesel::prelude::*;
use diesel::sql_types::{Array, BigInt, Integer, Jsonb, Nullable};
use diesel_async::RunQueryDsl;
use futures_util::TryStreamExt;
use serde::Serialize;

use super::bounded_json::ObjectAggregateJsonBound;
use super::{ObjectAggregateExecution, ObjectAggregateRouteTarget};
use hubuum_domain::CollectionId;
use hubuum_query::{CursorValue, FilterField, QueryOptions, SortParam, encode_cursor_values};
use hubuum_storage_core::{
    ApiRequestRejection, StorageError, StorageObjectAggregateQuery,
    StorageObjectAggregateSourceBudget, StorageObjectAggregateSpec, StorageResourceScope,
};

use crate::cursor::{CursorSqlField, CursorSqlType};
use crate::operations::catalog::{apply_object_filters, object_query};
use crate::operations::computed_objects::query::{
    ComputedQuerySnapshot, computed_filter_predicate,
};
use crate::operations::visibility::CollectionVisibility;
use crate::{PostgresConnection, PostgresStorageError};

#[derive(Debug, Clone, Queryable, Serialize)]
pub(super) struct ObjectAggregateCandidate {
    pub(super) id: i32,
    pub(super) name: String,
    pub(super) collection_id: i32,
    pub(super) hubuum_class_id: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) data: Option<serde_json::Value>,
    pub(super) description: String,
    pub(super) created_at: chrono::NaiveDateTime,
    pub(super) updated_at: chrono::NaiveDateTime,
}

pub(super) struct ObjectAggregateCandidateBatch {
    items: Vec<ObjectAggregateCandidate>,
    stopped_by_size: bool,
}

pub(super) struct ObjectAggregateCandidateQuery<'a> {
    query_options: &'a QueryOptions,
    target: &'a ObjectAggregateRouteTarget,
    resource_scope: Option<&'a StorageResourceScope>,
    include_object_data: bool,
    computed_filter_snapshot: Option<&'a ComputedQuerySnapshot>,
}

impl<'a> ObjectAggregateCandidateQuery<'a> {
    pub(super) fn new(
        query_options: &'a QueryOptions,
        target: &'a ObjectAggregateRouteTarget,
        spec: &StorageObjectAggregateSpec,
    ) -> Self {
        Self {
            query_options,
            target,
            resource_scope: None,
            include_object_data: spec.requires_object_data(),
            computed_filter_snapshot: None,
        }
    }

    pub(super) fn resource_scope(
        mut self,
        resource_scope: Option<&'a StorageResourceScope>,
    ) -> Self {
        self.resource_scope = resource_scope;
        self
    }

    pub(super) fn include_computed_filter_data(mut self) -> Self {
        self.include_object_data = true;
        self
    }

    pub(super) fn resolved_computed_filters(mut self, snapshot: &'a ComputedQuerySnapshot) -> Self {
        self.computed_filter_snapshot = Some(snapshot);
        self.include_object_data = true;
        self
    }
}

impl ObjectAggregateCandidateBatch {
    pub(super) fn into_page(
        self,
        query_options: &QueryOptions,
    ) -> Result<ObjectAggregateCandidatePage, PostgresStorageError> {
        let limit = query_options.limit().ok_or_else(|| {
            PostgresStorageError::internal("aggregate candidate page is missing its limit")
        })?;
        if limit == 0 {
            return Err(PostgresStorageError::invalid_input(
                "aggregate candidate page limit must be positive",
            ));
        }
        let mut items = self.items;
        let has_more = self.stopped_by_size || items.len() > limit;
        items.truncate(limit);
        let next_cursor = has_more
            .then(|| {
                let candidate = items.last().ok_or_else(|| {
                    PostgresStorageError::internal(
                        "partial aggregate candidate page cannot be empty",
                    )
                })?;
                encode_cursor_values(
                    &candidate_sorts(),
                    vec![CursorValue::Integer(i64::from(candidate.id))],
                )
                .map_err(|error| PostgresStorageError::internal(error.to_string()))
            })
            .transpose()?;
        Ok(ObjectAggregateCandidatePage { items, next_cursor })
    }
}

pub(super) struct ObjectAggregateCandidatePage {
    pub(super) items: Vec<ObjectAggregateCandidate>,
    pub(super) next_cursor: Option<String>,
}

diesel::define_sql_function! {
    #[sql_name = "public.hubuum_aggregate_source_work"]
    fn aggregate_source_work(ids: Array<Integer>) -> Record<(Integer, Nullable<BigInt>)>;
}

/// Probe one identity past the ceiling in the same snapshot as all later
/// authorization, filter, total and page reads. A grouped SQL plan also admits
/// its complete input charge for every source pass before reading payloads.
pub(super) async fn admit_aggregate_sources(
    connection: &mut PostgresConnection,
    target: &ObjectAggregateRouteTarget,
    scope: Option<&StorageResourceScope>,
    grouped_passes: Option<NonZeroUsize>,
) -> Result<(), PostgresStorageError> {
    use crate::schema::hubuumobject::{hubuum_class_id, id};
    let collections =
        CollectionVisibility::for_collection(CollectionId::new(target.collection_id)?);
    let sources = object_query(&collections, scope)
        .filter(hubuum_class_id.eq(target.class_id))
        .select(id);
    if let Some(passes) = grouped_passes {
        let ceiling = StorageObjectAggregateQuery::MAX_SOURCE_CANDIDATES;
        let ids = array::<Integer, _>(sources.limit(ceiling as i64 + 1));
        let (candidates, bytes) = diesel::select(aggregate_source_work(ids))
            .get_result::<(i32, Option<i64>)>(connection)
            .await?;
        if i64::from(candidates) > ceiling as i64 {
            return Err(StorageError::api_request(ApiRequestRejection::Candidates).into());
        }
        let bytes = bytes
            .and_then(|value| usize::try_from(value).ok())
            .ok_or_else(|| {
                PostgresStorageError::unavailable("Aggregate source measurement is unavailable")
            })?;
        return StorageObjectAggregateSourceBudget::default()
            .charge_encoded(bytes.saturating_mul(passes.get()))
            .map_err(Into::into);
    }
    let overflow = sources
        .offset(StorageObjectAggregateQuery::MAX_SOURCE_CANDIDATES as i64)
        .limit(1)
        .get_result::<i32>(connection)
        .await
        .optional()?;
    if overflow.is_some() {
        return Err(StorageError::api_request(ApiRequestRejection::Candidates).into());
    }
    Ok(())
}

pub(super) async fn local_computed_filter_has_visible_candidates(
    connection: &mut PostgresConnection,
    execution: &ObjectAggregateExecution<'_>,
) -> Result<bool, PostgresStorageError> {
    use crate::schema::hubuumobject::{collection_id, hubuum_class_id, id};

    let collections =
        CollectionVisibility::for_collection(CollectionId::new(execution.target.collection_id)?);
    // Computed predicates are resolved only after a visible source exists.
    let candidate = apply_object_filters(
        object_query(&collections, execution.visibility.resources())
            .filter(hubuum_class_id.eq(execution.target.class_id)),
        &execution.paging.query_options,
        None,
        None,
    )?
    .select((hubuum_class_id, collection_id))
    .order(id.asc())
    .first::<(i32, i32)>(connection)
    .await
    .optional()?;
    let Some((class, collection)) = candidate else {
        return Ok(false);
    };
    execution.target.check_candidate(class, collection)?;
    Ok(true)
}

pub(super) async fn load_aggregate_candidate_batch(
    connection: &mut PostgresConnection,
    candidate_query: ObjectAggregateCandidateQuery<'_>,
    source_budget: &mut StorageObjectAggregateSourceBudget,
) -> Result<ObjectAggregateCandidateBatch, PostgresStorageError> {
    use crate::schema::hubuumobject::dsl::{
        collection_id as object_collection_id, created_at as object_created_at,
        description as object_description, hubuum_class_id, id as object_id, name as object_name,
        updated_at as object_updated_at,
    };

    let ObjectAggregateCandidateQuery {
        query_options,
        target,
        resource_scope,
        include_object_data,
        computed_filter_snapshot,
    } = candidate_query;
    let collection_ids =
        CollectionVisibility::for_collection(CollectionId::new(target.collection_id)?);
    let mut query = apply_object_filters(
        object_query(&collection_ids, resource_scope).filter(hubuum_class_id.eq(target.class_id)),
        query_options,
        None,
        None,
    )?;
    for parameter in query_options
        .filters()
        .iter()
        .filter(|parameter| parameter.field().computed_query().is_some())
    {
        let snapshot = computed_filter_snapshot.ok_or_else(|| {
            PostgresStorageError::internal(
                "Computed object aggregate filter is missing its resolved query snapshot",
            )
        })?;
        query = query.filter(computed_filter_predicate(parameter, snapshot)?);
    }
    let fields = vec![CursorSqlField {
        column: "hubuumobject.id",
        sql_type: CursorSqlType::Integer,
        nullable: false,
    }];
    crate::apply_query_options_with_fields!(
        query,
        query_options,
        fields,
        crate::cursor::CursorTieBreaker::new(
            FilterField::Id,
            false,
            CursorSqlField {
                column: "hubuumobject.id",
                sql_type: CursorSqlType::Integer,
                nullable: false,
            },
        )
    );
    let data_projection = if include_object_data {
        "data"
    } else {
        "NULL::jsonb"
    };
    let stream = query
        .select((
            object_id,
            object_name,
            object_collection_id,
            hubuum_class_id,
            diesel::dsl::sql::<Nullable<Jsonb>>(data_projection),
            object_description,
            object_created_at,
            object_updated_at,
        ))
        .distinct()
        .load_stream::<ObjectAggregateCandidate>(connection)
        .await?;
    futures_util::pin_mut!(stream);
    let bound = ObjectAggregateJsonBound::CandidateBatch;
    let mut items = Vec::new();
    let mut serialized_bytes = 2_usize;
    let mut stopped_by_size = false;
    while let Some(candidate) = stream.try_next().await? {
        let candidate_bytes = bound.measure(&candidate)?;
        source_budget.charge_encoded(candidate_bytes)?;
        let next_size = serialized_bytes
            .checked_add(candidate_bytes.saturating_add(1))
            .ok_or_else(|| bound.overflow_error())?;
        if next_size > bound.max_bytes() {
            if items.is_empty() {
                return Err(bound.overflow_error());
            }
            stopped_by_size = true;
            break;
        }
        items.push(candidate);
        serialized_bytes = next_size;
    }
    Ok(ObjectAggregateCandidateBatch {
        items,
        stopped_by_size,
    })
}

pub(super) fn candidate_sorts() -> Vec<SortParam> {
    vec![SortParam {
        field: FilterField::Id,
        descending: false,
    }]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::operations::object_aggregate::candidate_execution_options;
    use crate::test_support::integration_test_pool;
    use crate::with_transaction;
    use hubuum_storage_core::StorageObjectAggregateSort;

    #[tokio::test]
    async fn aggregate_source_budget_charges_lookahead_again_on_the_next_page() {
        let pool = integration_test_pool(1);
        with_transaction(&pool, async |connection| -> Result<(), PostgresStorageError> {
            diesel::sql_query("CREATE TEMP TABLE hubuumobject (LIKE public.hubuumobject INCLUDING DEFAULTS) ON COMMIT DROP")
                .execute(connection).await?;
            diesel::sql_query("INSERT INTO pg_temp.hubuumobject (id, name, description, collection_id, hubuum_class_id, data)
                VALUES (1, 'first', '', 1, 1, '{}'), (2, 'second', '', 1, 1, '{}')")
                .execute(connection).await?;
            let target = ObjectAggregateRouteTarget { class_id: 1, class_name: "test".into(), collection_id: 1 };
            let spec = StorageObjectAggregateSpec::try_new(
                ["name".parse().unwrap()], [], StorageObjectAggregateSort::DimensionsAscending,
            ).unwrap();
            let mut options = QueryOptions::new(vec![], candidate_sorts(), Some(1), None, false).unwrap();
            let mut budget = StorageObjectAggregateSourceBudget::default();
            let database_options = candidate_execution_options(&options)?;
            let first = load_aggregate_candidate_batch(connection,
                ObjectAggregateCandidateQuery::new(&database_options, &target, &spec), &mut budget).await?;
            assert_eq!(first.items.len(), 2);
            let batch_bytes = first.items.iter()
                .map(|row| ObjectAggregateJsonBound::CandidateBatch.measure(row))
                .sum::<Result<usize, _>>()?;
            // Leave exactly enough capacity to read each distinct row once.
            budget.charge_encoded(StorageObjectAggregateSourceBudget::MAX_BYTES - batch_bytes)?;
            let cursor = first.into_page(&options)?.next_cursor.unwrap();
            options.set_validated_cursor(Some(cursor.try_into().unwrap()));
            let database_options = candidate_execution_options(&options)?;
            let error = load_aggregate_candidate_batch(connection,
                ObjectAggregateCandidateQuery::new(&database_options, &target, &spec), &mut budget).await
                .err().expect("the repeated lookahead must exceed the remaining capacity");
            assert_eq!(StorageError::from(error).api_request_rejection(), Some(ApiRequestRejection::SourceBytes));
            Ok(())
        }).await.unwrap();
    }
}
