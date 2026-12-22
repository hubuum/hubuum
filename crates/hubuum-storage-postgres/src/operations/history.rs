pub(crate) mod computed;
pub(crate) mod relations;

use chrono::{DateTime, NaiveDateTime, Utc};
use diesel::dsl::{exists, not, sql};
use diesel::expression::SqlLiteral;
use diesel::prelude::{BoolExpressionMethods, ExpressionMethods, OptionalExtension, QueryDsl};
use diesel::sql_types::{
    Array, BigInt, Bool, Jsonb, Nullable, Text, Timestamp, Timestamptz, Uuid as SqlUuid,
};
use diesel::{
    IntoSql, NullableExpressionMethods, PgAnyJsonExpressionMethods, PgExpressionMethods,
    SelectableHelper,
};
use diesel_async::RunQueryDsl;
use hubuum_domain::{
    ClassId, CollectionId, HistoryRecordId, ObjectId, PrincipalId, PrincipalIdentity, ResourceId,
    ResourceIdentity, ResourceRevision, TaskId,
};
use hubuum_query::{FilterField, QueryOptions};
use hubuum_storage_core::{
    ApiRequestExactTotal, StorageClass, StorageClassHistoryRecord, StorageClassObjectsAsOfQuery,
    StorageClassSchemaPolicy, StorageCollection, StorageCollectionHistoryRecord,
    StorageExportTemplate, StorageExportTemplateDefinition, StorageExportTemplateHistoryRecord,
    StorageHistoryAsOfQuery, StorageHistoryCollectionScope, StorageHistoryListQuery,
    StorageHistoryMetadata, StorageHistoryOperation, StorageHistoryPrincipalName,
    StorageIdentityEvidence, StorageObject, StorageObjectHistoryAsOfQuery,
    StorageObjectHistoryListQuery, StorageObjectHistoryNameQuery, StorageObjectHistoryRecord,
    StoragePage, StorageRemoteTarget, StorageRemoteTargetDefinition,
    StorageRemoteTargetHistoryRecord, StorageRemoteTargetHttpMethod, StorageRemoteTargetPolicy,
    StorageRemoteTargetSubjectType, StorageRemoteTargetTransport,
};
use serde_json::Value;
use std::collections::HashMap;
use uuid::Uuid;

use super::bounded_count::count_matches;
use crate::cursor::{CursorSqlField, CursorSqlType};
use crate::revision::record_metadata;
use crate::{PostgresRevision, PostgresRuntime, PostgresStorageError};

#[cfg(test)]
mod name_tests;
#[cfg(test)]
mod population_tests;

/// The fixed path must stay literal so PostgreSQL generic prepared plans can
/// match the installed expression indexes. Resource values remain parameters.
pub(crate) fn resource_identity_path() -> SqlLiteral<Array<Text>> {
    sql("'{subject,identity,identity}'")
}

#[derive(diesel::Queryable, diesel::Selectable)]
#[diesel(table_name = crate::schema::collections_history)]
struct CollectionHistoryRow {
    logical_identity: Option<Value>,
    id: i32,
    name: String,
    description: String,
    created_at: NaiveDateTime,
    updated_at: NaiveDateTime,
    parent_collection_id: Option<i32>,
    op: String,
    valid_from: DateTime<Utc>,
    valid_to: Option<DateTime<Utc>>,
    actor_id: Option<i32>,
    history_id: i64,
    actor_kind: Option<String>,
    initiator_user_id: Option<i32>,
    task_id: Option<i32>,
    revision: PostgresRevision,
}

#[derive(diesel::Queryable, diesel::Selectable)]
#[diesel(table_name = crate::schema::hubuumclass_history)]
struct ClassHistoryRow {
    logical_identity: Option<Value>,
    id: i32,
    name: String,
    collection_id: i32,
    json_schema: Option<Value>,
    validate_schema: bool,
    description: String,
    created_at: NaiveDateTime,
    updated_at: NaiveDateTime,
    op: String,
    valid_from: DateTime<Utc>,
    valid_to: Option<DateTime<Utc>>,
    actor_id: Option<i32>,
    history_id: i64,
    actor_kind: Option<String>,
    initiator_user_id: Option<i32>,
    task_id: Option<i32>,
    revision: PostgresRevision,
}

#[derive(diesel::Queryable, diesel::Selectable)]
#[diesel(table_name = crate::schema::hubuumobject_history)]
struct ObjectHistoryRow {
    logical_identity: Option<Value>,
    id: i32,
    name: String,
    collection_id: i32,
    hubuum_class_id: i32,
    data: Value,
    description: String,
    created_at: NaiveDateTime,
    updated_at: NaiveDateTime,
    op: String,
    valid_from: DateTime<Utc>,
    valid_to: Option<DateTime<Utc>>,
    actor_id: Option<i32>,
    history_id: i64,
    actor_kind: Option<String>,
    initiator_user_id: Option<i32>,
    task_id: Option<i32>,
    revision: PostgresRevision,
}

#[derive(diesel::Queryable, diesel::Selectable)]
#[diesel(table_name = crate::schema::export_templates_history)]
struct ExportTemplateHistoryRow {
    logical_identity: Option<Value>,
    id: i32,
    collection_id: i32,
    name: String,
    description: String,
    content_type: String,
    template: String,
    kind: String,
    scope_kind: Option<String>,
    class_id: Option<i32>,
    default_query: Option<String>,
    include: Option<Value>,
    relation_context: Option<Value>,
    default_missing_data_policy: Option<String>,
    default_limits: Option<Value>,
    created_at: NaiveDateTime,
    updated_at: NaiveDateTime,
    op: String,
    valid_from: DateTime<Utc>,
    valid_to: Option<DateTime<Utc>>,
    actor_id: Option<i32>,
    history_id: i64,
    actor_kind: Option<String>,
    initiator_user_id: Option<i32>,
    task_id: Option<i32>,
    revision: PostgresRevision,
}

#[derive(diesel::Queryable, diesel::Selectable)]
#[diesel(table_name = crate::schema::remote_targets_history)]
struct RemoteTargetHistoryRow {
    logical_identity: Option<Value>,
    id: i32,
    collection_id: i32,
    class_id: Option<i32>,
    name: String,
    description: String,
    method: String,
    url_template: String,
    headers_template: Value,
    body_template: Option<String>,
    auth_config: Value,
    allowed_subject_types: Value,
    timeout_ms: i32,
    enabled: bool,
    created_at: NaiveDateTime,
    updated_at: NaiveDateTime,
    op: String,
    valid_from: DateTime<Utc>,
    valid_to: Option<DateTime<Utc>>,
    actor_id: Option<i32>,
    history_id: i64,
    actor_kind: Option<String>,
    initiator_user_id: Option<i32>,
    task_id: Option<i32>,
    revision: PostgresRevision,
}

macro_rules! metadata {
    ($row:expr) => {{
        let row = &$row;
        Ok::<_, PostgresStorageError>(
            project_history_metadata(
                history_operation(&row.op)?,
                row.valid_from,
                row.valid_to,
                HistoryRecordId::new(row.history_id)?,
                row.revision.into_domain(),
            )?
            .actor(
                row.actor_id.map(PrincipalId::new).transpose()?,
                row.actor_kind.clone(),
            )
            .initiator_principal_id(row.initiator_user_id.map(PrincipalId::new).transpose()?)
            .task_id(row.task_id.map(TaskId::new).transpose()?)
            .with_logical_identity(history_identity(row.logical_identity.clone())?),
        )
    }};
}

pub(super) fn history_identity(
    value: Option<Value>,
) -> Result<StorageIdentityEvidence, PostgresStorageError> {
    let value = value
        .ok_or_else(|| PostgresStorageError::database("History identity backfill is incomplete"))?;
    serde_json::from_value(value)
        .map_err(|error| PostgresStorageError::invalid_persisted_value("history identity", error))
}

fn project_history_metadata(
    operation: StorageHistoryOperation,
    valid_from: DateTime<Utc>,
    valid_to: Option<DateTime<Utc>>,
    history_entry_id: HistoryRecordId,
    revision: ResourceRevision,
) -> Result<StorageHistoryMetadata, PostgresStorageError> {
    crate::validate_persisted(
        "history metadata",
        StorageHistoryMetadata::try_new(
            operation,
            valid_from,
            valid_to,
            history_entry_id,
            revision,
        ),
    )
}

fn history_operation(value: &str) -> Result<StorageHistoryOperation, PostgresStorageError> {
    match value {
        "I" => Ok(StorageHistoryOperation::Create),
        "U" => Ok(StorageHistoryOperation::Update),
        "D" => Ok(StorageHistoryOperation::Delete),
        _ => Err(PostgresStorageError::invalid_persisted_value(
            "history operation",
            value,
        )),
    }
}

impl TryFrom<CollectionHistoryRow> for StorageCollectionHistoryRecord {
    type Error = PostgresStorageError;

    fn try_from(row: CollectionHistoryRow) -> Result<Self, Self::Error> {
        let metadata = metadata!(row)?;
        let record = crate::validate_persisted(
            "collection history record",
            StorageCollection::try_new(
                record_metadata(row.id, row.created_at, row.updated_at, row.revision)?,
                row.name,
                row.description,
                row.parent_collection_id
                    .map(CollectionId::new)
                    .transpose()?,
            ),
        )?;
        crate::validate_persisted(
            "collection history projection",
            Self::try_new(record, metadata),
        )
    }
}

impl TryFrom<ClassHistoryRow> for StorageClassHistoryRecord {
    type Error = PostgresStorageError;

    fn try_from(row: ClassHistoryRow) -> Result<Self, Self::Error> {
        let metadata = metadata!(row)?;
        let schema_policy =
            StorageClassSchemaPolicy::try_from_parts(row.json_schema, row.validate_schema)
                .map_err(|error| {
                    PostgresStorageError::invalid_persisted_value(
                        "class history schema policy",
                        error,
                    )
                })?;
        let record = StorageClass::builder(
            record_metadata(row.id, row.created_at, row.updated_at, row.revision)?,
            row.name,
            CollectionId::new(row.collection_id)?,
            row.description,
        )
        .schema_policy(schema_policy)
        .build();
        crate::validate_persisted("class history projection", Self::try_new(record, metadata))
    }
}

impl TryFrom<ObjectHistoryRow> for StorageObjectHistoryRecord {
    type Error = PostgresStorageError;

    fn try_from(row: ObjectHistoryRow) -> Result<Self, Self::Error> {
        let metadata = metadata!(row)?;
        let record = StorageObject::new(
            record_metadata(row.id, row.created_at, row.updated_at, row.revision)?,
            row.name,
            CollectionId::new(row.collection_id)?,
            ClassId::new(row.hubuum_class_id)?,
            row.data,
            row.description,
        );
        crate::validate_persisted("object history projection", Self::try_new(record, metadata))
    }
}

impl TryFrom<ExportTemplateHistoryRow> for StorageExportTemplateHistoryRecord {
    type Error = PostgresStorageError;

    fn try_from(row: ExportTemplateHistoryRow) -> Result<Self, Self::Error> {
        let metadata = metadata!(row)?;
        let definition = StorageExportTemplateDefinition::new(
            row.description,
            row.content_type,
            row.template,
            row.kind,
        )
        .with_scope(row.scope_kind, row.class_id.map(ClassId::new).transpose()?)
        .with_default_query(row.default_query)
        .with_include(row.include)
        .with_relation_context(row.relation_context)
        .with_default_missing_data_policy(row.default_missing_data_policy)
        .with_default_limits(row.default_limits);
        let record = StorageExportTemplate::new(
            record_metadata(row.id, row.created_at, row.updated_at, row.revision)?,
            CollectionId::new(row.collection_id)?,
            row.name,
            definition,
        );
        crate::validate_persisted(
            "export-template history projection",
            Self::try_new(record, metadata),
        )
    }
}

impl TryFrom<RemoteTargetHistoryRow> for StorageRemoteTargetHistoryRecord {
    type Error = PostgresStorageError;

    fn try_from(row: RemoteTargetHistoryRow) -> Result<Self, Self::Error> {
        let metadata = metadata!(row)?;
        let allowed_subject_types =
            serde_json::from_value::<Vec<String>>(row.allowed_subject_types)
                .map_err(|error| {
                    PostgresStorageError::invalid_persisted_value(
                        "remote target history subject policy",
                        error,
                    )
                })?
                .into_iter()
                .map(|subject_type| {
                    subject_type
                        .parse::<StorageRemoteTargetSubjectType>()
                        .map_err(|error| {
                            PostgresStorageError::invalid_persisted_value(
                                "remote target history subject type",
                                error,
                            )
                        })
                })
                .collect::<Result<Vec<_>, _>>()?;
        let definition = StorageRemoteTargetDefinition::new(
            row.description,
            StorageRemoteTargetTransport::try_new(
                row.method
                    .parse::<StorageRemoteTargetHttpMethod>()
                    .map_err(|error| {
                        PostgresStorageError::invalid_persisted_value(
                            "remote target history HTTP method",
                            error,
                        )
                    })?,
                row.url_template,
                row.headers_template,
                row.body_template,
                row.auth_config,
                row.timeout_ms,
            )
            .map_err(|error| {
                PostgresStorageError::invalid_persisted_value(
                    "remote target history transport",
                    error,
                )
            })?,
            StorageRemoteTargetPolicy::try_new(
                row.class_id.map(ClassId::new).transpose()?,
                allowed_subject_types,
                row.enabled,
            )
            .map_err(|error| {
                PostgresStorageError::invalid_persisted_value("remote target history policy", error)
            })?,
        );
        let record = StorageRemoteTarget::new(
            record_metadata(row.id, row.created_at, row.updated_at, row.revision)?,
            CollectionId::new(row.collection_id)?,
            row.name,
            definition,
        );
        crate::validate_persisted(
            "remote-target history projection",
            Self::try_new(record, metadata),
        )
    }
}

pub async fn resolve_principal_names(
    runtime: &PostgresRuntime,
    mut principal_ids: Vec<PrincipalIdentity>,
) -> Result<Vec<StorageHistoryPrincipalName>, PostgresStorageError> {
    principal_ids.sort_unstable();
    principal_ids.dedup();
    if principal_ids.is_empty() {
        return Ok(Vec::new());
    }
    let principal_ids = principal_ids
        .into_iter()
        .map(|id| id.to_string())
        .collect::<Vec<_>>();
    runtime
        .with_connection(async |connection| {
            use crate::schema::principals::dsl::{
                logical_identity, name as principal_name, principals,
            };
            let identity = logical_identity.retrieve_by_path_as_text(resource_identity_path());
            principals
                .filter(identity.clone().eq_any(principal_ids))
                .order(identity.clone().asc())
                .select((identity.assume_not_null(), principal_name))
                .load::<(String, String)>(connection)
                .await?
                .into_iter()
                .map(|(identity, name)| {
                    let identity = identity.parse().map_err(|_| {
                        PostgresStorageError::database("Invalid principal identity")
                    })?;
                    Ok::<_, PostgresStorageError>(StorageHistoryPrincipalName::new(identity, name))
                })
                .collect()
        })
        .await
}

async fn require_unrestricted_history_absence(
    connection: &mut crate::PostgresConnection,
    family: &'static str,
    resource: ResourceIdentity,
    entity_id: ResourceId,
    at: DateTime<Utc>,
) -> Result<(), PostgresStorageError> {
    let visible = diesel::select(history_requested_as_of_visible(
        family,
        Uuid::from_bytes(*resource.as_bytes()),
        at,
    ))
    .get_result::<bool>(connection)
    .await?;
    if !visible {
        return Err(PostgresStorageError::not_found(
            "Historical version is expired",
        ));
    }
    macro_rules! before_creation {
        ($table:ident) => {{
            use crate::schema::$table;
            diesel::select(exists(
                $table::table
                    .filter($table::id.eq(entity_id.id()))
                    .filter(
                        $table::logical_identity
                            .retrieve_by_path_as_text(resource_identity_path())
                            .eq(resource.to_string()),
                    )
                    .filter(history_created_at("UTC", $table::created_at).gt(at)),
            ))
            .get_result::<bool>(connection)
            .await?
        }};
    }
    let before_creation = match family {
        "collection" => before_creation!(collections),
        "class" => before_creation!(hubuumclass),
        "object" => before_creation!(hubuumobject),
        "export_template" => before_creation!(export_templates),
        "remote_target" => before_creation!(remote_targets),
        _ => {
            return Err(PostgresStorageError::unavailable(
                "Unsupported canonical empty-history proof",
            ));
        }
    };
    if !before_creation {
        return Err(PostgresStorageError::unavailable(
            "Historical coverage for the original resource is unavailable",
        ));
    }
    Ok(())
}

#[diesel::declare_sql_function]
extern "SQL" {
    #[sql_name = "pg_catalog.timezone"]
    fn history_created_at(timezone: Text, value: Timestamp) -> Timestamptz;

    #[sql_name = "public.hubuum_history_version_visible"]
    fn history_version_visible(family: Text, identity: Nullable<Jsonb>) -> Bool;

    #[sql_name = "public.hubuum_history_as_of_visible"]
    fn history_as_of_visible(
        family: Text,
        identity: Nullable<Jsonb>,
        at: Timestamptz,
        selected_from: Timestamptz,
    ) -> Bool;

    #[sql_name = "public.hubuum_history_requested_as_of_visible"]
    fn history_requested_as_of_visible(family: Text, resource: SqlUuid, at: Timestamptz) -> Bool;
}

fn history_cursor_fields(
    options: &QueryOptions,
    table: &'static str,
) -> Result<Vec<CursorSqlField<String>>, PostgresStorageError> {
    options
        .sort()
        .iter()
        .map(|sort| history_cursor_field(&sort.field, table))
        .collect()
}

fn history_cursor_field(
    field: &FilterField,
    table: &'static str,
) -> Result<CursorSqlField<String>, PostgresStorageError> {
    let column = match field {
        FilterField::HistoryId => "history_id",
        FilterField::Revision => "revision",
        field => {
            return Err(PostgresStorageError::invalid_input(format!(
                "Field '{field}' is not orderable for history"
            )));
        }
    };
    Ok(CursorSqlField {
        column: format!("{table}.{column}"),
        sql_type: CursorSqlType::BigInt,
        nullable: false,
    })
}

fn validate_history_filters(options: &QueryOptions) -> Result<(), PostgresStorageError> {
    for parameter in options.filters() {
        if *parameter.field() != FilterField::Revision {
            return Err(PostgresStorageError::invalid_input(format!(
                "Field '{}' is not searchable for history",
                *parameter.field()
            )));
        }
    }
    Ok(())
}

fn visible_collection_ids(scope: &StorageHistoryCollectionScope) -> Option<Vec<i32>> {
    match scope {
        StorageHistoryCollectionScope::All => None,
        StorageHistoryCollectionScope::Visible(ids) => {
            Some(ids.iter().copied().map(CollectionId::id).collect())
        }
    }
}

// Markers omit descriptions and resource snapshots, but retain the same
// scalar allowance, text labels and identity evidence as ordinary pages.
macro_rules! history_source_bytes {
    (marker) => {
        "256::bigint + octet_length(name) + octet_length(op)
         + coalesce(octet_length(actor_kind),0) + coalesce(octet_length(logical_identity::text),0)"
    };
    ($extra:literal) => {
        concat!(
            history_source_bytes!(marker),
            " + octet_length(description)",
            $extra
        )
    };
}

const CLASS_HISTORY_SOURCE_BYTES: &str =
    history_source_bytes!(" + coalesce(octet_length(json_schema::text),0)");
const OBJECT_HISTORY_SOURCE_BYTES: &str = history_source_bytes!(" + octet_length(data::text)");

fn history_measurement_limit(limit: Option<usize>) -> i64 {
    let maximum = ApiRequestExactTotal::MAX_MATCHES as usize + 1;
    limit.unwrap_or(maximum).min(maximum) as i64
}

// First select ordered IDs and logical byte counts in the same snapshot as the
// payload fetch. Fetching by ID avoids buffering a large page in the driver
// before checking the allowance. Reconstruct the exact original order.
macro_rules! load_history_page {
    ($records:ident, $connection:ident, $limit:expr, $table:ident, $row:ty, $size:expr) => {
        load_history_page!(
            $records,
            $connection,
            $limit,
            $table,
            $row,
            $size,
            <$row>::as_select()
        )
    };
    ($records:ident, $connection:ident, $limit:expr, $table:ident, $row:ty, $size:expr, $projection:expr) => {{
        if let Some(budget) = crate::runtime::current_execution_scope().history_page_budget() {
            use crate::schema::$table::dsl as source;
            let candidates = $records
                .select((source::history_id, sql::<BigInt>($size)))
                .limit(history_measurement_limit($limit))
                .load::<(i64, i64)>($connection)
                .await?;
            let mut ids = Vec::with_capacity(candidates.len());
            let mut source_bytes = 0u64;
            for (entry_key, bytes) in candidates {
                let bytes = u64::try_from(bytes).map_err(|_| {
                    PostgresStorageError::database("Invalid history source measurement")
                })?;
                source_bytes = source_bytes.checked_add(bytes).ok_or_else(|| {
                    PostgresStorageError::database("Invalid history source measurement")
                })?;
                ids.push(entry_key);
            }
            budget.charge(ids.len() as i64, source_bytes)?;
            let mut selected = HashMap::with_capacity(ids.len());
            if !ids.is_empty() {
                let rows = source::$table
                    .filter(source::history_id.eq_any(&ids))
                    .select($projection)
                    .limit(ids.len() as i64)
                    .load::<$row>($connection)
                    .await?;
                selected.extend(rows.into_iter().map(|row| (row.history_id, row)));
            }
            ids.into_iter()
                .map(|entry_key| {
                    selected.remove(&entry_key).ok_or_else(|| {
                        PostgresStorageError::database(
                            "Admitted history row is missing from its snapshot",
                        )
                    })
                })
                .collect::<Result<Vec<_>, _>>()?
        } else {
            $records
                .select($projection)
                .load::<$row>($connection)
                .await?
        }
    }};
}

pub(crate) mod navigation;

// Preserve the distinction between an absent, invisible and visible version.
// Measure variable fields only after the original visibility check succeeds.
macro_rules! load_history_at {
    ($records:ident, $visible:ident, $connection:ident, $table:ident, $row:ty, $size:expr, $hidden:literal) => {{
        use crate::schema::$table::dsl as source;
        if let Some(budget) = crate::runtime::current_execution_scope().history_page_budget() {
            let size_if_visible = diesel::dsl::case_when($visible, sql::<BigInt>($size));
            let measured = $records
                .select((source::history_id, size_if_visible))
                .first::<(i64, Option<i64>)>($connection)
                .await
                .optional()?;
            match measured {
                None => None,
                Some((_, None)) => return Err(PostgresStorageError::not_found($hidden)),
                Some((entry_key, Some(bytes))) => {
                    let bytes = u64::try_from(bytes).map_err(|_| {
                        PostgresStorageError::database("Invalid history source measurement")
                    })?;
                    budget.charge(1, bytes)?;
                    Some(
                        source::$table
                            .filter(source::history_id.eq(entry_key))
                            .select(<$row>::as_select())
                            .get_result::<$row>($connection)
                            .await?,
                    )
                }
            }
        } else {
            match $records
                .select((<$row>::as_select(), $visible))
                .first::<($row, bool)>($connection)
                .await
                .optional()?
            {
                None => None,
                Some((_, false)) => return Err(PostgresStorageError::not_found($hidden)),
                Some((row, true)) => Some(row),
            }
        }
    }};
}

macro_rules! history_operations {
    (
        $list_fn:ident,
        $as_of_fn:ident,
        $table:ident,
        $table_name:literal,
        $family:literal,
        $row:ty,
        $record:ty,
        $visibility_column:ident,
        $source_size:expr
    ) => {
        pub async fn $list_fn(
            runtime: &PostgresRuntime,
            query: StorageHistoryListQuery,
        ) -> Result<StoragePage<$record>, PostgresStorageError> {
            let (entity_id, options, scope) = query.into_parts();
            let visible_collection_ids = visible_collection_ids(&scope);
            validate_history_filters(&options)?;
            let fields = history_cursor_fields(&options, $table_name)?;
            runtime
                .with_read_only_snapshot(async |connection| {
                    use crate::schema::$table::dsl::*;

                    let mut count_query = crate::schema::$table::table
                        .into_boxed()
                        .filter(id.eq(entity_id.id()))
                        .filter(history_version_visible($family, logical_identity));
                    if let Some(collection_ids) = &visible_collection_ids {
                        count_query = count_query.filter($visibility_column.eq_any(collection_ids));
                    }
                    for parameter in options.filters() {
                        crate::postgres_revision_filter!(count_query, parameter, revision);
                    }
                    let total = if options.include_total() {
                        Some(count_matches(connection, count_query.select(history_id)).await?)
                    } else {
                        None
                    };

                    let mut records = crate::schema::$table::table
                        .into_boxed()
                        .filter(id.eq(entity_id.id()))
                        .filter(history_version_visible($family, logical_identity));
                    if let Some(collection_ids) = &visible_collection_ids {
                        records = records.filter($visibility_column.eq_any(collection_ids));
                    }
                    for parameter in options.filters() {
                        crate::postgres_revision_filter!(records, parameter, revision);
                    }
                    crate::apply_query_options_with_fields!(
                        records,
                        options,
                        fields,
                        crate::cursor::CursorTieBreaker::new(
                            FilterField::HistoryId,
                            false,
                            history_cursor_field(&FilterField::HistoryId, $table_name)?,
                        )
                    );
                    let rows = load_history_page!(
                        records,
                        connection,
                        options.limit(),
                        $table,
                        $row,
                        $source_size
                    )
                    .into_iter()
                    .map(<$record>::try_from)
                    .collect::<Result<Vec<_>, _>>()?;
                    crate::persisted_page(rows, total)
                })
                .await
        }

        pub async fn $as_of_fn(
            runtime: &PostgresRuntime,
            query: StorageHistoryAsOfQuery,
        ) -> Result<Option<$record>, PostgresStorageError> {
            let expected_resource = query.expected_resource();
            if expected_resource.is_none()
                && crate::runtime::current_execution_scope()
                    .history_read_override()
                    .is_some()
            {
                return Err(PostgresStorageError::unavailable(
                    "Online history reads require the original logical resource identity",
                ));
            }
            let (entity_id, at) = query.into_parts();
            runtime
                .with_read_only_snapshot(async |connection| {
                    use crate::schema::$table::dsl::*;

                    let expected = expected_resource.map(|identity| identity.to_string());
                    let visible = history_as_of_visible($family, logical_identity, at, valid_from)
                        .and(
                            expected.is_none().into_sql::<Bool>().or(logical_identity
                                .retrieve_by_path_as_text(resource_identity_path())
                                .is_not_distinct_from(expected)),
                        );
                    let records = crate::schema::$table::table
                        .filter(id.eq(entity_id.id()))
                        .filter(valid_from.le(at))
                        .filter(valid_to.is_null().or(valid_to.gt(at)))
                        .order(history_id.desc());
                    let Some(row) = load_history_at!(
                        records,
                        visible,
                        connection,
                        $table,
                        $row,
                        $source_size,
                        "Historical version is expired or differs from the original resource"
                    ) else {
                        if let Some(resource) = expected_resource {
                            require_unrestricted_history_absence(
                                connection, $family, resource, entity_id, at,
                            )
                            .await?;
                        }
                        return Ok(None);
                    };
                    <$record>::try_from(row).map(Some)
                })
                .await
        }
    };
}

history_operations!(
    list_collection_history,
    get_collection_history_as_of,
    collections_history,
    "collections_history",
    "collection",
    CollectionHistoryRow,
    StorageCollectionHistoryRecord,
    id,
    history_source_bytes!("")
);

history_operations!(
    list_class_history,
    get_class_history_as_of,
    hubuumclass_history,
    "hubuumclass_history",
    "class",
    ClassHistoryRow,
    StorageClassHistoryRecord,
    collection_id,
    CLASS_HISTORY_SOURCE_BYTES
);

history_operations!(
    list_export_template_history,
    get_export_template_history_as_of,
    export_templates_history,
    "export_templates_history",
    "export_template",
    ExportTemplateHistoryRow,
    StorageExportTemplateHistoryRecord,
    collection_id,
    history_source_bytes!(
        " + octet_length(content_type) + octet_length(template) + octet_length(kind) + coalesce(octet_length(scope_kind),0) + coalesce(octet_length(default_query),0) + coalesce(octet_length(include::text),0) + coalesce(octet_length(relation_context::text),0) + coalesce(octet_length(default_missing_data_policy),0) + coalesce(octet_length(default_limits::text),0)"
    )
);

history_operations!(
    list_remote_target_history,
    get_remote_target_history_as_of,
    remote_targets_history,
    "remote_targets_history",
    "remote_target",
    RemoteTargetHistoryRow,
    StorageRemoteTargetHistoryRecord,
    collection_id,
    history_source_bytes!(
        " + octet_length(method) + octet_length(url_template) + octet_length(headers_template::text) + coalesce(octet_length(body_template),0) + octet_length(auth_config::text) + octet_length(allowed_subject_types::text)"
    )
);

pub async fn list_object_history(
    runtime: &PostgresRuntime,
    query: StorageObjectHistoryListQuery,
) -> Result<StoragePage<StorageObjectHistoryRecord>, PostgresStorageError> {
    let (object_id, class_id, options, scope) = query.into_parts();
    let visible_collection_ids = visible_collection_ids(&scope);
    validate_history_filters(&options)?;
    let fields = history_cursor_fields(&options, "hubuumobject_history")?;
    runtime
        .with_read_only_snapshot(async |connection| {
            use crate::schema::hubuumobject_history::dsl as history;

            let mut count_query = history::hubuumobject_history
                .into_boxed()
                .filter(history::id.eq(object_id.id()))
                .filter(history::hubuum_class_id.eq(class_id.id()))
                .filter(history_version_visible("object", history::logical_identity));
            if let Some(collection_ids) = &visible_collection_ids {
                count_query = count_query.filter(history::collection_id.eq_any(collection_ids));
            }
            for parameter in options.filters() {
                crate::postgres_revision_filter!(count_query, parameter, history::revision);
            }
            let total = if options.include_total() {
                Some(count_matches(connection, count_query.select(history::history_id)).await?)
            } else {
                None
            };

            let mut records = history::hubuumobject_history
                .into_boxed()
                .filter(history::id.eq(object_id.id()))
                .filter(history::hubuum_class_id.eq(class_id.id()))
                .filter(history_version_visible("object", history::logical_identity));
            if let Some(collection_ids) = &visible_collection_ids {
                records = records.filter(history::collection_id.eq_any(collection_ids));
            }
            for parameter in options.filters() {
                crate::postgres_revision_filter!(records, parameter, history::revision);
            }
            crate::apply_query_options_with_fields!(
                records,
                options,
                fields,
                crate::cursor::CursorTieBreaker::new(
                    FilterField::HistoryId,
                    false,
                    history_cursor_field(&FilterField::HistoryId, "hubuumobject_history")?,
                )
            );
            let rows = load_history_page!(
                records,
                connection,
                options.limit(),
                hubuumobject_history,
                ObjectHistoryRow,
                OBJECT_HISTORY_SOURCE_BYTES
            )
            .into_iter()
            .map(StorageObjectHistoryRecord::try_from)
            .collect::<Result<Vec<_>, _>>()?;
            crate::persisted_page(rows, total)
        })
        .await
}

fn object_name_history_query(
    query: &StorageObjectHistoryNameQuery,
) -> Result<
    crate::schema::hubuumobject_history::BoxedQuery<'static, diesel::pg::Pg>,
    PostgresStorageError,
> {
    use crate::schema::{hubuumobject::dsl as live, hubuumobject_history::dsl as history};

    let mut records = history::hubuumobject_history
        .into_boxed()
        .filter(history::hubuum_class_id.eq(query.class_id().id()))
        .filter(history::name.eq(query.name().to_owned()))
        .filter(history_version_visible("object", history::logical_identity));
    let current_ids = live::hubuumobject.select(live::id);
    if let Some(collection_ids) = visible_collection_ids(query.collection_scope()) {
        let readable_ids = current_ids.filter(live::collection_id.eq_any(collection_ids.clone()));
        let visible = history::id
            .eq_any(readable_ids)
            .and(history::collection_id.eq_any(collection_ids));
        if query.include_deleted() {
            records = records.filter(visible.or(history::id.ne_all(current_ids)));
        } else {
            records = records.filter(visible);
        }
    } else if !query.include_deleted() {
        records = records.filter(history::id.eq_any(current_ids));
    }
    for parameter in query.options().filters() {
        crate::postgres_revision_filter!(records, parameter, history::revision);
    }
    Ok(records)
}

pub async fn list_object_history_by_name(
    runtime: &PostgresRuntime,
    query: StorageObjectHistoryNameQuery,
) -> Result<StoragePage<StorageObjectHistoryRecord>, PostgresStorageError> {
    let options = query.options();
    let fields = history_cursor_fields(options, "hubuumobject_history")?;
    runtime
        .with_read_only_snapshot(async |connection| {
            let total = if options.include_total() {
                Some(
                    count_matches(
                        connection,
                        object_name_history_query(&query)?
                            .select(crate::schema::hubuumobject_history::history_id),
                    )
                    .await?,
                )
            } else {
                None
            };
            let mut records = object_name_history_query(&query)?;
            crate::apply_query_options_with_fields!(
                records,
                options,
                fields,
                crate::cursor::CursorTieBreaker::new(
                    FilterField::HistoryId,
                    false,
                    history_cursor_field(&FilterField::HistoryId, "hubuumobject_history")?,
                )
            );
            let rows = load_history_page!(
                records,
                connection,
                options.limit(),
                hubuumobject_history,
                ObjectHistoryRow,
                OBJECT_HISTORY_SOURCE_BYTES
            )
            .into_iter()
            .map(StorageObjectHistoryRecord::try_from)
            .collect::<Result<Vec<_>, _>>()?;
            crate::persisted_page(rows, total)
        })
        .await
}

fn class_objects_as_of_query(
    query: &StorageClassObjectsAsOfQuery,
) -> Result<
    crate::schema::hubuumobject_history::BoxedQuery<'static, diesel::pg::Pg>,
    PostgresStorageError,
> {
    use crate::schema::{hubuumobject::dsl as live, hubuumobject_history::dsl as history};

    let mut records = history::hubuumobject_history
        .into_boxed()
        .filter(history::hubuum_class_id.eq(query.class_id().id()))
        .filter(diesel::dsl::sql::<diesel::sql_types::Bool>(
            "tstzrange(hubuumobject_history.valid_from, hubuumobject_history.valid_to, '[)') @> "
        ).bind::<diesel::sql_types::Timestamptz, _>(query.at()))
        .filter(history::op.ne("D"));
    let current_ids = live::hubuumobject.select(live::id);
    if let Some(collection_ids) = visible_collection_ids(query.collection_scope()) {
        let readable_ids = current_ids.filter(live::collection_id.eq_any(collection_ids.clone()));
        let visible = history::id
            .eq_any(readable_ids)
            .and(history::collection_id.eq_any(collection_ids));
        if query.include_deleted() {
            records = records.filter(visible.or(history::id.ne_all(current_ids)));
        } else {
            records = records.filter(visible);
        }
    } else if !query.include_deleted() {
        records = records.filter(history::id.eq_any(current_ids));
    }
    for parameter in query.options().filters() {
        crate::postgres_revision_filter!(records, parameter, history::revision);
    }
    Ok(records)
}

async fn require_population_class_binding(
    connection: &mut crate::PostgresConnection,
    query: &StorageClassObjectsAsOfQuery,
) -> Result<(), PostgresStorageError> {
    let Some(expected) = query.expected_resource() else {
        if crate::runtime::current_execution_scope()
            .history_read_override()
            .is_some()
        {
            return Err(PostgresStorageError::unavailable(
                "Online populations require the original logical class identity",
            ));
        }
        return Ok(());
    };
    let expected = Uuid::from_bytes(*expected.as_bytes());
    let canonical = sql::<Bool>("EXISTS(SELECT 1 FROM public.hubuumclass WHERE id=")
        .bind::<diesel::sql_types::Integer, _>(query.class_id().id())
        .sql(" AND (logical_identity #>> '{subject,identity,identity}')::UUID=")
        .bind::<SqlUuid, _>(expected)
        .sql(")");
    let canonical = diesel::select(canonical)
        .get_result::<bool>(connection)
        .await?;
    if !canonical {
        return Err(PostgresStorageError::unavailable(
            "Original population class correspondence changed",
        ));
    }
    Ok(())
}

async fn require_population_gap_authorization(
    connection: &mut crate::PostgresConnection,
    query: &StorageClassObjectsAsOfQuery,
) -> Result<(), PostgresStorageError> {
    use std::collections::BTreeMap;

    use diesel::sql_types::{Array, BigInt, Integer, Jsonb, Text};
    use hubuum_storage_core::{
        HistoryAuthorizationResource, HistoryObjectAuthorizationRemapping,
        HistoryObjectPopulationGap, StorageError,
    };

    let scope = crate::runtime::current_execution_scope();
    let Some(context) = scope.history_read_override() else {
        return Ok(());
    };
    // Productive entry already acquired history authority before API ownership.
    // Capture on this same snapshot; do not open an exempt control transaction.
    let snapshot = crate::backend::capture_history_lifecycle_on(connection).await?;
    if snapshot.fence() != context.epoch().history() {
        return Err(PostgresStorageError::unavailable(
            "Original population history authority changed",
        ));
    }
    let gaps = HistoryObjectPopulationGap::for_population(
        snapshot.control().authority().expiry(),
        query,
        context.epoch().clone(),
    )
    .map_err(|_| {
        PostgresStorageError::unavailable(
            "Retained population lacks bounded original authorization facts",
        )
    })?;
    if gaps.is_empty() {
        return Ok(());
    }
    #[derive(diesel::QueryableByName)]
    struct Binding {
        #[diesel(sql_type = Text)]
        family: String,
        #[diesel(sql_type = Integer)]
        id: i32,
        #[diesel(sql_type = Nullable<Integer>)]
        collection_id: Option<i32>,
        #[diesel(sql_type = Nullable<Integer>)]
        class_id: Option<i32>,
        #[diesel(sql_type = Nullable<Jsonb>)]
        logical_identity: Option<Value>,
        #[diesel(sql_type = BigInt)]
        encoded_bytes: i64,
    }
    let objects = gaps
        .iter()
        .map(|g| g.facts().target().resource().to_string())
        .collect::<std::collections::BTreeSet<_>>();
    let collections = gaps
        .iter()
        .map(|g| g.facts().attribution().collection().to_string())
        .collect::<std::collections::BTreeSet<_>>();
    let classes = gaps
        .iter()
        .filter_map(|g| g.facts().attribution().class())
        .map(|id| id.to_string())
        .collect::<std::collections::BTreeSet<_>>();
    // Three bounded indexed UUID sets, never a compatibility-ID fallback.
    // Guard metadata before transferring it: 64KiB each and 1MiB in total.
    let rows = diesel::sql_query(
        "SELECT family,id,collection_id,class_id,encoded_bytes,
          CASE WHEN encoded_bytes<=65536 AND SUM(encoded_bytes) OVER(ORDER BY family,id)<=1048576 THEN logical_identity END AS logical_identity
         FROM (
          SELECT 'object'::TEXT AS family,id,collection_id,hubuum_class_id AS class_id,logical_identity,coalesce(octet_length(logical_identity::TEXT),0)::BIGINT AS encoded_bytes FROM public.hubuumobject WHERE logical_identity #>> '{subject,identity,identity}'=ANY($1)
          UNION ALL
          SELECT 'collection',id,NULL::INTEGER,NULL::INTEGER,logical_identity,coalesce(octet_length(logical_identity::TEXT),0)::BIGINT FROM public.collections WHERE logical_identity #>> '{subject,identity,identity}'=ANY($2)
          UNION ALL
          SELECT 'class',id,collection_id,NULL::INTEGER,logical_identity,coalesce(octet_length(logical_identity::TEXT),0)::BIGINT FROM public.hubuumclass WHERE logical_identity #>> '{subject,identity,identity}'=ANY($3)
         ) bounded ORDER BY family,id LIMIT 3001",
    )
    .bind::<Array<Text>, _>(objects.into_iter().collect::<Vec<_>>())
    .bind::<Array<Text>, _>(collections.into_iter().collect::<Vec<_>>())
    .bind::<Array<Text>, _>(classes.into_iter().collect::<Vec<_>>())
    .load::<Binding>(connection).await?;
    if rows.len() > HistoryObjectPopulationGap::MAX_CANDIDATES * 3 {
        return Err(PostgresStorageError::unavailable(
            "Population correspondence exceeds its row bound",
        ));
    }
    let mut bindings = BTreeMap::new();
    for row in rows {
        let identity: StorageIdentityEvidence = serde_json::from_value(
            row.logical_identity
                .filter(|_| row.encoded_bytes <= 65536)
                .ok_or_else(|| {
                    PostgresStorageError::unavailable(
                        "Population correspondence exceeds its metadata bound",
                    )
                })?,
        )
        .map_err(|error| {
            PostgresStorageError::invalid_persisted_value("population correspondence", error)
        })?;
        let resource = identity
            .subject()
            .and_then(|s| s.record_identity())
            .ok_or_else(|| {
                PostgresStorageError::unavailable("Population correspondence is unresolved")
            })?
            .resource();
        let coordinate_error = |_| {
            PostgresStorageError::unavailable("Population correspondence coordinates are invalid")
        };
        let binding = match row.family.as_str() {
            "object" => HistoryAuthorizationResource::object(
                ObjectId::new(row.id).map_err(coordinate_error)?,
                CollectionId::new(row.collection_id.ok_or_else(|| {
                    PostgresStorageError::unavailable("Missing object collection")
                })?)
                .map_err(coordinate_error)?,
                ClassId::new(
                    row.class_id
                        .ok_or_else(|| PostgresStorageError::unavailable("Missing object class"))?,
                )
                .map_err(coordinate_error)?,
                identity,
            ),
            "collection" => HistoryAuthorizationResource::collection(
                CollectionId::new(row.id).map_err(coordinate_error)?,
                identity,
            ),
            "class" => HistoryAuthorizationResource::class(
                ClassId::new(row.id).map_err(coordinate_error)?,
                CollectionId::new(row.collection_id.ok_or_else(|| {
                    PostgresStorageError::unavailable("Missing class collection")
                })?)
                .map_err(coordinate_error)?,
                identity,
            ),
            _ => {
                return Err(PostgresStorageError::unavailable(
                    "Unexpected population correspondence family",
                ));
            }
        };
        if bindings.insert((row.family, resource), binding).is_some() {
            return Err(PostgresStorageError::unavailable(
                "Population correspondence is ambiguous",
            ));
        }
    }
    for gap in gaps {
        let facts = gap.facts();
        let object = bindings.get(&("object".into(), facts.target().resource()));
        let Some(object) = object else {
            return Err(PostgresStorageError::unavailable(
                "Original object UUID correspondence is missing",
            ));
        };
        let collection = bindings.get(&("collection".into(), facts.attribution().collection()));
        let class = facts
            .attribution()
            .class()
            .and_then(|id| bindings.get(&("class".into(), id)));
        let (Some(collection), Some(class)) = (collection, class) else {
            return Err(PostgresStorageError::unavailable(
                "Population endpoint correspondence is missing",
            ));
        };
        let proof = HistoryObjectAuthorizationRemapping::new(
            facts,
            context.epoch().clone(),
            object.clone(),
            collection.clone(),
            class.clone(),
        )
        .map_err(|_| {
            PostgresStorageError::unavailable("Population correspondence or provenance differs")
        })?;
        if visible_collection_ids(query.collection_scope())
            .is_some_and(|ids| !ids.contains(&proof.collection_id().id()))
        {
            continue;
        }
        let gap = gap.with_remapping(proof).map_err(|_| {
            PostgresStorageError::unavailable(
                "Population remapping differs from its original selection",
            )
        })?;
        return Err(StorageError::history_population_gap(gap).into());
    }
    Ok(())
}

pub async fn list_class_objects_as_of(
    runtime: &PostgresRuntime,
    query: StorageClassObjectsAsOfQuery,
) -> Result<StoragePage<StorageObjectHistoryRecord>, PostgresStorageError> {
    let options = query.options();
    let fields = history_cursor_fields(options, "hubuumobject_history")?;
    runtime
        .with_read_only_snapshot(async |connection| {
            require_population_class_binding(connection, &query).await?;
            require_population_gap_authorization(connection, &query).await?;
            use crate::schema::hubuumobject_history as history;
            let visible = history_as_of_visible(
                "object",
                history::logical_identity,
                query.at(),
                history::valid_from,
            );
            let expired = diesel::select(diesel::dsl::exists(
                class_objects_as_of_query(&query)?.filter(not(visible)),
            ))
            .get_result::<bool>(connection)
            .await?;
            if expired {
                if crate::runtime::current_execution_scope()
                    .history_read_override()
                    .is_some()
                {
                    return Err(PostgresStorageError::unavailable(
                        "Expired population lacks original authorization evidence",
                    ));
                }
                return Err(PostgresStorageError::not_found(
                    "Historical object population contains an expired version",
                ));
            }
            let total = if options.include_total() {
                Some(
                    count_matches(
                        connection,
                        class_objects_as_of_query(&query)?.select(history::history_id),
                    )
                    .await?,
                )
            } else {
                None
            };
            let mut records = class_objects_as_of_query(&query)?;
            crate::apply_query_options_with_fields!(
                records,
                options,
                fields,
                crate::cursor::CursorTieBreaker::new(
                    FilterField::HistoryId,
                    false,
                    history_cursor_field(&FilterField::HistoryId, "hubuumobject_history")?,
                )
            );
            let rows = load_history_page!(
                records,
                connection,
                options.limit(),
                hubuumobject_history,
                ObjectHistoryRow,
                OBJECT_HISTORY_SOURCE_BYTES
            )
            .into_iter()
            .map(StorageObjectHistoryRecord::try_from)
            .collect::<Result<Vec<_>, _>>()?;
            crate::persisted_page(rows, total)
        })
        .await
}

pub async fn get_object_history_as_of(
    runtime: &PostgresRuntime,
    query: StorageObjectHistoryAsOfQuery,
) -> Result<Option<StorageObjectHistoryRecord>, PostgresStorageError> {
    let expected_resource = query.expected_resource();
    if expected_resource.is_none()
        && crate::runtime::current_execution_scope()
            .history_read_override()
            .is_some()
    {
        return Err(PostgresStorageError::unavailable(
            "Online object history requires the original logical resource identity",
        ));
    }
    let (object_id, class_id, at) = query.into_parts();
    runtime
        .with_read_only_snapshot(async |connection| {
            use crate::schema::hubuumobject_history::dsl as history;

            let expected = expected_resource.map(|identity| identity.to_string());
            let visible =
                history_as_of_visible("object", history::logical_identity, at, history::valid_from)
                    .and(
                        expected
                            .is_none()
                            .into_sql::<Bool>()
                            .or(history::logical_identity
                                .retrieve_by_path_as_text(resource_identity_path())
                                .is_not_distinct_from(expected)),
                    );
            let records = history::hubuumobject_history
                .filter(history::id.eq(object_id.id()))
                .filter(history::hubuum_class_id.eq(class_id.id()))
                .filter(history::valid_from.le(at))
                .filter(history::valid_to.is_null().or(history::valid_to.gt(at)))
                .order(history::history_id.desc());
            let Some(row) = load_history_at!(
                records,
                visible,
                connection,
                hubuumobject_history,
                ObjectHistoryRow,
                OBJECT_HISTORY_SOURCE_BYTES,
                "Historical version is expired or differs from the original object"
            ) else {
                if let Some(resource) = expected_resource {
                    require_unrestricted_history_absence(
                        connection,
                        "object",
                        resource,
                        ResourceId::new(object_id.id())?,
                        at,
                    )
                    .await?;
                }
                return Ok(None);
            };
            StorageObjectHistoryRecord::try_from(row).map(Some)
        })
        .await
}

#[cfg(test)]
mod tests {
    use hubuum_domain::ResourceRevision;
    use hubuum_storage_core::StorageErrorKind;

    use super::*;

    #[cfg(feature = "integration-test-support")]
    #[rstest::rstest]
    #[case::before_creation(false, true, true)]
    #[case::changed_uuid(true, true, false)]
    #[case::unproved_gap(false, false, false)]
    #[tokio::test]
    async fn original_canonical_creation_is_required_for_empty_history(
        #[case] changed: bool,
        #[case] before: bool,
        #[case] empty: bool,
    ) {
        use crate::{test_support::integration_test_pool, with_transaction};
        use diesel::sql_types::{Integer, Jsonb, Text, Timestamp};
        use diesel::{QueryableByName, sql_query};
        use diesel_async::SimpleAsyncConnection;

        #[derive(QueryableByName)]
        struct Canonical {
            #[diesel(sql_type = Integer)]
            id: i32,
            #[diesel(sql_type = Jsonb)]
            logical_identity: Value,
            #[diesel(sql_type = Timestamp)]
            created_at: NaiveDateTime,
        }
        let pool = integration_test_pool(1);
        with_transaction(&pool, async |connection| {
            connection.batch_execute("SAVEPOINT original_history_empty").await?;
            let canonical = sql_query("INSERT INTO public.collections(name,description,parent_collection_id)
                SELECT $1,'history empty proof',id FROM public.collections WHERE parent_collection_id IS NULL
                RETURNING id, logical_identity, created_at")
                .bind::<Text, _>(format!("history_empty_{}", Uuid::new_v4().simple()))
                .get_result::<Canonical>(connection).await?;
            let evidence: StorageIdentityEvidence = serde_json::from_value(canonical.logical_identity).unwrap();
            let original = evidence.subject().unwrap().record_identity().unwrap().resource();
            let requested = if changed { ResourceIdentity::generate() } else { original };
            let at = canonical.created_at.and_utc() + if before { -chrono::Duration::microseconds(1) } else { chrono::Duration::microseconds(1) };
            // Empty-coverage predicate test only. No payload is removed; actual
            // expiry publication and executor qualification remain separate.
            let result = require_unrestricted_history_absence(connection,"collection",requested,ResourceId::new(canonical.id).unwrap(),at).await;
            connection.batch_execute("ROLLBACK TO SAVEPOINT original_history_empty").await?;
            if empty { assert!(result.is_ok()); }
            else { assert_eq!(result.unwrap_err().kind(), StorageErrorKind::Unavailable); }
            Ok::<_, PostgresStorageError>(())
        }).await.unwrap();
    }

    #[test]
    fn reversed_history_intervals_are_classified_as_backend_corruption() {
        let valid_from = Utc::now();
        let result = project_history_metadata(
            StorageHistoryOperation::Update,
            valid_from,
            Some(valid_from - chrono::Duration::seconds(1)),
            HistoryRecordId::new(1).unwrap(),
            ResourceRevision::INITIAL,
        );
        let error = match result {
            Ok(_) => panic!("a reversed persisted history interval must be rejected"),
            Err(error) => error,
        };

        assert_eq!(error.kind(), StorageErrorKind::Backend);
    }
}
