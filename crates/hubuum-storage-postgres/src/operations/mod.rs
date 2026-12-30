//! PostgreSQL implementations of backend-neutral storage operations.

pub mod authentication;
pub mod authorization;
pub mod backup;
mod backup_artifacts;
pub mod bootstrap;
mod bounded_count;
pub mod catalog;
pub mod class;
pub mod collection;
pub(crate) mod computed_definition;
pub mod computed_fields;
pub mod computed_materialization;
pub mod computed_objects;
pub(crate) mod dynamic_sql;
pub mod event_audit;
pub mod event_delivery;
pub mod event_fanout;
pub mod event_observability;
pub mod event_record;
pub mod event_retention;
mod event_rows;
pub(crate) mod event_sink_access;
pub mod event_subscription;
pub mod export_template;
pub mod external_identity;
pub mod group;
pub mod history;
pub(crate) mod history_expiry_task;
pub mod identity_credentials;
pub mod identity_principals;
pub mod identity_scope;
pub(crate) mod import_execution;
pub mod import_workflow;
pub mod inventory;
#[doc(hidden)]
pub mod json_filter;
pub(crate) mod lifecycle_delivery;
pub mod maintenance;
pub mod meta;
pub mod metrics;
pub mod object;
pub mod object_aggregate;
pub mod principal;
pub mod probe;
pub mod query_usage;
pub(crate) mod query_usage_analysis;
pub(crate) mod related_filter;
pub mod relation;
pub mod relation_query;
pub mod remote_target;
pub mod restore_lifecycle;
pub mod runtime_settings;
pub mod schema_evolution;
pub mod service_account;
pub(crate) mod structured_search;
pub(crate) mod task_control;
mod task_discovery;
pub mod task_execution;
pub mod task_queue;
pub(crate) mod task_retention;
pub(crate) mod task_rows;
pub mod token;
pub mod token_retention;
mod token_scope;
pub mod unified_search;
pub mod upstream_authentication;
pub mod user;
mod user_row;
pub(crate) mod visibility;

pub mod credential_approval;

pub mod auth_interactions;
pub mod auth_sessions;

pub mod credential_activity;

pub mod security_candidates;

/// Sample the database wall clock after any preceding lock waits. Timestamps
/// in the operational tables are UTC without a timezone.
pub(crate) async fn database_now(
    connection: &mut crate::PostgresConnection,
) -> Result<chrono::NaiveDateTime, crate::PostgresStorageError> {
    use diesel::dsl::sql;
    use diesel::sql_types::Timestamp;
    use diesel_async::RunQueryDsl;

    Ok(
        diesel::select(sql::<Timestamp>("clock_timestamp() AT TIME ZONE 'UTC'"))
            .get_result(connection)
            .await?,
    )
}
