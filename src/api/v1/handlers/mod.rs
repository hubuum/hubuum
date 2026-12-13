pub(crate) mod archive_queries;
pub mod backups;
pub mod classes;
pub mod client_config;
pub mod collections;
pub mod computed_fields;
pub mod event_deliveries;
pub mod event_sinks;
pub mod event_subscriptions;
pub mod events;
pub mod export_templates;
pub mod exports;
pub mod groups;
pub mod history;
pub mod imports;
pub mod me;
mod output_download;
pub mod principals;
pub mod relations;
pub mod remote_targets;
pub mod restores;
pub mod runtime_config;
pub mod search;
pub mod service_accounts;
pub mod tasks;
pub mod users;

pub mod schema_evolution;

pub mod credential_approvals;

pub mod system_event_subscriptions;

pub mod collection_event_sinks;

pub mod query_usage;

pub mod auth;

pub(crate) mod schema_profiling;

pub mod history_lifecycle;
pub mod lifecycle_receipts;
pub mod security_candidates;

pub mod auth_interactions;
