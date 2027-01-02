use hubuum_storage_core::{
    StorageBackupBudget, StorageBackupCaptureProgress, StorageBackupHistorySection,
    StorageBackupReplay, StorageBackupRow, StorageBackupStateSection,
};
use std::collections::HashSet;

use chrono::{DateTime, NaiveDateTime, SecondsFormat, Utc};
use diesel::QueryableByName;
#[cfg(feature = "scale-benchmark-support")]
use diesel::query_builder::SqlQuery;
#[cfg(feature = "scale-benchmark-support")]
use diesel::sql_types::Jsonb;
use diesel::sql_types::{Nullable, Text};
use diesel_async::RunQueryDsl;
#[cfg(feature = "scale-benchmark-support")]
use futures_util::TryStreamExt;
use serde_json::{Map, Value};

use crate::{PostgresConnection, PostgresRuntime, PostgresStorageError};

#[cfg(feature = "scale-benchmark-support")]
#[derive(QueryableByName)]
struct JsonRow {
    #[diesel(sql_type = Jsonb)]
    row: Value,
}

pub(crate) const fn state_table(section: StorageBackupStateSection) -> &'static str {
    match section {
        StorageBackupStateSection::IdentityScopes => "identity_scopes",
        StorageBackupStateSection::Groups => "groups",
        StorageBackupStateSection::Principals => "principals",
        StorageBackupStateSection::Users => "users",
        StorageBackupStateSection::ServiceAccounts => "service_accounts",
        StorageBackupStateSection::GroupMemberships => "group_memberships",
        StorageBackupStateSection::GroupMembershipSources => "group_membership_sources",
        StorageBackupStateSection::Collections => "collections",
        StorageBackupStateSection::CollectionAuthorization => "collection_authorization_state",
        StorageBackupStateSection::CollectionHierarchy => "collection_closure",
        StorageBackupStateSection::CollectionPermissionGrants => "permissions",
        StorageBackupStateSection::Classes => "hubuumclass",
        StorageBackupStateSection::ClassSchemaRevisions => "class_schema_revisions",
        StorageBackupStateSection::ClassSchemaState => "class_schema_state",
        StorageBackupStateSection::ObjectSchemaEvidence => "object_schema_evidence",
        StorageBackupStateSection::ComputedFieldDefinitions => "computed_field_definitions",
        StorageBackupStateSection::QueryUsageDeclarations => "query_usage_declarations",
        StorageBackupStateSection::ClassRelations => "hubuumclass_relation",
        StorageBackupStateSection::Objects => "hubuumobject",
        StorageBackupStateSection::ObjectRelations => "hubuumobject_relation",
        StorageBackupStateSection::ExportTemplates => "export_templates",
        StorageBackupStateSection::RemoteTargets => "remote_targets",
        StorageBackupStateSection::EventSinks => "event_sinks",
        StorageBackupStateSection::EventSinkCollectionGrants => "event_sink_collection_grants",
        StorageBackupStateSection::EventSubscriptions => "event_subscriptions",
    }
}

pub(crate) const fn history_table(section: StorageBackupHistorySection) -> &'static str {
    match section {
        StorageBackupHistorySection::CollectionHistory => "collections_history",
        StorageBackupHistorySection::ClassHistory => "hubuumclass_history",
        StorageBackupHistorySection::ClassSchemaHistory => "class_schema_history",
        StorageBackupHistorySection::ComputedFieldHistory => "computed_field_history",
        StorageBackupHistorySection::ClassRelationHistory => "hubuumclass_relation_history",
        StorageBackupHistorySection::ObjectHistory => "hubuumobject_history",
        StorageBackupHistorySection::ObjectRelationHistory => "hubuumobject_relation_history",
        StorageBackupHistorySection::ExportTemplateHistory => "export_templates_history",
        StorageBackupHistorySection::RemoteTargetHistory => "remote_targets_history",
        StorageBackupHistorySection::TerminalTasks => "tasks",
        StorageBackupHistorySection::ImportResults => "import_task_results",
        StorageBackupHistorySection::ExportArtifacts => "artifact_chunks",
        StorageBackupHistorySection::ExportOutputs => "export_task_outputs",
        StorageBackupHistorySection::RemoteCallResults => "remote_call_results",
        StorageBackupHistorySection::AuditEvents => "events",
        StorageBackupHistorySection::TerminalEventDeliveries => "event_deliveries",
    }
}

const HISTORY_FIELD_MAPPINGS: &[(&str, &str)] = &[
    ("op", "operation"),
    ("history_id", "history_entry_id"),
    ("actor_id", "actor_principal_id"),
    ("initiator_user_id", "initiator_principal_id"),
];

const CLASS_RELATION_FIELD_MAPPINGS: &[(&str, &str)] = &[
    ("from_hubuum_class_id", "from_class_id"),
    ("to_hubuum_class_id", "to_class_id"),
];

const OBJECT_FIELD_MAPPINGS: &[(&str, &str)] = &[("hubuum_class_id", "class_id")];

const OBJECT_RELATION_FIELD_MAPPINGS: &[(&str, &str)] = &[
    ("from_hubuum_object_id", "from_object_id"),
    ("to_hubuum_object_id", "to_object_id"),
];

const PERMISSION_FIELDS: &[&str] = &[
    "read_collection",
    "update_collection",
    "delete_collection",
    "delegate_collection",
    "create_class",
    "read_class",
    "update_class",
    "delete_class",
    "create_object",
    "read_object",
    "update_object",
    "delete_object",
    "create_class_relation",
    "read_class_relation",
    "update_class_relation",
    "delete_class_relation",
    "create_object_relation",
    "read_object_relation",
    "update_object_relation",
    "delete_object_relation",
    "read_template",
    "create_template",
    "update_template",
    "delete_template",
    "read_remote_target",
    "create_remote_target",
    "update_remote_target",
    "delete_remote_target",
    "execute_remote_target",
    "read_audit",
    "manage_event_subscription",
];

fn rename_fields(
    row: &mut Map<String, Value>,
    mappings: &[(&str, &str)],
    to_logical: bool,
) -> Result<(), PostgresStorageError> {
    for &(physical, logical) in mappings {
        let (source, target) = if to_logical {
            (physical, logical)
        } else {
            (logical, physical)
        };
        if let Some(value) = row.remove(source)
            && row.insert(target.to_string(), value).is_some()
        {
            let message = format!("Backup row contains both '{source}' and '{target}'");
            return Err(if to_logical {
                PostgresStorageError::database(message)
            } else {
                PostgresStorageError::invalid_input(message)
            });
        }
    }
    Ok(())
}

fn is_timestamp_field(field: &str) -> bool {
    field.ends_with("_at") || matches!(field, "issued" | "valid_from" | "valid_to")
}

fn logicalize_timestamps(row: &mut Map<String, Value>) -> Result<(), PostgresStorageError> {
    for (field, value) in row {
        if !is_timestamp_field(field) || value.is_null() {
            continue;
        }
        let timestamp = value.as_str().ok_or_else(|| {
            PostgresStorageError::database(format!(
                "Persisted timestamp field '{field}' is not a string"
            ))
        })?;
        let utc = DateTime::parse_from_rfc3339(timestamp)
            .map(|value| value.with_timezone(&Utc))
            .or_else(|_| {
                NaiveDateTime::parse_from_str(timestamp, "%Y-%m-%dT%H:%M:%S%.f")
                    .map(|value| value.and_utc())
            })
            .map_err(|error| {
                PostgresStorageError::database(format!(
                    "Persisted timestamp field '{field}' is invalid: {error}"
                ))
            })?;
        *value = Value::String(utc.to_rfc3339_opts(SecondsFormat::AutoSi, true));
    }
    Ok(())
}

fn physicalize_timestamps(
    row: &mut Map<String, Value>,
    timezone_aware: bool,
) -> Result<(), PostgresStorageError> {
    for (field, value) in row {
        if !is_timestamp_field(field) || value.is_null() {
            continue;
        }
        let timestamp = value.as_str().ok_or_else(|| {
            PostgresStorageError::invalid_input(format!(
                "Logical timestamp field '{field}' is not a string"
            ))
        })?;
        let utc = DateTime::parse_from_rfc3339(timestamp).map_err(|error| {
            PostgresStorageError::invalid_input(format!(
                "Logical timestamp field '{field}' must be RFC 3339 with an offset: {error}"
            ))
        })?;
        if timezone_aware || matches!(field.as_str(), "valid_from" | "valid_to") {
            *value = Value::String(
                utc.with_timezone(&Utc)
                    .to_rfc3339_opts(SecondsFormat::AutoSi, true),
            );
        } else {
            *value = Value::String(
                utc.with_timezone(&Utc)
                    .naive_utc()
                    .format("%Y-%m-%dT%H:%M:%S%.f")
                    .to_string(),
            );
        }
    }
    Ok(())
}

fn logicalize_permission_grant(row: &mut Map<String, Value>) -> Result<(), PostgresStorageError> {
    let mut permissions = Vec::new();
    for permission in PERMISSION_FIELDS {
        let field = format!("has_{permission}");
        match row.remove(&field) {
            Some(Value::Bool(true)) => permissions.push(Value::String((*permission).to_string())),
            Some(Value::Bool(false)) => {}
            Some(_) => {
                return Err(PostgresStorageError::database(format!(
                    "Persisted permission field '{field}' is not Boolean"
                )));
            }
            None => {
                return Err(PostgresStorageError::database(format!(
                    "Persisted permission row is missing '{field}'"
                )));
            }
        }
    }
    row.insert("permissions".to_string(), Value::Array(permissions));
    Ok(())
}

fn physicalize_permission_grant(row: &mut Map<String, Value>) -> Result<(), PostgresStorageError> {
    let permissions = row
        .remove("permissions")
        .and_then(|value| value.as_array().cloned())
        .ok_or_else(|| {
            PostgresStorageError::invalid_input(
                "Logical collection permission grant must contain a permissions array",
            )
        })?;
    for permission in PERMISSION_FIELDS {
        row.insert(format!("has_{permission}"), Value::Bool(false));
    }
    let mut seen = HashSet::new();
    for permission in permissions {
        let permission = permission.as_str().ok_or_else(|| {
            PostgresStorageError::invalid_input(
                "Logical collection permission names must be strings",
            )
        })?;
        if !PERMISSION_FIELDS.contains(&permission) {
            return Err(PostgresStorageError::invalid_input(format!(
                "Logical collection permission grant contains unknown permission '{permission}'"
            )));
        }
        if !seen.insert(permission.to_string()) {
            return Err(PostgresStorageError::invalid_input(format!(
                "Logical collection permission grant repeats permission '{permission}'"
            )));
        }
        row.insert(format!("has_{permission}"), Value::Bool(true));
    }
    Ok(())
}

fn reject_physical_fields(
    row: &Map<String, Value>,
    mappings: &[(&str, &str)],
) -> Result<(), PostgresStorageError> {
    if let Some((field, _)) = mappings.iter().find(|(field, _)| row.contains_key(*field)) {
        return Err(PostgresStorageError::invalid_input(format!(
            "Logical backup row contains adapter-private field '{field}'"
        )));
    }
    Ok(())
}

fn logicalize_history_operation(row: &mut Map<String, Value>) -> Result<(), PostgresStorageError> {
    let operation = row
        .get_mut("operation")
        .ok_or_else(|| PostgresStorageError::database("Persisted history row has no operation"))?;
    let logical = match operation.as_str() {
        Some("I") => "create",
        Some("U") => "update",
        Some("D") => "delete",
        _ => {
            return Err(PostgresStorageError::database(
                "Persisted history row has an invalid operation",
            ));
        }
    };
    *operation = Value::String(logical.to_string());
    Ok(())
}

fn physicalize_history_operation(row: &mut Map<String, Value>) -> Result<(), PostgresStorageError> {
    let operation = row.get_mut("operation").ok_or_else(|| {
        PostgresStorageError::invalid_input("Logical history row has no operation")
    })?;
    let physical = match operation.as_str() {
        Some("create") => "I",
        Some("update") => "U",
        Some("delete") => "D",
        _ => {
            return Err(PostgresStorageError::invalid_input(
                "Logical history operation must be 'create', 'update', or 'delete'",
            ));
        }
    };
    *operation = Value::String(physical.to_string());
    Ok(())
}

fn state_field_mappings(
    section: StorageBackupStateSection,
) -> &'static [(&'static str, &'static str)] {
    match section {
        StorageBackupStateSection::Groups => &[("groupname", "name")],
        StorageBackupStateSection::ComputedFieldDefinitions => {
            &[("owner_user_id", "owner_principal_id")]
        }
        StorageBackupStateSection::ClassRelations => CLASS_RELATION_FIELD_MAPPINGS,
        StorageBackupStateSection::Objects => OBJECT_FIELD_MAPPINGS,
        StorageBackupStateSection::ObjectRelations => OBJECT_RELATION_FIELD_MAPPINGS,
        _ => &[],
    }
}

fn history_field_mappings(
    section: StorageBackupHistorySection,
) -> &'static [(&'static str, &'static str)] {
    match section {
        StorageBackupHistorySection::ClassSchemaHistory => &[("actor_id", "actor_principal_id")],
        StorageBackupHistorySection::ComputedFieldHistory => &[("history_id", "history_entry_id")],
        StorageBackupHistorySection::ClassRelationHistory => CLASS_RELATION_FIELD_MAPPINGS,
        StorageBackupHistorySection::ObjectHistory => OBJECT_FIELD_MAPPINGS,
        StorageBackupHistorySection::ObjectRelationHistory => OBJECT_RELATION_FIELD_MAPPINGS,
        StorageBackupHistorySection::AuditEvents => &[
            ("actor_user_id", "actor_principal_id"),
            ("initiator_user_id", "initiator_principal_id"),
        ],
        StorageBackupHistorySection::TerminalTasks => &[
            ("initiator_user_id", "initiator_principal_id"),
            ("detail_expires_at", "details_expires_at"),
        ],
        _ => &[],
    }
}

fn history_private_fields(section: StorageBackupHistorySection) -> &'static [&'static str] {
    match section {
        StorageBackupHistorySection::TerminalTasks => &[
            "idempotency_key",
            "submitted_token_id",
            "lease_token",
            "lease_expires_at",
            "receipt_generation",
            "receipt_incarnation",
            "receipt_created_revision",
            "receipt_protection_deadline",
            "receipt_checkpoint",
            "receipt_legacy",
            "admission_event",
            "details_purge_pending",
            "task_checkpoint",
            "wait_token",
            "archive_wait_started_at",
        ],
        StorageBackupHistorySection::AuditEvents => &["fanout_locked_until", "fanout_claim_token"],
        StorageBackupHistorySection::ImportResults => &["execution_index", "execution_claim_token"],
        StorageBackupHistorySection::TerminalEventDeliveries => &["locked_until", "claim_token"],
        _ => &[],
    }
}

pub(crate) fn state_row_to_logical(
    section: StorageBackupStateSection,
    row: &mut Value,
) -> Result<(), PostgresStorageError> {
    let row = row.as_object_mut().ok_or_else(|| {
        PostgresStorageError::database("PostgreSQL backup row is not a JSON object")
    })?;
    rename_fields(row, state_field_mappings(section), true)?;
    if section == StorageBackupStateSection::Users {
        row.remove("password");
    }
    if section == StorageBackupStateSection::CollectionPermissionGrants {
        logicalize_permission_grant(row)?;
    }
    logicalize_timestamps(row)?;
    Ok(())
}

pub(crate) fn history_row_to_logical(
    section: StorageBackupHistorySection,
    row: &mut Value,
) -> Result<(), PostgresStorageError> {
    let row = row.as_object_mut().ok_or_else(|| {
        PostgresStorageError::database("PostgreSQL backup history row is not a JSON object")
    })?;
    for field in history_private_fields(section) {
        row.remove(*field);
    }
    if matches!(
        section,
        StorageBackupHistorySection::CollectionHistory
            | StorageBackupHistorySection::ClassHistory
            | StorageBackupHistorySection::ClassRelationHistory
            | StorageBackupHistorySection::ObjectHistory
            | StorageBackupHistorySection::ObjectRelationHistory
            | StorageBackupHistorySection::ExportTemplateHistory
            | StorageBackupHistorySection::RemoteTargetHistory
    ) {
        rename_fields(row, HISTORY_FIELD_MAPPINGS, true)?;
        logicalize_history_operation(row)?;
    }
    rename_fields(row, history_field_mappings(section), true)
        .and_then(|()| logicalize_timestamps(row))
}

pub(crate) fn state_row_to_postgres(
    section: StorageBackupStateSection,
    mut row: Value,
) -> Result<Value, PostgresStorageError> {
    let object = row.as_object_mut().ok_or_else(|| {
        PostgresStorageError::invalid_input("Logical backup state row is not a JSON object")
    })?;
    if section == StorageBackupStateSection::IdentityScopes {
        object.remove("identity_namespace");
    }
    reject_physical_fields(object, state_field_mappings(section))?;
    if section == StorageBackupStateSection::Users && object.contains_key("password") {
        return Err(PostgresStorageError::invalid_input(
            "Logical user backup rows must not contain password storage fields",
        ));
    }
    if section == StorageBackupStateSection::CollectionPermissionGrants
        && object.keys().any(|field| field.starts_with("has_"))
    {
        return Err(PostgresStorageError::invalid_input(
            "Logical permission rows must use the permissions array",
        ));
    }
    rename_fields(object, state_field_mappings(section), false)?;
    if section == StorageBackupStateSection::CollectionPermissionGrants {
        physicalize_permission_grant(object)?;
    }
    physicalize_timestamps(
        object,
        matches!(
            section,
            StorageBackupStateSection::ClassSchemaRevisions
                | StorageBackupStateSection::ClassSchemaState
                | StorageBackupStateSection::QueryUsageDeclarations
                | StorageBackupStateSection::ObjectSchemaEvidence
        ),
    )?;
    Ok(row)
}

pub(crate) fn history_row_to_postgres(
    section: StorageBackupHistorySection,
    row: Value,
) -> Result<Value, PostgresStorageError> {
    let mut row = StorageBackupRow::try_from_value(row).map_err(|_| {
        PostgresStorageError::invalid_input("Logical backup history row is not a JSON object")
    })?;
    row.normalize_legacy_history(section);
    let mut row = row.into_value();
    let object = row
        .as_object_mut()
        .expect("validated backup row is an object");
    if let Some(field) = history_private_fields(section)
        .iter()
        .find(|field| object.contains_key(**field))
    {
        return Err(PostgresStorageError::invalid_input(format!(
            "Logical backup history row contains adapter-private field '{field}'"
        )));
    }
    if section == StorageBackupHistorySection::TerminalTasks {
        // Replay projects every physical column, so omitted fields do not use
        // database defaults. A terminal backup restores neither pending receipt
        // activation nor purge acknowledgement; retained control is reapplied
        // separately before exposure, including when receipts are enabled.
        object.insert("receipt_legacy".to_string(), Value::Bool(false));
        object.insert("details_purge_pending".to_string(), Value::Bool(false));
        object
            .entry("recovery_unavailable".to_string())
            .or_insert(Value::Bool(false));
    }
    if matches!(
        section,
        StorageBackupHistorySection::CollectionHistory
            | StorageBackupHistorySection::ClassHistory
            | StorageBackupHistorySection::ClassRelationHistory
            | StorageBackupHistorySection::ObjectHistory
            | StorageBackupHistorySection::ObjectRelationHistory
            | StorageBackupHistorySection::ExportTemplateHistory
            | StorageBackupHistorySection::RemoteTargetHistory
    ) {
        reject_physical_fields(object, HISTORY_FIELD_MAPPINGS)?;
        physicalize_history_operation(object)?;
        rename_fields(object, HISTORY_FIELD_MAPPINGS, false)?;
    }
    reject_physical_fields(object, history_field_mappings(section))?;
    rename_fields(object, history_field_mappings(section), false)?;
    physicalize_timestamps(
        object,
        section == StorageBackupHistorySection::ClassSchemaHistory,
    )?;
    Ok(row)
}

fn validate_snapshot_table(table: &str) -> Result<(), PostgresStorageError> {
    let known_table = StorageBackupStateSection::ALL
        .iter()
        .copied()
        .map(state_table)
        .chain(
            StorageBackupHistorySection::ALL
                .iter()
                .copied()
                .map(history_table),
        )
        .any(|known| known == table);
    if !known_table {
        return Err(PostgresStorageError::database(
            "Refused an unknown backup snapshot table",
        ));
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum SnapshotFilter {
    All,
    TerminalTasks,
    TerminalTaskResults,
    HistoryEvents,
    TerminalDeliveries,
}

const TERMINAL_STATUSES: &str = "('succeeded', 'partially_succeeded', 'failed', 'cancelled')";

/// Both output metadata and portable bytes use the same snapshot_row alias and predicate.
pub(super) fn retained_export_output_sql() -> String {
    format!(
        "public.hubuum_task_outputs_visible(snapshot_row.task_id) AND EXISTS \
        (SELECT 1 FROM tasks t WHERE t.id = snapshot_row.task_id AND t.status IN {TERMINAL_STATUSES})"
    )
}

impl SnapshotFilter {
    fn sql(self, table: &str) -> Result<Option<String>, PostgresStorageError> {
        let predicate = match (self, table) {
            (Self::All, _) => {
                let family = match table {
                    "collections_history" => "collection",
                    "hubuumclass_history" => "class",
                    "hubuumobject_history" => "object",
                    "hubuumclass_relation_history" => "class_relation",
                    "hubuumobject_relation_history" => "object_relation",
                    "export_templates_history" => "export_template",
                    "remote_targets_history" => "remote_target",
                    "computed_field_history" => "computed_definitions",
                    "class_schema_history" => "class_schema",
                    _ => return Ok(None),
                };
                format!(
                    "public.hubuum_history_version_visible('{family}',snapshot_row.logical_identity)"
                )
            }
            (Self::TerminalTasks, "tasks") => {
                format!("status IN {TERMINAL_STATUSES} AND public.hubuum_task_details_visible(id)")
            }
            (Self::TerminalTaskResults, "export_task_outputs") => retained_export_output_sql(),
            (Self::TerminalTaskResults, "import_task_results" | "remote_call_results") => format!(
                "EXISTS (SELECT 1 FROM tasks t WHERE t.id = snapshot_row.task_id AND public.hubuum_task_details_visible(t.id) AND t.status IN {TERMINAL_STATUSES} OFFSET 0)"
            ),
            (Self::HistoryEvents, "events") => retained_event_sql("snapshot_row"),
            (Self::TerminalDeliveries, "event_deliveries") => format!(
                "snapshot_row.status IN ('succeeded', 'dead') AND EXISTS \
                 (SELECT 1 FROM events e WHERE e.id=snapshot_row.event_id AND ({}) OFFSET 0)",
                retained_event_sql("e")
            ),
            _ => {
                return Err(PostgresStorageError::database(
                    "Refused an invalid backup snapshot filter/table combination",
                ));
            }
        };
        Ok(Some(predicate))
    }
}

// The alias comes only from the two static event paths above. A historical event
// can outlive its task or refer to an earlier incarnation of the same numeric ID.
fn retained_event_sql(event: &str) -> String {
    format!(
        "{event}.entity_type <> 'task' OR NOT EXISTS \
        (SELECT 1 FROM tasks t WHERE t.id={event}.entity_id \
         AND t.logical_identity #>> '{{subject,identity,identity}}'={event}.logical_identity #>> '{{references,/entity_id,reference,identity}}' \
         AND t.status NOT IN {TERMINAL_STATUSES} OFFSET 0)"
    )
}

#[cfg(feature = "scale-benchmark-support")]
fn json_rows_query(table: &str, filter: SnapshotFilter) -> Result<SqlQuery, PostgresStorageError> {
    validate_snapshot_table(table)?;
    // The only formatted components are a table identifier from the closed
    // list above and a predicate selected from fixed internal variants.
    let predicate = filter
        .sql(table)?
        .map(|value| format!(" WHERE {value}"))
        .unwrap_or_default();
    let query = format!(
        "SELECT to_jsonb(snapshot_row) AS row FROM {table} snapshot_row{predicate} \
         ORDER BY {}",
        snapshot_key(table)?
    );
    Ok(diesel::sql_query(query))
}

// Cursor results are text truncated on the server before transport/deserialization.
// PostgreSQL may materialize one source row, never an entire table or JSON array.
#[derive(QueryableByName)]
struct CaptureRow {
    #[diesel(sql_type = Nullable<Text>)]
    row: Option<String>,
}

fn snapshot_key(table: &str) -> Result<&'static str, PostgresStorageError> {
    validate_snapshot_table(table)?;
    Ok(match table {
        "group_memberships" => "principal_id, group_id",
        "artifact_chunks" => "artifact_id, ordinal",
        "event_sink_collection_grants" => "sink_id, collection_id",
        "group_membership_sources" => "principal_id, group_id, source, source_scope_id, source_key",
        "collection_authorization_state" => "collection_id",
        "collection_closure" => "ancestor_collection_id, descendant_collection_id",
        "class_schema_revisions" => "class_id, revision",
        "class_schema_state" => "class_id",
        "object_schema_evidence" => "object_id",
        "collections_history"
        | "hubuumclass_history"
        | "hubuumclass_relation_history"
        | "hubuumobject_history"
        | "hubuumobject_relation_history"
        | "export_templates_history"
        | "remote_targets_history"
        | "computed_field_history" => "history_id",
        _ => "id",
    })
}

async fn stream_capture_rows(
    conn: &mut PostgresConnection,
    table: &str,
    filter: SnapshotFilter,
    progress: &mut StorageBackupCaptureProgress,
    logicalize: impl Fn(&mut Value) -> Result<(), PostgresStorageError>,
    mut retain: impl FnMut(StorageBackupRow) -> Result<(), PostgresStorageError>,
) -> Result<(), PostgresStorageError> {
    let started = std::time::Instant::now();
    let scanned_before = progress.scanned_rows();
    let bytes_before = progress.retained_bytes();
    let key = snapshot_key(table)?;
    let predicate = filter.sql(table)?.unwrap_or_else(|| "TRUE".into());
    let projection = if table == "identity_scopes" {
        "to_jsonb(snapshot_row) || COALESCE((SELECT jsonb_build_object('identity_namespace', b.namespace) FROM authentication_provider_bindings b WHERE b.name=snapshot_row.name AND b.kind=snapshot_row.provider_kind AND b.kind IN ('oidc','oauth')), '{}'::jsonb)"
    } else {
        "to_jsonb(snapshot_row)"
    };
    // Evaluate eligibility per source row so excluded rows also consume work.
    // A NO SCROLL, WITHOUT HOLD cursor cannot materialize a held snapshot.
    let max_chars = progress
        .max_bytes()
        .min(4 * 1024 * 1024)
        .saturating_add(1)
        .min(i32::MAX as usize);
    diesel::sql_query(format!(
        "DECLARE hubuum_backup_rows NO SCROLL CURSOR WITHOUT HOLD FOR \
         SELECT CASE WHEN {predicate} THEN left(({projection})::text, {max_chars}) \
         ELSE NULL END AS row FROM {table} snapshot_row ORDER BY {key}"
    ))
    .execute(conn)
    .await?;
    loop {
        crate::runtime::task_execution_checkpoint()?;
        // FETCH 1 prevents the driver/server from running an unbounded SELECT
        // ahead of the consumer when a small byte budget is exhausted.
        let rows = diesel::sql_query("FETCH FORWARD 1 FROM hubuum_backup_rows")
            .load::<CaptureRow>(conn)
            .await?;
        let Some(captured) = rows.into_iter().next() else {
            break;
        };
        progress.scan_row().map_err(PostgresStorageError::from)?;
        let Some(text) = captured.row else {
            continue;
        };
        if text.len() > progress.max_bytes().min(4 * 1024 * 1024) {
            return Err(PostgresStorageError::from(
                progress.limit_error("source row byte"),
            ));
        }
        let mut value = serde_json::from_str(&text).map_err(|error| {
            PostgresStorageError::database(format!("Invalid backup source row: {error}"))
        })?;
        drop(text);
        logicalize(&mut value)?;
        let row = crate::validate_persisted("backup row", StorageBackupRow::try_from_value(value))?;
        progress
            .retain_row(&row)
            .map_err(PostgresStorageError::from)?;
        retain(row)?;
    }
    diesel::sql_query("CLOSE hubuum_backup_rows")
        .execute(conn)
        .await?;
    let scanned_rows = progress.scanned_rows() - scanned_before;
    tracing::debug!(
        table,
        scanned_rows,
        // One final empty fetch detects the end of this section.
        cursor_fetches = scanned_rows + 1,
        retained_bytes = progress.retained_bytes() - bytes_before,
        elapsed_us = started.elapsed().as_micros(),
        "Captured backup section"
    );
    Ok(())
}

/// A strict lower bound: omit document framing and operational sections, and
/// count compact logical rows that must occur in any history-inclusive backup.
/// Stop above the benchmark's ceiling without retaining the whole snapshot.
#[cfg(feature = "scale-benchmark-support")]
pub(crate) async fn backup_size_lower_bound(
    conn: &mut PostgresConnection,
    ceiling_bytes: u64,
) -> Result<u64, PostgresStorageError> {
    use StorageBackupHistorySection as History;
    use StorageBackupStateSection as State;

    let mut bytes = 0_u64;
    for (state, history) in [
        (State::Collections, History::CollectionHistory),
        (State::Classes, History::ClassHistory),
        (State::ClassRelations, History::ClassRelationHistory),
        (State::Objects, History::ObjectHistory),
        (State::ObjectRelations, History::ObjectRelationHistory),
        (State::ExportTemplates, History::ExportTemplateHistory),
        (State::RemoteTargets, History::RemoteTargetHistory),
    ] {
        for is_history in [false, true] {
            let table = if is_history {
                history_table(history)
            } else {
                state_table(state)
            };
            let query = json_rows_query(table, SnapshotFilter::All)?;
            let rows = query.load_stream::<JsonRow>(conn).await?;
            futures_util::pin_mut!(rows);
            while let Some(JsonRow { mut row }) = rows.try_next().await? {
                if is_history {
                    history_row_to_logical(history, &mut row)?;
                } else {
                    state_row_to_logical(state, &mut row)?;
                }
                let size = serde_json::to_vec(&row)
                    .map_err(|error| {
                        PostgresStorageError::database(format!(
                            "Backup size preflight failed: {error}"
                        ))
                    })?
                    .len() as u64;
                bytes = bytes.checked_add(size).ok_or_else(|| {
                    PostgresStorageError::database("Backup size preflight overflowed")
                })?;
                if bytes > ceiling_bytes {
                    return Ok(bytes);
                }
            }
        }
    }
    Ok(bytes)
}

pub async fn capture_backup_replay(
    runtime: &PostgresRuntime,
    include_history: bool,
    budget: StorageBackupBudget,
) -> Result<StorageBackupReplay, PostgresStorageError> {
    runtime
        .with_read_only_snapshot(async |connection| {
            capture_on_connection(connection, include_history, budget, runtime.schema_limits())
                .await
        })
        .await
}

pub(super) async fn capture_on_connection(
    conn: &mut PostgresConnection,
    include_history: bool,
    budget: StorageBackupBudget,
    schema_limits: hubuum_domain::JsonSchemaLimits,
) -> Result<StorageBackupReplay, PostgresStorageError> {
    use hubuum_storage_core::StorageBackupReplayBuilder;
    diesel::sql_query("SET LOCAL enable_sort = off")
        .execute(conn)
        .await?;
    let mut builder = StorageBackupReplayBuilder::new(budget, schema_limits, include_history)?;
    let mut progress = StorageBackupCaptureProgress::new(budget);
    for &section in StorageBackupStateSection::ALL {
        builder.begin_state(section)?;
        stream_capture_rows(
            conn,
            state_table(section),
            SnapshotFilter::All,
            &mut progress,
            |row| state_row_to_logical(section, row),
            |row| builder.push(row).map_err(Into::into),
        )
        .await?;
    }
    if include_history {
        for &section in StorageBackupHistorySection::ALL {
            builder.begin_history(section)?;
            if section == StorageBackupHistorySection::ExportArtifacts {
                super::backup_artifacts::capture(conn, &mut builder, &mut progress).await?;
                continue;
            }
            let filter = match section {
                StorageBackupHistorySection::TerminalTasks => SnapshotFilter::TerminalTasks,
                StorageBackupHistorySection::ImportResults
                | StorageBackupHistorySection::ExportOutputs
                | StorageBackupHistorySection::RemoteCallResults => {
                    SnapshotFilter::TerminalTaskResults
                }
                StorageBackupHistorySection::AuditEvents => SnapshotFilter::HistoryEvents,
                StorageBackupHistorySection::TerminalEventDeliveries => {
                    SnapshotFilter::TerminalDeliveries
                }
                _ => SnapshotFilter::All,
            };
            stream_capture_rows(
                conn,
                history_table(section),
                filter,
                &mut progress,
                |row| {
                    if section == StorageBackupHistorySection::AuditEvents
                        && let Some(object) = row.as_object_mut()
                        && object.get("dispatched_at").is_none_or(Value::is_null)
                    {
                        object.insert(
                            "dispatched_at".into(),
                            object.get("occurred_at").cloned().unwrap_or(Value::Null),
                        );
                    }
                    history_row_to_logical(section, row)
                },
                |row| builder.push(row).map_err(Into::into),
            )
            .await?;
        }
    }
    builder.finish().map_err(Into::into)
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use serde_json::{Map, Value, json};

    use super::{
        PERMISSION_FIELDS, SnapshotFilter, history_row_to_logical, history_row_to_postgres,
        state_row_to_logical, state_row_to_postgres, validate_snapshot_table,
    };
    #[cfg(feature = "integration-test-support")]
    use hubuum_storage_core::{StorageBackupBudget, StorageBackupCaptureProgress};
    use hubuum_storage_core::{StorageBackupHistorySection, StorageBackupStateSection};

    #[rstest]
    #[case::revision(StorageBackupStateSection::ClassSchemaRevisions, "created_at")]
    #[case::activation(StorageBackupStateSection::ClassSchemaRevisions, "activated_at")]
    #[case::evidence(StorageBackupStateSection::ObjectSchemaEvidence, "validated_at")]
    fn schema_restore_preserves_explicit_timestamp_offsets(
        #[case] section: StorageBackupStateSection,
        #[case] field: &str,
    ) {
        let restored =
            state_row_to_postgres(section, json!({field: "2026-09-11T14:34:56.123456+02:00"}))
                .unwrap();
        assert_eq!(restored[field], json!("2026-09-11T12:34:56.123456Z"));
    }

    #[test]
    fn schema_history_restore_preserves_occurrence_offset() {
        let restored = history_row_to_postgres(
            StorageBackupHistorySection::ClassSchemaHistory,
            json!({"occurred_at": "2026-09-11T14:34:56.123456+02:00"}),
        )
        .unwrap();
        assert_eq!(
            restored["occurred_at"],
            json!("2026-09-11T12:34:56.123456Z")
        );
    }

    #[cfg(feature = "integration-test-support")]
    #[rstest]
    #[case::audit("events", SnapshotFilter::HistoryEvents)]
    #[case::delivery("event_deliveries", SnapshotFilter::TerminalDeliveries)]
    #[tokio::test]
    async fn waiting_task_events_are_excluded_from_terminal_history(
        #[case] table: &str,
        #[case] filter: SnapshotFilter,
    ) {
        use crate::test_support::integration_test_pool;
        use crate::with_transaction;
        use diesel_async::SimpleAsyncConnection;

        with_transaction(&integration_test_pool(1), async |conn| -> Result<(), crate::PostgresStorageError> {
            conn.batch_execute(r#"
                CREATE TEMP TABLE tasks(id int, logical_identity jsonb, status text) ON COMMIT DROP;
                CREATE TEMP TABLE events(id int, entity_type text, entity_id int, logical_identity jsonb) ON COMMIT DROP;
                CREATE TEMP TABLE event_deliveries(id int, event_id int, status text) ON COMMIT DROP;
                INSERT INTO tasks VALUES (1,'{"subject":{"identity":{"identity":"first"}}}','waiting'),
                                         (2,'{"subject":{"identity":{"identity":"second"}}}','succeeded');
                INSERT INTO events SELECT id,'task',id,jsonb_build_object('references',jsonb_build_object('/entity_id',
                    jsonb_build_object('reference',logical_identity #> '{subject,identity}'))) FROM tasks;
                INSERT INTO event_deliveries SELECT id,id,'succeeded' FROM events;
            "#).await?;
            let mut progress = StorageBackupCaptureProgress::new(StorageBackupBudget::new(65536, 10).unwrap());
            let mut retained = Vec::new();
            super::stream_capture_rows(conn, table, filter, &mut progress, |_| Ok(()), |row| {
                retained.push(row.get("id").unwrap().as_i64().unwrap());
                Ok(())
            }).await?;
            assert_eq!(retained, [2]);
            Ok(())
        }).await.unwrap();
    }

    #[cfg(feature = "integration-test-support")]
    #[tokio::test]
    async fn backup_rows_can_exceed_one_postgres_json_array() {
        use crate::test_support::integration_test_pool;
        use crate::with_transaction;
        use diesel_async::SimpleAsyncConnection;

        let pool = integration_test_pool(1);
        with_transaction(
            &pool,
            async |connection| -> Result<(), crate::PostgresStorageError> {
                // Payload bytes alone exceed PostgreSQL's 268,435,455-byte
                // JSON-array element limit. Each individual row stays small.
                connection
                    .batch_execute(
                        "CREATE TEMP TABLE hubuumobject (id integer, data jsonb) ON COMMIT DROP;
                     INSERT INTO hubuumobject
                     SELECT n, to_jsonb(repeat('x', 65536)) FROM generate_series(1, 4096) n",
                    )
                    .await?;
                let mut progress = StorageBackupCaptureProgress::new(
                    StorageBackupBudget::new(512 * 1024 * 1024, 5000).unwrap(),
                );
                let mut row_count = 0;
                let mut payload_bytes = 0;
                super::stream_capture_rows(
                    connection,
                    "hubuumobject",
                    SnapshotFilter::All,
                    &mut progress,
                    |_| Ok(()),
                    |row| {
                        row_count += 1;
                        payload_bytes += row
                            .get("data")
                            .unwrap()
                            .as_str()
                            .expect("text payload")
                            .len();
                        Ok(())
                    },
                )
                .await?;
                assert_eq!((row_count, payload_bytes), (4096, 4096 * 65536));
                Ok(())
            },
        )
        .await
        .expect("backup rows beyond one JSON array");
    }

    #[rstest]
    #[case::known("collections", true)]
    #[case::private_mapping("hubuumclass", true)]
    #[case::injected("collections; DROP TABLE users", false)]
    fn snapshot_tables_use_a_closed_allowlist(#[case] table: &str, #[case] accepted: bool) {
        assert_eq!(validate_snapshot_table(table).is_ok(), accepted);
    }

    #[rstest]
    #[case::all_collections(SnapshotFilter::All, "collections", true)]
    #[case::task_filter_on_collection(SnapshotFilter::TerminalTasks, "collections", false)]
    fn snapshot_filters_are_validated_for_their_table(
        #[case] filter: SnapshotFilter,
        #[case] table: &str,
        #[case] accepted: bool,
    ) {
        assert_eq!(filter.sql(table).is_ok(), accepted);
    }

    #[test]
    fn class_relation_rows_use_domain_field_names() {
        let physical = json!({
            "id": 3,
            "from_hubuum_class_id": 4,
            "to_hubuum_class_id": 5
        });
        let mut logical = physical.clone();

        state_row_to_logical(StorageBackupStateSection::ClassRelations, &mut logical).unwrap();

        assert_eq!(logical.get("from_class_id"), Some(&json!(4)));
        assert_eq!(logical.get("to_class_id"), Some(&json!(5)));
        assert_eq!(
            state_row_to_postgres(StorageBackupStateSection::ClassRelations, logical).unwrap(),
            physical
        );
    }

    #[test]
    fn permission_rows_use_a_semantic_permission_list() {
        let mut object = Map::from_iter([
            ("id".to_string(), json!(3)),
            ("collection_id".to_string(), json!(4)),
            ("group_id".to_string(), json!(5)),
        ]);
        for permission in PERMISSION_FIELDS {
            object.insert(
                format!("has_{permission}"),
                Value::Bool(*permission == "read_collection"),
            );
        }
        let physical = Value::Object(object);
        let mut logical = physical.clone();

        state_row_to_logical(
            StorageBackupStateSection::CollectionPermissionGrants,
            &mut logical,
        )
        .unwrap();

        assert_eq!(
            logical.get("permissions"),
            Some(&json!(["read_collection"]))
        );
        assert!(
            logical
                .as_object()
                .unwrap()
                .keys()
                .all(|field| !field.starts_with("has_"))
        );
        assert_eq!(
            state_row_to_postgres(
                StorageBackupStateSection::CollectionPermissionGrants,
                logical,
            )
            .unwrap(),
            physical
        );
    }

    #[test]
    fn history_rows_use_principal_and_operation_names() {
        let physical = json!({
            "op": "U",
            "history_id": 9,
            "actor_id": 7,
            "initiator_user_id": 8
        });
        let mut logical = physical.clone();

        history_row_to_logical(StorageBackupHistorySection::ClassHistory, &mut logical).unwrap();

        assert_eq!(logical.get("operation"), Some(&json!("update")));
        assert_eq!(logical.get("history_entry_id"), Some(&json!(9)));
        assert_eq!(logical.get("actor_principal_id"), Some(&json!(7)));
        assert_eq!(logical.get("initiator_principal_id"), Some(&json!(8)));
        assert_eq!(
            history_row_to_postgres(StorageBackupHistorySection::ClassHistory, logical).unwrap(),
            physical
        );
    }

    #[test]
    fn restore_rejects_adapter_private_fields() {
        let error = state_row_to_postgres(
            StorageBackupStateSection::Users,
            json!({"id": 4, "password": "postgres-hash"}),
        )
        .unwrap_err();

        assert_eq!(
            error.kind(),
            hubuum_storage_core::StorageErrorKind::InvalidInput
        );
    }

    #[test]
    fn restore_rejects_duplicate_permissions() {
        let error = state_row_to_postgres(
            StorageBackupStateSection::CollectionPermissionGrants,
            json!({"permissions": ["read_collection", "read_collection"]}),
        )
        .unwrap_err();

        assert_eq!(
            error.kind(),
            hubuum_storage_core::StorageErrorKind::InvalidInput
        );
    }

    #[test]
    fn user_rows_omit_password_storage_fields() {
        let mut row = json!({"id": 4, "password": null});

        state_row_to_logical(StorageBackupStateSection::Users, &mut row).unwrap();

        assert!(row.get("password").is_none());
    }

    #[test]
    fn import_history_omits_execution_capabilities() {
        let mut row = json!({"task_id": 4, "outcome": "succeeded", "execution_index": 0,
            "execution_claim_token": "00000000-0000-0000-0000-000000000001"});
        history_row_to_logical(StorageBackupHistorySection::ImportResults, &mut row).unwrap();
        assert_eq!(row, json!({"task_id": 4, "outcome": "succeeded"}));
    }

    #[test]
    fn terminal_task_backup_matches_the_row_before_archive_waits_were_added() {
        let original = json!({"id": 4, "kind": "export", "status": "succeeded"});
        let mut stored = original.clone();
        stored["archive_wait_started_at"] = Value::Null;
        history_row_to_logical(StorageBackupHistorySection::TerminalTasks, &mut stored).unwrap();
        assert_eq!(stored, original);
    }

    #[test]
    fn restore_rejects_an_active_archive_wait_clock_in_terminal_history() {
        let task = json!({"id": 4, "kind": "archive_query", "status": "succeeded",
            "archive_wait_started_at": "2026-12-02T00:00:00Z"});
        let error =
            history_row_to_postgres(StorageBackupHistorySection::TerminalTasks, task).unwrap_err();
        assert_eq!(
            error.kind(),
            hubuum_storage_core::StorageErrorKind::InvalidInput
        );
    }

    #[rstest]
    #[case("execution_claim_token")]
    #[case("execution_index")]
    fn restore_rejects_import_execution_capabilities(#[case] field: &str) {
        let result = history_row_to_postgres(
            StorageBackupHistorySection::ImportResults,
            json!({"task_id": 4, field: "injected"}),
        );
        assert!(result.is_err(), "backups cannot recreate worker authority");
    }

    #[test]
    fn logical_rows_use_explicit_utc_timestamps() {
        let physical = json!({"id": 4, "created_at": "2026-08-21T12:34:56.123456"});
        let mut logical = physical.clone();

        state_row_to_logical(StorageBackupStateSection::Collections, &mut logical).unwrap();

        assert_eq!(
            logical.get("created_at"),
            Some(&json!("2026-08-21T12:34:56.123456Z"))
        );
        assert_eq!(
            state_row_to_postgres(StorageBackupStateSection::Collections, logical).unwrap(),
            physical
        );
    }

    #[rstest]
    #[case::whitespace("legacy correlation")]
    #[case::overlong(&"x".repeat(129))]
    fn restore_normalizes_legacy_invalid_event_correlation_ids(#[case] correlation_id: &str) {
        let restored = history_row_to_postgres(
            StorageBackupHistorySection::AuditEvents,
            json!({"correlation_id": correlation_id}),
        )
        .unwrap();

        assert_eq!(restored.get("correlation_id"), Some(&Value::Null));
    }
}

#[cfg(all(test, feature = "integration-test-support"))]
mod capture_tests;
