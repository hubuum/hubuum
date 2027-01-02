//! Backend-neutral domain values shared by Hubuum's application and storage
//! adapters.
//!
//! Types in this crate own validation and invariants without depending on
//! Actix, Diesel, application configuration, or transport-facing errors.

mod authentication_interaction;
pub use authentication_interaction::*;

mod authentication_configuration;
pub use authentication_configuration::*;

mod external_authentication;
pub use external_authentication::*;
mod external_freshness;
pub use external_freshness::*;

mod event_delivery;
mod event_policy;
mod identifier;
mod identity;
mod json_digest;
mod json_patch;
mod json_schema;
mod json_value;
mod logical_identity;
mod maintenance;
mod operational_constraint;
mod password;
mod relation_label;
mod revision;
mod schema_evolution;
mod template_alias;
mod token;

pub use event_delivery::{EventDeliveryStatus, EventDeliveryStatusParseError};
pub use event_policy::{
    EVENT_DELIVERY_RETRY_BACKOFF_CONSTRAINT, EVENT_DELIVERY_TRANSPORT_TIMEOUT_CONSTRAINT,
    EventDeliverySettings, EventDeliverySettingsBuilder, EventFanoutSettings, EventPolicyError,
    EventRetentionSettings, MAX_EVENT_WORKER_BATCH_SIZE,
};
pub use identifier::{
    AuthorizationGrantId, ClassId, ClassRelationId, CollectionId, ComputedFieldDefinitionId,
    EventDeliveryId, EventSinkId, EventSubscriptionId, ExportTemplateId, GroupId, HistoryRecordId,
    IdentityScopeId, ImportTaskResultId, LegacyRecordId, ObjectId, ObjectRelationId,
    PositiveIdError, PrincipalId, RemoteTargetId, ResourceId, RestoreJobId, ServiceAccountId,
    TaskId, TokenId, UserId,
};
pub use identity::{
    EXTERNAL_MEMBERSHIP_SOURCE, IdentityScopeName, IdentityScopeNameError, LDAP_PROVIDER_KIND,
    LOCAL_IDENTITY_SCOPE, LOCAL_PROVIDER_KIND, MANUAL_MEMBERSHIP_SOURCE, PrincipalKind,
    PrincipalKindParseError,
};
pub use json_digest::canonical_json_sha256;
pub use json_patch::{
    BoundedJsonPatch, JsonPatchError, JsonPatchErrorKind, MAX_JSON_PATCH_BYTES,
    MAX_JSON_PATCH_OPERATIONS, MAX_JSON_PATCH_POINTER_DEPTH, MAX_JSON_PATCH_RESULT_NESTING_DEPTH,
    MAX_JSON_PATCH_WORK_BYTES,
};
pub use json_schema::{
    JsonSchemaError, JsonSchemaErrorKind, JsonSchemaLimits, JsonSchemaLimitsBuilder,
    JsonSchemaLimitsError, validate_json_schema, validate_json_schema_for_instances,
    validate_json_value,
};
pub use json_schema::{
    SchemaActualValue, SchemaDiagnosticInspection, SchemaDiagnosticOmission, SchemaDiagnostics,
    SchemaExpectedValue, SchemaIssue,
};
pub use json_schema::{SchemaFailure, SchemaImpactInspection};
pub use json_value::{
    MAX_STORAGE_JSON_NESTING_DEPTH, StorageJsonValidationError, validate_storage_json_value,
};
pub use maintenance::{MaintenanceState, MaintenanceStateParseError};
pub use operational_constraint::{
    ConstraintViolation, OperationalConstraint, OrderedConstraint, PairedConstraint,
    RequiredConstraint,
};
pub use password::{PasswordValidationError, PlaintextPassword};
pub use relation_label::{RelationLabel, RelationLabelError};
pub use revision::{ResourceRevision, ResourceRevisionError};
pub use schema_evolution::{CompiledSchema, SchemaDiagnostic, SchemaReference, SchemaRevision};
pub use template_alias::{TemplateAlias, TemplateAliasError, normalize_template_alias};
pub use token::{
    MAX_TOKEN_RESOURCE_SCOPES, MIN_TOKEN_RETENTION_PURGE_BATCH_SIZE, TOKEN_LIFETIME_CONSTRAINT,
    TokenIssuancePolicy, TokenLifetime, TokenPolicyError, TokenRetentionBatchSize,
    TokenRetentionCutoffs, TokenRetentionPeriod, TokenRetentionSettings,
    TokenRetentionSettingsBuilder,
};

mod task_kind;
pub use task_kind::TaskKind;

mod event_delivery_policy;
pub use event_delivery_policy::{EventDeliveryPolicy, EventDeliveryPurpose};

mod relation_limit;
pub use logical_identity::{
    IdentityParseError, IdentityReference, LegacyIdentityCohort, PrincipalIdentity,
    ResourceIdentity, TaskIdentity, UnresolvedIdentity, VersionIdentity,
};
pub use relation_limit::{ObjectRelationLimit, RelationLimitError};
