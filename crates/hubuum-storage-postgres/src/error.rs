use std::fmt;

use diesel::result::{DatabaseErrorKind, Error as DieselError};
use diesel_async::pooled_connection::bb8::RunError as PoolError;
use hubuum_domain::{JsonSchemaError, JsonSchemaErrorKind, PositiveIdError, ResourceRevision};
use hubuum_events_core::{AuditDocumentError, EventIdentifierError};
use hubuum_storage_core::{
    ApiRequestRejection, HistoryArchiveBudgetEvidence, HistoryObjectPopulationGap,
    HistoryPolicyReviewConflict, StorageCandidatePage, StorageCandidatePageLimit, StorageError,
    StorageErrorKind, StoragePage, StorageValidationError, TaskCapacityRejection,
};
use hubuum_task_core::TaskStopReason;
use tracing::{debug, error};

const OBJECT_RELATION_CARDINALITY_CONSTRAINT: &str = "hubuumobject_relation_cardinality";
const PRINCIPAL_SETTINGS_OBJECT_CONSTRAINT: &str = "principals_settings_object";

/// Failure classified by the PostgreSQL adapter before crossing the storage
/// contract.
///
/// Diesel, pool, and PostgreSQL implementation errors are translated into
/// this type inside the adapter. Consumers receive only [`StorageError`].
#[derive(Debug)]
pub struct PostgresStorageError {
    kind: StorageErrorKind,
    serialization_failure: bool,
    message: String,
    current_revision: Option<ResourceRevision>,
    task_capacity: Option<TaskCapacityRejection>,
    api_request: Option<ApiRequestRejection>,
    history_policy_review: Option<HistoryPolicyReviewConflict>,
    history_population_gap: Option<Box<HistoryObjectPopulationGap>>,
    history_archive_budget: Option<Box<HistoryArchiveBudgetEvidence>>,
}

impl PostgresStorageError {
    pub(crate) fn task_stopped(reason: TaskStopReason) -> Self {
        Self::from(StorageError::task_stopped(reason))
    }

    pub(crate) fn precondition_failed(
        message: impl Into<String>,
        current_revision: Option<ResourceRevision>,
    ) -> Self {
        Self::new(
            StorageErrorKind::PreconditionFailed,
            message,
            current_revision,
        )
    }

    fn new(
        kind: StorageErrorKind,
        message: impl Into<String>,
        current_revision: Option<ResourceRevision>,
    ) -> Self {
        Self {
            kind,
            serialization_failure: false,
            message: message.into(),
            current_revision,
            task_capacity: None,
            api_request: None,
            history_policy_review: None,
            history_population_gap: None,
            history_archive_budget: None,
        }
    }

    #[must_use]
    pub(crate) const fn is_serialization_failure(&self) -> bool {
        self.serialization_failure
    }

    #[must_use]
    pub const fn kind(&self) -> StorageErrorKind {
        self.kind
    }

    #[must_use]
    pub fn database(message: impl Into<String>) -> Self {
        Self::new(StorageErrorKind::Backend, message, None)
    }

    #[must_use]
    pub(crate) fn invalid_persisted_value(
        projection: &'static str,
        error: impl fmt::Debug,
    ) -> Self {
        error!(
            message = "PostgreSQL persisted value failed storage contract validation",
            backend = "postgresql",
            projection,
            error = ?error,
        );
        Self::database(format!(
            "PostgreSQL persisted {projection} failed contract validation"
        ))
    }

    #[must_use]
    pub fn authorization_unavailable(message: impl Into<String>) -> Self {
        Self::new(StorageErrorKind::AuthorizationUnavailable, message, None)
    }

    #[must_use]
    pub fn invalid_input(message: impl Into<String>) -> Self {
        Self::new(StorageErrorKind::InvalidInput, message, None)
    }

    #[must_use]
    pub fn conflict(message: impl Into<String>) -> Self {
        Self::new(StorageErrorKind::Conflict, message, None)
    }

    #[must_use]
    pub fn idempotency_key_reserved(message: impl Into<String>) -> Self {
        Self::new(StorageErrorKind::IdempotencyKeyReserved, message, None)
    }

    pub fn idempotency_conflict(message: impl Into<String>) -> Self {
        Self::new(StorageErrorKind::IdempotencyConflict, message, None)
    }

    #[must_use]
    pub fn reauthentication_required() -> Self {
        Self::new(
            StorageErrorKind::ReauthenticationRequired,
            hubuum_storage_core::CREDENTIAL_APPROVAL_REQUIRED,
            None,
        )
    }

    pub fn permission_denied(message: impl Into<String>) -> Self {
        Self::new(StorageErrorKind::PermissionDenied, message, None)
    }

    #[must_use]
    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(StorageErrorKind::Internal, message, None)
    }

    #[must_use]
    pub fn input_too_large(message: impl Into<String>) -> Self {
        Self::new(StorageErrorKind::InputTooLarge, message, None)
    }

    #[must_use]
    pub fn rate_limited(message: impl Into<String>) -> Self {
        Self::new(StorageErrorKind::RateLimited, message, None)
    }

    #[must_use]
    pub fn validation_failed(message: impl Into<String>) -> Self {
        Self::new(StorageErrorKind::ValidationFailed, message, None)
    }

    #[must_use]
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(StorageErrorKind::NotFound, message, None)
    }

    #[must_use]
    pub fn unavailable(message: impl Into<String>) -> Self {
        Self::new(StorageErrorKind::Unavailable, message, None)
    }

    #[must_use]
    pub fn authentication_required(message: impl Into<String>) -> Self {
        Self::new(StorageErrorKind::AuthenticationRequired, message, None)
    }

    #[must_use]
    pub fn revision_conflict(
        message: impl Into<String>,
        current_revision: ResourceRevision,
    ) -> Self {
        Self::new(
            StorageErrorKind::RevisionConflict,
            message,
            Some(current_revision),
        )
    }
}

pub(crate) fn persisted_page<T>(
    rows: Vec<T>,
    total: Option<i64>,
) -> Result<StoragePage<T>, PostgresStorageError> {
    validate_persisted("storage page", StoragePage::try_new(rows, total))
}

pub(crate) fn persisted_candidate_page<T>(
    mut rows: Vec<T>,
    limit: StorageCandidatePageLimit,
) -> Result<StorageCandidatePage<T>, PostgresStorageError> {
    let has_more = rows.len() > limit.get();
    if has_more {
        rows.truncate(limit.get());
    }
    validate_persisted(
        "storage candidate page",
        StorageCandidatePage::try_new(rows, has_more, limit),
    )
}

pub(crate) fn validate_persisted<T, E>(
    projection: &'static str,
    result: Result<T, E>,
) -> Result<T, PostgresStorageError>
where
    E: fmt::Debug,
{
    result.map_err(|error| PostgresStorageError::invalid_persisted_value(projection, error))
}

impl From<StorageValidationError> for PostgresStorageError {
    fn from(error: StorageValidationError) -> Self {
        Self::validation_failed(error.to_string())
    }
}

impl From<JsonSchemaError> for PostgresStorageError {
    fn from(error: JsonSchemaError) -> Self {
        let (kind, message) = error.into_parts();
        match kind {
            JsonSchemaErrorKind::InvalidSchema => Self::invalid_input(message),
            JsonSchemaErrorKind::InvalidValue => Self::validation_failed(message),
        }
    }
}

impl From<PositiveIdError> for PostgresStorageError {
    fn from(error: PositiveIdError) -> Self {
        Self::database(format!("Invalid persisted identifier: {error}"))
    }
}

impl From<EventIdentifierError> for PostgresStorageError {
    fn from(error: EventIdentifierError) -> Self {
        Self::database(format!("Invalid persisted event identifier: {error}"))
    }
}

impl From<AuditDocumentError> for PostgresStorageError {
    fn from(error: AuditDocumentError) -> Self {
        Self::database(format!("Invalid audit document: {error}"))
    }
}

impl fmt::Display for PostgresStorageError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for PostgresStorageError {}

impl From<StorageError> for PostgresStorageError {
    fn from(error: StorageError) -> Self {
        if let Some(reason) = error.history_policy_review_conflict() {
            let mut converted = Self::new(error.kind(), reason.as_str(), None);
            converted.history_policy_review = Some(reason);
            return converted;
        }
        if let Some(reason) = error.api_request_rejection() {
            let mut converted = Self::new(error.kind(), reason.as_str(), None);
            converted.api_request = Some(reason);
            return converted;
        }
        let gap = error.history_population_gap_evidence().cloned();
        let archive = error.history_archive_budget_evidence().cloned();
        let (kind, message, current_revision, task_capacity) = error.into_parts();
        if let Some(reason) = task_capacity {
            let mut converted = Self::new(kind, message, current_revision);
            converted.task_capacity = Some(reason);
            return converted;
        }
        if let Some(proof) = gap {
            let mut converted = Self::unavailable(message);
            converted.history_population_gap = Some(Box::new(proof));
            return converted;
        }
        if let Some(evidence) = archive {
            let mut converted = Self::input_too_large("History capture staging capacity exhausted");
            converted.history_archive_budget = Some(Box::new(evidence));
            return converted;
        }
        match kind {
            StorageErrorKind::TaskCancelled => {
                Self::new(StorageErrorKind::TaskCancelled, message, None)
            }
            StorageErrorKind::TaskDeadlineExceeded => {
                Self::new(StorageErrorKind::TaskDeadlineExceeded, message, None)
            }
            StorageErrorKind::AuthorizationUnavailable => Self::authorization_unavailable(message),
            StorageErrorKind::InvalidInput => Self::invalid_input(message),
            StorageErrorKind::Conflict => Self::conflict(message),
            StorageErrorKind::IdempotencyConflict => Self::idempotency_conflict(message),
            StorageErrorKind::IdempotencyKeyReserved => Self::idempotency_key_reserved(message),
            StorageErrorKind::Backend => Self::database(message),
            StorageErrorKind::ReauthenticationRequired => Self::reauthentication_required(),
            StorageErrorKind::PermissionDenied => Self::permission_denied(message),
            StorageErrorKind::Internal => Self::internal(message),
            StorageErrorKind::NotFound => Self::not_found(message),
            StorageErrorKind::InputTooLarge => Self::input_too_large(message),
            StorageErrorKind::RevisionConflict => match current_revision {
                Some(revision) => Self::revision_conflict(message, revision),
                None => Self::internal(
                    "Storage revision conflict crossed the adapter boundary without a revision",
                ),
            },
            StorageErrorKind::PreconditionFailed => {
                Self::precondition_failed(message, current_revision)
            }
            StorageErrorKind::RateLimited => Self::rate_limited(message),
            StorageErrorKind::Unavailable => Self::unavailable(message),
            StorageErrorKind::AuthenticationRequired => Self::authentication_required(message),
            StorageErrorKind::ValidationFailed => Self::validation_failed(message),
        }
    }
}

impl From<PoolError> for PostgresStorageError {
    fn from(error: PoolError) -> Self {
        error!(
            message = "Unable to get a PostgreSQL connection from the pool",
            backend = "postgresql",
            error = ?error,
        );
        Self::unavailable("PostgreSQL connection pool unavailable")
    }
}

// Only fixed, non-secret operation messages cross this boundary. Unrecognized
// database failures retain the existing opaque backend error surface.
fn task_retention_error(message: &str) -> Option<PostgresStorageError> {
    match message {
        "Task receipt capacity is exhausted"
        | "Task retention obligation capacity is exhausted"
        | "Task retention is not activated"
        | "Task retention authority is unavailable" => {
            Some(PostgresStorageError::unavailable(message))
        }
        "Task detail retention prevents new references"
        | "Task receipt authority changed or is unavailable"
        | "Task receipt authority changed"
        | "Task receipt does not match the exact pending task admission"
        | "Task receipt settlement does not match the immutable terminal outcome"
        | "Task admission generation is no longer activatable"
        | "Task admission already settled without activation"
        | "Task admission protection deadline expired"
        | "Receipt expiry protection does not cover the selected authority"
        | "Receipt expiry generation changed"
        | "Receipt expiry requires the exact fixed terminal anchor"
        | "Protected task purge coverage changed"
        | "Task purge requires READ COMMITTED" => Some(PostgresStorageError::conflict(message)),
        "Invalid receipt expiry batch bound"
        | "Invalid pending admission batch bound"
        | "Invalid bounded task purge request"
        | "Invalid task purge list bound"
        | "Invalid task purge budget" => Some(PostgresStorageError::invalid_input(message)),
        _ => None,
    }
}

impl From<DieselError> for PostgresStorageError {
    fn from(error: DieselError) -> Self {
        if let DieselError::DatabaseError(_, ref info) = error
            && let Some(retention) = task_retention_error(info.message())
        {
            return retention;
        }
        match error {
            DieselError::NotFound => {
                debug!(
                    message = "PostgreSQL entity not found",
                    backend = "postgresql"
                );
                Self::not_found("Entity not found")
            }
            DieselError::DatabaseError(DatabaseErrorKind::SerializationFailure, _) => {
                // Keep the exact rollback signal internal to the adapter. No
                // other backend error is evidence that a write can be retried.
                let mut failure = Self::database("PostgreSQL query failed");
                failure.serialization_failure = true;
                failure
            }
            DieselError::DatabaseError(DatabaseErrorKind::UniqueViolation, _) => {
                Self::conflict("Unique constraint not met")
            }
            DieselError::DatabaseError(DatabaseErrorKind::ForeignKeyViolation, _) => {
                Self::not_found("Attempt to associate to a non-existent entity")
            }
            DieselError::DatabaseError(DatabaseErrorKind::CheckViolation, ref info) => {
                if info.constraint_name() == Some("class_schema_activation_required") {
                    return Self::conflict(
                        "Stage, analyze and explicitly activate schema changes for nonempty classes",
                    );
                }
                if info.constraint_name() == Some(OBJECT_RELATION_CARDINALITY_CONSTRAINT) {
                    return Self::conflict(
                        "Object relation cardinality exceeded: relation limit reached",
                    );
                }
                if info.constraint_name() == Some(PRINCIPAL_SETTINGS_OBJECT_CONSTRAINT) {
                    return Self::invalid_input("Principal settings must be a JSON object");
                }
                error!(
                    message = "PostgreSQL check constraint failed",
                    backend = "postgresql",
                    error = ?error,
                );
                Self::database("PostgreSQL query failed")
            }
            DieselError::DatabaseError(DatabaseErrorKind::Unknown, ref info) => {
                let message = info.message();
                if let Some(reason) = ApiRequestRejection::from_persisted(message) {
                    return Self::from(StorageError::api_request(reason));
                }
                if let Some(reason) = TaskCapacityRejection::from_persisted(message) {
                    return Self::from(StorageError::task_capacity(reason));
                }
                if message == "hubuum_task_cancelled" {
                    return Self::task_stopped(TaskStopReason::Cancelled);
                }
                if message == "hubuum_task_deadline_exceeded" {
                    return Self::task_stopped(TaskStopReason::DeadlineExceeded);
                }
                if message == "hubuum_import_claim_expired" {
                    return Self::conflict("Import task claim expired before commit");
                }
                if message == "Archive path capture unavailable" {
                    return Self::not_found("History request unavailable");
                }
                if matches!(
                    message,
                    "Archive shared read budget unavailable"
                        | "Archive path reader is unavailable"
                        | "Archive timeline reader is unavailable"
                        | "Archive source unavailable"
                        | "Archive retrieval subscription changed"
                ) {
                    return Self::unavailable(message);
                }
                if matches!(
                    message,
                    "Archive cumulative read work exhausted"
                        | "Archive timeline staging capacity exhausted"
                ) {
                    return Self::input_too_large(message);
                }
                if message == "hubuum_archive_movement_pending" {
                    return Self::conflict(
                        "A previous archive producer still owns this collection version",
                    );
                }
                if matches!(
                    message,
                    "Archive capture requires its original active task assignment"
                        | "Archive claim differs from its captured movement"
                        | "Archive publication lost its original task assignment"
                ) {
                    return Self::conflict(
                        "Archive movement lost its original task lease or assignment",
                    );
                }
                if message == "hubuum_graph_budget_exceeded" {
                    return Self::invalid_input(
                        "Graph traversal exceeded the server work budget; reduce depth or narrow the graph",
                    );
                }
                if message == "hubuum_stale_resource" {
                    return Self::precondition_failed(
                        "The resource changed since the supplied validator was issued",
                        None,
                    );
                }
                if matches!(
                    message,
                    "Invalid object relation: objects cannot be related to themselves"
                        | "Invalid object relation: objects cannot be related to the same classes"
                        | "Invalid object relation: objects do not match the specified class relation"
                ) {
                    return Self::invalid_input(message);
                }
                error!(
                    message = "PostgreSQL query failed",
                    backend = "postgresql",
                    error = ?error,
                );
                Self::database("PostgreSQL query failed")
            }
            _ => {
                error!(
                    message = "PostgreSQL query failed",
                    backend = "postgresql",
                    error = ?error,
                );
                Self::database("PostgreSQL query failed")
            }
        }
    }
}

impl From<PostgresStorageError> for StorageError {
    fn from(error: PostgresStorageError) -> Self {
        if let Some(reason) = error.history_policy_review {
            return Self::history_policy_review(reason);
        }
        if let Some(reason) = error.api_request {
            return Self::api_request(reason);
        }
        if let Some(reason) = error.task_capacity {
            return Self::task_capacity(reason);
        }
        if let Some(proof) = error.history_population_gap {
            return Self::history_population_gap(*proof);
        }
        if let Some(evidence) = error.history_archive_budget {
            return Self::history_archive_capacity(*evidence);
        }
        match error.kind {
            StorageErrorKind::TaskCancelled => Self::task_stopped(TaskStopReason::Cancelled),
            StorageErrorKind::TaskDeadlineExceeded => {
                Self::task_stopped(TaskStopReason::DeadlineExceeded)
            }
            StorageErrorKind::AuthorizationUnavailable => {
                Self::authorization_unavailable(error.message)
            }
            StorageErrorKind::InvalidInput => Self::invalid_input(error.message),
            StorageErrorKind::Conflict => Self::conflict(error.message),
            StorageErrorKind::IdempotencyConflict => Self::idempotency_conflict(error.message),
            StorageErrorKind::IdempotencyKeyReserved => {
                Self::idempotency_key_reserved(error.message)
            }
            StorageErrorKind::Backend => Self::backend_failure(error.message),
            StorageErrorKind::ReauthenticationRequired => Self::reauthentication_required(),
            StorageErrorKind::PermissionDenied => Self::permission_denied(error.message),
            StorageErrorKind::Internal => Self::internal(error.message),
            StorageErrorKind::NotFound => Self::not_found(error.message),
            StorageErrorKind::InputTooLarge => Self::input_too_large(error.message),
            StorageErrorKind::RevisionConflict => match error.current_revision {
                Some(revision) => Self::revision_conflict(error.message, revision),
                None => Self::internal(
                    "PostgreSQL revision conflict crossed the storage boundary without a revision",
                ),
            },
            StorageErrorKind::PreconditionFailed => {
                Self::precondition_failed(error.message, error.current_revision)
            }
            StorageErrorKind::RateLimited => Self::rate_limited(error.message),
            StorageErrorKind::Unavailable => Self::unavailable(error.message),
            StorageErrorKind::AuthenticationRequired => {
                Self::authentication_required(error.message)
            }
            StorageErrorKind::ValidationFailed => Self::validation_failed(error.message),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[rstest::rstest]
    #[case::capacity(TaskCapacityRejection::Deployment)]
    #[case::unresolved(TaskCapacityRejection::IdentityUnavailable)]
    fn capacity_reasons_survive_native_and_portable_boundaries(
        #[case] reason: TaskCapacityRejection,
    ) {
        let error = DieselError::DatabaseError(
            DatabaseErrorKind::Unknown,
            Box::new(TestDatabaseErrorInformation::new(reason.as_str())),
        );
        let portable = StorageError::from(PostgresStorageError::from(error));
        assert_eq!(portable.task_capacity_rejection(), Some(reason));
        let roundtrip = StorageError::from(PostgresStorageError::from(portable));
        assert_eq!(roundtrip.task_capacity_rejection(), Some(reason));
    }

    #[test]
    fn postgres_errors_cross_the_boundary_as_storage_errors() {
        let error = StorageError::from(PostgresStorageError::revision_conflict(
            "stale resource",
            ResourceRevision::new(2).unwrap(),
        ));

        let (kind, message, current_revision, _) = error.into_parts();
        assert_eq!(kind, StorageErrorKind::RevisionConflict);
        assert_eq!(message, "stale resource");
        assert_eq!(current_revision, Some(ResourceRevision::new(2).unwrap()));
    }

    #[test]
    fn diesel_errors_are_classified_before_crossing_the_boundary() {
        let error = PostgresStorageError::from(DieselError::NotFound);

        assert_eq!(error.kind(), StorageErrorKind::NotFound);
    }

    #[test]
    fn pool_checkout_failures_are_temporarily_unavailable() {
        let error: PoolError = PoolError::TimedOut;
        let portable = StorageError::from(PostgresStorageError::from(error));

        assert_eq!(portable.kind(), StorageErrorKind::Unavailable);
    }

    #[test]
    fn native_database_details_do_not_cross_the_storage_boundary() {
        let native_detail = "secret native database detail";
        let error = DieselError::DatabaseError(
            DatabaseErrorKind::Unknown,
            Box::new(TestDatabaseErrorInformation::new(native_detail)),
        );

        let portable = StorageError::from(PostgresStorageError::from(error));

        assert_eq!(portable.kind(), StorageErrorKind::Backend);
        assert_eq!(portable.message(), "PostgreSQL query failed");
        assert!(!portable.message().contains(native_detail));
    }

    #[test]
    fn known_native_domain_errors_are_whitelisted_explicitly() {
        let error = DieselError::DatabaseError(
            DatabaseErrorKind::Unknown,
            Box::new(TestDatabaseErrorInformation::new(
                "Invalid object relation: objects cannot be related to themselves",
            )),
        );

        let portable = StorageError::from(PostgresStorageError::from(error));

        assert_eq!(portable.kind(), StorageErrorKind::InvalidInput);
        assert_eq!(
            portable.message(),
            "Invalid object relation: objects cannot be related to themselves"
        );
    }

    #[test]
    fn lookalike_native_domain_errors_do_not_cross_the_boundary() {
        let error = DieselError::DatabaseError(
            DatabaseErrorKind::Unknown,
            Box::new(TestDatabaseErrorInformation::new(
                "Invalid object relation: secret native detail",
            )),
        );

        let portable = StorageError::from(PostgresStorageError::from(error));

        assert_eq!(portable.kind(), StorageErrorKind::Backend);
        assert_eq!(portable.message(), "PostgreSQL query failed");
    }

    #[test]
    fn cardinality_constraints_use_controlled_portable_messages() {
        let error = DieselError::DatabaseError(
            DatabaseErrorKind::CheckViolation,
            Box::new(TestDatabaseErrorInformation::with_constraint(
                "Object relation cardinality exceeded: secret native detail",
                OBJECT_RELATION_CARDINALITY_CONSTRAINT,
            )),
        );

        let portable = StorageError::from(PostgresStorageError::from(error));

        assert_eq!(portable.kind(), StorageErrorKind::Conflict);
        assert_eq!(
            portable.message(),
            "Object relation cardinality exceeded: relation limit reached"
        );
    }

    #[test]
    fn unknown_check_constraints_are_backend_failures() {
        let error = DieselError::DatabaseError(
            DatabaseErrorKind::CheckViolation,
            Box::new(TestDatabaseErrorInformation::with_constraint(
                "secret native check detail",
                "unexpected_storage_constraint",
            )),
        );

        let portable = StorageError::from(PostgresStorageError::from(error));

        assert_eq!(portable.kind(), StorageErrorKind::Backend);
        assert_eq!(portable.message(), "PostgreSQL query failed");
        assert!(!portable.message().contains("secret native check detail"));
    }

    #[test]
    fn principal_settings_constraint_is_an_explicit_input_error() {
        let error = DieselError::DatabaseError(
            DatabaseErrorKind::CheckViolation,
            Box::new(TestDatabaseErrorInformation::with_constraint(
                "secret native check detail",
                PRINCIPAL_SETTINGS_OBJECT_CONSTRAINT,
            )),
        );

        let portable = StorageError::from(PostgresStorageError::from(error));

        assert_eq!(portable.kind(), StorageErrorKind::InvalidInput);
        assert_eq!(
            portable.message(),
            "Principal settings must be a JSON object"
        );
        assert!(!portable.message().contains("secret native check detail"));
    }

    #[test]
    fn persisted_contract_details_do_not_cross_the_storage_boundary() {
        let portable = StorageError::from(PostgresStorageError::invalid_persisted_value(
            "remote target",
            StorageError::invalid_input("secret persisted value"),
        ));

        assert_eq!(portable.kind(), StorageErrorKind::Backend);
        assert_eq!(
            portable.message(),
            "PostgreSQL persisted remote target failed contract validation"
        );
        assert!(!portable.message().contains("secret persisted value"));
    }

    #[test]
    fn contradictory_persisted_pages_are_backend_failures() {
        let error = persisted_page(vec![(), ()], Some(1)).unwrap_err();

        assert_eq!(error.kind(), StorageErrorKind::Backend);
        assert_eq!(
            error.to_string(),
            "PostgreSQL persisted storage page failed contract validation"
        );
    }

    #[test]
    fn persisted_candidate_pages_retain_only_the_requested_bound() {
        let limit = StorageCandidatePageLimit::try_new(128).unwrap();
        let page = persisted_candidate_page((1..=700).collect::<Vec<_>>(), limit).unwrap();

        assert_eq!(page.rows().len(), 128);
        assert!(page.has_more());
        assert_eq!(page.rows().first(), Some(&1));
        assert_eq!(page.rows().last(), Some(&128));
    }

    #[derive(Debug)]
    struct TestDatabaseErrorInformation {
        message: String,
        constraint_name: Option<&'static str>,
    }

    impl TestDatabaseErrorInformation {
        fn new(message: impl Into<String>) -> Self {
            Self {
                message: message.into(),
                constraint_name: None,
            }
        }

        fn with_constraint(message: impl Into<String>, constraint_name: &'static str) -> Self {
            Self {
                message: message.into(),
                constraint_name: Some(constraint_name),
            }
        }
    }

    impl diesel::result::DatabaseErrorInformation for TestDatabaseErrorInformation {
        fn message(&self) -> &str {
            &self.message
        }

        fn details(&self) -> Option<&str> {
            None
        }

        fn hint(&self) -> Option<&str> {
            None
        }

        fn table_name(&self) -> Option<&str> {
            None
        }

        fn column_name(&self) -> Option<&str> {
            None
        }

        fn constraint_name(&self) -> Option<&str> {
            self.constraint_name
        }

        fn statement_position(&self) -> Option<i32> {
            None
        }
    }
}
