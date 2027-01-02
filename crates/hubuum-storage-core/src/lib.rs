//! Backend-neutral storage metadata and errors.
//!
//! This crate deliberately has no application, transport, database-driver, or
//! asynchronous-runtime dependencies. Application services and adapters share
//! these values without reversing the dependency from storage into the server.

pub mod artifacts;
mod credential_activity;
pub use credential_activity::*;
mod auth_sessions;
pub use auth_sessions::*;
mod auth_interactions;
pub use auth_interactions::*;
mod upstream_authentication;
pub use upstream_authentication::*;

mod authorization;
mod authorization_resources;
mod backend;
mod deletion_control;
pub use deletion_control::*;
mod backup_snapshot;
pub mod capabilities;
mod catalog;
mod query_observation_settings;
mod query_usage;
mod query_usage_analysis;
pub use query_observation_settings::{
    StorageQueryObservationCeilings, StorageQueryObservationPolicy, StorageQueryObservationSettings,
};
pub use query_usage::*;
pub use query_usage_analysis::*;
mod collection_authorization;
mod computed_fields;
mod computed_objects;
mod credential_approval;
mod event_administration;
mod events;
mod lifecycle_delivery;
pub use lifecycle_delivery::*;
mod execution;
mod export_query;
mod export_template_lifecycle;
mod families;
mod history;
mod history_archive;
pub use history_archive::*;
mod history_lifecycle;
mod lifecycle_membership;
pub use history_lifecycle::*;
pub use lifecycle_membership::LifecycleAuditMembership;
mod identity;
mod identity_operations;
mod identity_resources;
mod identity_tokens;
mod identity_users;
mod import_workflow;
mod inventory;
mod logical_identity;
pub use logical_identity::{
    LogicalIdentityStorage, StorageCapturedIdentity, StorageIdentityEvidence,
    StorageIdentityHistoryKind, StorageIdentityResourceKind, StorageIdentitySubject,
    StorageIdentityTarget, StorageRestoreVersionAncestry,
};
mod metrics;
mod mutation;
mod object_aggregate;
mod operational;
mod page;
mod record;
mod record_identity;
pub use record_identity::StorageRecordIdentity;
mod relation_lifecycle;
mod relation_query;
mod remote_target;
mod resource_lifecycle;
mod restore;
mod restore_artifact;
mod runtime_settings;
pub use restore_artifact::{
    StorageRestoreArtifact, StorageRestoreArtifactBuilder, StorageRestoreArtifactSummary,
    StorageRestoreArtifactSummaryParts,
};
pub use runtime_settings::*;
mod api_request_admission;
pub use api_request_admission::{
    ApiRequestAdmissionStorage, ApiRequestClass, ApiRequestDuration, ApiRequestExactTotal,
    ApiRequestPolicy, ApiRequestRejection, StorageApiRequestPermit, StorageApiRequestPolicy,
    StorageApiRequestPolicyUpdate,
};
mod task_capacity;
mod task_scheduling;
pub use task_scheduling::{
    StorageTaskClaimRequest, TaskKindWeight, TaskSchedulingMode, TaskSchedulingPolicy,
    TaskSchedulingSnapshot, TaskSharedCapacityReason, TaskWorkerId, TaskWorkerKinds,
};
mod task_control;
pub use task_capacity::{
    StorageTaskCapacitySnapshot, StorageTaskCapacityUsage, StorageTaskPolicy,
    StorageTaskPolicyUpdate, TaskAdmissionPolicy, TaskByteLimit, TaskCapacityLimit,
    TaskCapacityRejection, TaskCapacityStorage, TaskKindCapacity, TaskPolicyRevision,
    TaskScopeCapacity,
};
mod task_execution;
mod task_metadata;
mod task_queue;
mod task_retention;
pub use task_retention::*;
mod task_search;
mod task_waiting;
mod telemetry;
mod token_credentials;
mod transaction;
mod unified_search;
mod validation;
mod worker_notifications;

pub use authorization::{
    AuthorizationDataStorage, StorageAuthorizationCollection,
    StorageAuthorizationCollectionAccessQuery, StorageAuthorizationCollectionCandidateQuery,
    StorageAuthorizationCollectionGrantListQuery, StorageAuthorizationCollectionsAccessQuery,
    StorageAuthorizationCollectionsQuery, StorageAuthorizationGrant,
    StorageAuthorizationGrantDelete, StorageAuthorizationGrantKey,
    StorageAuthorizationGrantMutation, StorageAuthorizationGroup,
    StorageAuthorizationGroupCandidateQuery, StorageAuthorizationGroupGrant,
    StorageAuthorizationGroupIdentity, StorageAuthorizationGroupMembershipQuery,
    StorageAuthorizationGroupProfile, StorageAuthorizationGroupSyncState,
    StorageAuthorizationPermission, StorageAuthorizationPermissionSet,
    StorageAuthorizationPermissionSetQuery, StorageAuthorizationPolicySnapshotRow,
    StorageAuthorizationPrincipal, StorageAuthorizationResourceIds,
};
pub use authorization_resources::{
    StorageAuthorizationClassResource, StorageAuthorizationObjectResource,
    StorageAuthorizationResource, StorageAuthorizationResourceKey,
    StorageAuthorizationResourcesQuery,
};
pub use backend::StorageBackend;
pub use backup_snapshot::{
    BackupSnapshotStorage, StorageBackupBudget, StorageBackupCaptureProgress,
    StorageBackupHistorySection, StorageBackupHistorySections, StorageBackupReplay,
    StorageBackupReplayBuilder, StorageBackupReplayRows, StorageBackupRow, StorageBackupSnapshot,
    StorageBackupStateSection, StorageBackupStateSections, StorageIdentityReplay,
    StorageIdentityUpgrade,
};
pub use capabilities::identity::{
    AuthenticationStorage, ExternalIdentityStorage, GroupMembershipStorage, GroupStorage,
    IdentityScopeStorage, LocalIdentityCredentialStorage, PrincipalStorage, ServiceAccountStorage,
    TokenStorage, UserStorage,
};
pub use capabilities::workflows::{SchemaEvolutionStorage, TaskExecutionStorage, TaskQueueStorage};
pub use catalog::{CatalogStorage, StorageCatalogListQuery};
pub use collection_authorization::{
    CollectionAuthorizationQueryStorage, StorageAuthorizationCollectionGroupsPageQuery,
    StorageAuthorizationCollectionGroupsQuery, StorageAuthorizationCollectionVisibilityQuery,
    StorageAuthorizationEffectiveGroupGrant, StorageAuthorizationGroupCollectionQuery,
    StorageAuthorizationPrincipalCollectionPageQuery, StorageAuthorizationPrincipalCollectionQuery,
};
pub use computed_fields::{
    ComputedFieldStorage, StorageClassComputationState, StorageComputationRebuildState,
    StorageComputationRebuildStatus, StorageComputationRevision, StorageComputedFieldDefinition,
    StorageComputedFieldDefinitionContent, StorageComputedFieldDefinitionInput,
    StorageComputedFieldDefinitionPatch, StorageComputedFieldMutation,
    StorageComputedFieldProvenance, StorageComputedFieldRebuildRequest,
    StorageComputedFieldVisibility, StoragePersonalComputedFieldCreate,
    StoragePersonalComputedFieldDelete, StoragePersonalComputedFieldListQuery,
    StoragePersonalComputedFieldUpdate, StorageSharedComputedFieldCreate,
    StorageSharedComputedFieldDelete, StorageSharedComputedFieldUpdate,
};
pub use computed_objects::{
    ComputedObjectStorage, StorageComputedFieldError, StorageComputedObject,
    StorageComputedObjectEnrichmentQuery, StorageComputedObjectListQuery,
    StorageComputedObjectPage, StorageComputedObjectProjection, StorageComputedObjectQueryOptions,
    StorageComputedObjectVisibility, StorageComputedScope, StorageSharedComputedScope,
};
pub use credential_approval::*;
pub use event_administration::sink::{
    EventSinkGrantAction, StorageAuthorizedEventSink, StorageEventSink, StorageEventSinkBuilder,
    StorageEventSinkCreate, StorageEventSinkCreateBuilder, StorageEventSinkDelete,
    StorageEventSinkGrantChange, StorageEventSinkListQuery, StorageEventSinkUpdate,
};
pub use event_administration::{
    AuditEventStorage, EventConfigurationStorage, EventDeliveryAdministrationStorage,
    LifecycleAuditFilter, LifecycleAuditMemberFilter, StorageAuditEvent, StorageAuditEventFilters,
    StorageAuditEventListQuery, StorageAuditPageBudget, StorageAuditSubject, StorageEventDelivery,
    StorageEventDeliveryBuilder, StorageEventDeliveryListQuery, StorageEventNotificationInput,
    StorageEventNotificationSelection, StorageEventSubscription, StorageEventSubscriptionBuilder,
    StorageEventSubscriptionCreate, StorageEventSubscriptionCreateBuilder,
    StorageEventSubscriptionDelete, StorageEventSubscriptionListQuery,
    StorageEventSubscriptionUpdate,
};
pub use events::{
    EventArchiveSink, EventDeliveryWorkerStorage, EventFanoutStorage, EventRetentionStorage,
    StorageEventDeliveryBatch, StorageEventDeliveryClaim, StorageEventDeliveryDisposition,
    StorageEventDeliveryLease, StorageEventDeliverySink, StorageEventDeliverySubscription,
    StorageEventDeliveryWorkItem, StorageEventFanoutOutcome, StorageEventRetentionBatch,
    StorageEventRetentionBatchId, StorageEventRetentionSummary, StorageRecordedEvent,
    StorageRetainedEvent, execute_event_retention_batch,
};
pub use execution::{
    ExecutionStorage, StorageCallSite, StorageExecutionScope, StorageRevisionPrecondition,
    StorageRevisionTarget,
};
pub use export_query::StorageQueryBudget;
pub use export_template_lifecycle::{
    ExportTemplateStorage, StorageExportTemplate, StorageExportTemplateCreate,
    StorageExportTemplateDefinition, StorageExportTemplateDefinitionParts,
    StorageExportTemplateDelete, StorageExportTemplateListQuery, StorageExportTemplateReplace,
    StorageExportTemplateRun, StorageExportTemplateRunDefaults, StorageExportTemplateRunTarget,
};
pub use families::{
    EventStorage, IdentityStorage, OperationalStorage, QueryStorage, ResourceStorage,
    WorkflowStorage,
};
pub use history::{
    HISTORICAL_COMPUTED_EVALUATOR_VERSION, HistoryStorage, StorageClassHistoryRecord,
    StorageClassObjectsAsOfQuery, StorageCollectionHistoryRecord, StorageComputedFieldHistory,
    StorageComputedFieldHistoryBuilder, StorageComputedFieldHistoryQuery,
    StorageExportTemplateHistoryRecord, StorageHistoricalComputedField,
    StorageHistoricalComputedFields, StorageHistoricalRelation, StorageHistoryAsOfQuery,
    StorageHistoryCollectionScope, StorageHistoryEndpointSnapshot, StorageHistoryEntry,
    StorageHistoryEntryQuery, StorageHistoryListQuery, StorageHistoryMarker,
    StorageHistoryMetadata, StorageHistoryMetadataParts, StorageHistoryNavigationQuery,
    StorageHistoryOperation, StorageHistoryPageBudget, StorageHistoryPosition,
    StorageHistoryPrincipalName, StorageHistoryResource, StorageHistorySelection,
    StorageHistoryWindow, StorageObjectHistoryAsOfQuery, StorageObjectHistoryListQuery,
    StorageObjectHistoryNameQuery, StorageObjectHistoryRecord, StorageRelationHistoryEntry,
    StorageRelationHistoryQuery, StorageRelationHistoryRecord, StorageRelationHistoryResource,
    StorageRelationHistorySelection, StorageRemoteTargetHistoryRecord,
};
pub use hubuum_domain::PrincipalKind;
pub use hubuum_events_core::AuditDocument;
pub use identity::{
    StorageAuthenticatedToken, StorageAuthenticatedTokenBuilder, StorageAuthenticationAttempt,
    StorageAuthenticationHuman, StorageAuthenticationIdentity, StorageAuthenticationPrincipal,
    StorageAuthenticationResourceScope, StorageAuthenticationTokenScope,
    StorageAuthenticationTokenScopeQuery, StorageTokenMigrationOutcome,
};
pub use identity_operations::{
    LdapRefreshClaim, StorageDefaultAdminBootstrap, StorageExternalGroup,
    StorageExternalPrincipalState, StorageExternalSyncFailure, StorageExternalUserSync,
    StorageExternalUserSyncBuilder, StorageGroupListQuery, StorageIdentityGroup,
    StorageIdentityGroupBuilder, StorageIdentityScope, StorageIdentityScopeEnsure,
    StorageLocalPasswordReset, StoragePrincipalGroup, StoragePrincipalGroupListQuery,
    StorageServiceAccount, StorageServiceAccountCreate, StorageServiceAccountDetails,
    StorageServiceAccountDisableOutcome, StorageServiceAccountListItem,
    StorageServiceAccountListQuery, StorageServiceAccountMutation, StorageServiceAccountUpdate,
    StorageSyncedHuman, StorageTokenListQuery, StorageTokenListState, StorageTokenMetadata,
    StorageTokenMetadataBuilder, StorageTokenObservation,
};
pub use identity_resources::{
    StorageGroupCreate, StorageGroupMember, StorageGroupUpdate, StoragePrincipal,
    StoragePrincipalBuilder, StoragePrincipalSettings, StoragePrincipalSettingsMutation,
};
pub use identity_tokens::{
    StoragePrincipalTokensRevoke, StorageTokenCreate, StorageTokenCreateParts,
    StorageTokenHashRevoke, StorageTokenIssuancePolicy, StorageTokenIssuancePolicyError,
    StorageTokenKeyUsage, StorageTokenRenew, StorageTokenRevoke,
};
pub use identity_users::{
    StorageLogin, StorageUser, StorageUserAnonymize, StorageUserCreate, StorageUserDelete,
    StorageUserDetails, StorageUserDetailsParts, StorageUserListItem, StorageUserListItemBuilder,
    StorageUserListItemParts, StorageUserListQuery, StorageUserParts, StorageUserPasswordUpdate,
    StorageUserUpdate,
};
pub use import_workflow::{
    FencedImportItem, FencedImportPlan, FencedImportResults, ImportStorage, StorageImportApply,
    StorageImportApplyItem, StorageImportAtomicity, StorageImportClass, StorageImportClassKey,
    StorageImportClassKeyParts, StorageImportClassParts, StorageImportClassRelation,
    StorageImportClassRelationParts, StorageImportCollection, StorageImportCollectionKey,
    StorageImportCollectionKeyParts, StorageImportCollectionParts,
    StorageImportCollectionPermission, StorageImportCollectionPermissionParts,
    StorageImportCollisionPolicy, StorageImportComputedField, StorageImportComputedFieldParts,
    StorageImportComputedFieldVisibility, StorageImportEventSink, StorageImportEventSinkKey,
    StorageImportEventSinkKeyParts, StorageImportEventSinkParts, StorageImportEventSubscription,
    StorageImportEventSubscriptionParts, StorageImportExportTemplate,
    StorageImportExportTemplateParts, StorageImportGroup, StorageImportGroupKey,
    StorageImportGroupKeyParts, StorageImportGroupMembership, StorageImportGroupMembershipParts,
    StorageImportGroupParts, StorageImportIdentityScope, StorageImportIdentityScopeKey,
    StorageImportIdentityScopeKeyParts, StorageImportIdentityScopeParts,
    StorageImportMembershipSource, StorageImportMembershipSourceParts, StorageImportMode,
    StorageImportObject, StorageImportObjectKey, StorageImportObjectKeyParts,
    StorageImportObjectParts, StorageImportObjectRelation, StorageImportObjectRelationParts,
    StorageImportOperation, StorageImportPermissionPolicy, StorageImportPlan,
    StorageImportPlanItem, StorageImportPreflight, StorageImportPreflightItem,
    StorageImportPrincipal, StorageImportPrincipalKey, StorageImportPrincipalKeyParts,
    StorageImportPrincipalParts, StorageImportPrincipalSubtype, StorageImportRemoteTarget,
    StorageImportRemoteTargetParts, StorageImportResult, StorageImportResultBuilder,
    StorageImportRevision, StorageImportTimestamps, StorageImportWriteCondition,
};
pub use inventory::{InventoryStorage, StorageInventoryCounts, StorageObjectCountByClass};
pub use metrics::{
    MetricsStorage, StorageEventMetricsSnapshot, StorageExportTemplateMetricIdentity,
    StorageInventoryGaugeSnapshot, StorageInventoryMetricsSnapshot, StorageTaskGaugeAge,
    StorageTaskGaugeCount, StorageTaskGaugeLastTerminal, StorageTaskGaugeSnapshot,
};
pub use mutation::{StorageAuditReceipt, StorageAuditReceipts, StorageMutationOutcome};
pub use object_aggregate::{
    ObjectAggregateAuthorizer, ObjectAggregateStorage, StorageComputedFieldSelector,
    StorageObjectAggregateAuthorization, StorageObjectAggregateAuthorizationCandidate,
    StorageObjectAggregateAuthorizationTarget, StorageObjectAggregateCursor,
    StorageObjectAggregateDimension, StorageObjectAggregateMeasure,
    StorageObjectAggregateMeasureField, StorageObjectAggregateMeasureOperation,
    StorageObjectAggregateMeasureState, StorageObjectAggregateMeasureValue,
    StorageObjectAggregatePage, StorageObjectAggregateQuery, StorageObjectAggregateQueryBuilder,
    StorageObjectAggregateRow, StorageObjectAggregateScalarField, StorageObjectAggregateSort,
    StorageObjectAggregateSourceBudget, StorageObjectAggregateSpec, StorageObjectAggregateTarget,
};
pub use operational::{
    EventHealthStorage, OperationalStateStorage, StorageEventDeliveryHealthSnapshot,
    StorageEventDeliveryStatusSnapshot, StorageEventFanoutSnapshot, StorageEventQueueSnapshot,
    StorageEventSinkHealthSnapshot, StorageEventSinkSnapshot,
    StorageEventSubscriptionHealthSnapshot, StorageOperationalExportTemplateAuditEntry,
    StorageOperationalExportTemplateHealth, StorageOperationalTaskActiveCounts,
    StorageOperationalTaskKindCounts, StorageOperationalTaskQueueSnapshot,
    StorageOperationalTaskStatusCounts, StorageOperationalTaskTerminalCounts,
    StorageReadinessSnapshot, TokenRetentionStorage,
};
pub use page::{
    MAX_STORAGE_CANDIDATE_PAGE_SIZE, StorageCandidatePage, StorageCandidatePageLimit, StoragePage,
    StoragePageParts,
};
pub use record::{StorageCollection, StorageObject, StorageRecordMetadata};
pub use relation_lifecycle::{
    ClassRelationStorage, ObjectRelationStorage, StorageClassRelationCreate,
    StorageClassRelationCreateBuilder, StorageClassRelationLabelsUpdate,
    StorageObjectRelationCreate, StorageObjectRelationCreateSelector,
    StorageObjectRelationEndpoint, StorageObjectRelationSelector, StoragePreparedClassRelation,
    StoragePreparedObjectRelation, StorageResolvedClassRelation, StorageResolvedObjectRelation,
};
pub use relation_query::{
    RelationQueryStorage, StorageBidirectionalRelatedObjectsQuery, StorageClassGraphRow,
    StorageClassRelation, StorageClassRelationParts, StorageGraphCapture, StorageGraphClass,
    StorageGraphObject, StorageGraphResource, StorageObjectGraphRow, StorageObjectRelation,
    StorageObjectRelationsTouchingIdsQuery, StorageRelatedDirection,
    StorageRelatedObjectForRootRow, StorageRelatedObjectIncludeRow,
    StorageRelatedObjectsForRootsQuery, StorageRelatedSort, StorageRelationGraphQuery,
    StorageRelationIdsQuery, StorageRelationListQuery, StorageRelationTouchingQuery,
};
pub use remote_target::{
    RemoteTargetStorage, StorageRemoteTarget, StorageRemoteTargetCreate,
    StorageRemoteTargetDefinition, StorageRemoteTargetDelete, StorageRemoteTargetHttpMethod,
    StorageRemoteTargetInvocation, StorageRemoteTargetListQuery, StorageRemoteTargetPatch,
    StorageRemoteTargetPatchParts, StorageRemoteTargetPolicy, StorageRemoteTargetSubjectType,
    StorageRemoteTargetTransport, StorageRemoteTargetTransportParts, StorageRemoteTargetUpdate,
};
pub use resource_lifecycle::{
    ClassStorage, CollectionStorage, ObjectStorage, StorageClass, StorageClassBuilder,
    StorageClassCreate, StorageClassCreateBuilder, StorageClassSchemaPolicy, StorageClassSelector,
    StorageClassUpdate, StorageClassUpdateBuilder, StorageCollectionCreate,
    StorageCollectionUpdate, StorageObjectCreate, StorageObjectDataPatch, StorageObjectSelector,
    StorageObjectUpdate, StorageObjectUpdateBuilder, StorageResolvedClass, StorageResolvedObject,
};
pub use restore::{
    RestoreStorage, StorageRestoreArtifactJob, StorageRestoreCompletion,
    StorageRestoreCoordinatorSnapshot, StorageRestoreDocumentMetadata, StorageRestoreDrainState,
    StorageRestoreFailure, StorageRestoreIdentityContext, StorageRestoreInitiator,
    StorageRestoreInitiatorParts, StorageRestoreInstance, StorageRestoreJobStatus,
    StorageRestoreJobSummary, StorageRestoreReplayApply, StorageRestoreStageArtifact,
    StorageRestoreStatus, StorageRestoreTimestamps, StorageRestoreTimestampsParts,
};
pub use task_control::{StorageTaskKind, StorageTaskStatus};
pub use task_execution::{
    StorageBackupTaskArtifact, StorageBackupTaskContent, StorageExportTaskArtifact,
    StorageExportTaskArtifactBuilder, StorageExportTaskArtifactContent,
    StorageExportTaskArtifactIdentity, StorageExportTaskArtifactReport, StorageOutputAvailability,
    StorageRemoteCallArtifactOutcome, StorageRemoteCallArtifactResponse,
    StorageRemoteCallArtifactTarget, StorageRemoteCallArtifactTargetParts,
    StorageRemoteCallTaskArtifact, StorageSchemaProfileArtifact, StorageTaskActiveStatus,
    StorageTaskActiveUpdate, StorageTaskClaim, StorageTaskClaimToken, StorageTaskCompletion,
    StorageTaskCompletionPayload, StorageTaskEventAppend, StorageTaskEventInput,
    StorageTaskFailure, StorageTaskLease, StorageTaskLeaseDuration, StorageTaskResultCounts,
    StorageTaskTerminalStatus, StorageTaskTerminalUpdate,
};
pub use task_execution::{
    StorageTaskCancellationChange, StorageTaskCancellationOutcome, StorageTaskCancellationRequest,
    StorageTaskExecutionAdmission, StorageTaskRemoteDispatch,
};
pub use task_queue::{
    StorageBackupOutput, StorageBackupOutputSummary, StorageExportOutput,
    StorageExportOutputBuilder, StorageExportOutputSummary, StorageImportTaskResult,
    StorageImportTaskResultBuilder, StorageTask, StorageTaskAccess, StorageTaskBuilder,
    StorageTaskChildListQuery, StorageTaskCreateRequest, StorageTaskCreateRequestBuilder,
    StorageTaskDurations, StorageTaskEvent, StorageTaskEventBuilder, StorageTaskOutputLookup,
    StorageTaskProgress, StorageTaskReadTarget, StorageTaskRemoteInvocation, StorageTaskReview,
    StorageTaskScopeSnapshot,
};
pub use task_search::StorageTaskListQuery;
pub use task_search::{StorageTaskSearch, TaskTimeRange};
pub use task_waiting::{
    StorageTaskCheckpoint, StorageTaskResumeOutcome, StorageTaskResumeRequest, StorageTaskWait,
    StorageTaskWaitRequest, StorageTaskWaitToken,
};
pub use telemetry::{StorageCapability, StorageObservation, StorageObserver};
pub use token_credentials::{
    MAX_TOKEN_HASH_KEYS, StorageAuthenticationCredential, StorageTokenDigest, StorageTokenFormat,
    StorageTokenHashAlgorithm, StorageTokenHashKeyId,
};
pub use transaction::{
    StorageTransaction, StorageTransactionFuture, TransactionStorage, TransactionalClassRelations,
    TransactionalClasses, TransactionalCollections, TransactionalObjectRelations,
    TransactionalObjects,
};
pub use unified_search::{
    StorageClassWithCollection, StorageClassWithCollectionBuilder, StorageResourceScope,
    StorageUnifiedSearchCandidate, StorageUnifiedSearchCursor, StorageUnifiedSearchQuery,
    StorageVisibility, UnifiedSearchStorage,
};
pub use validation::{StorageValidationError, StorageValidationErrorKind};
pub use worker_notifications::{
    StorageNotification, StorageNotificationListener, StorageNotificationShutdown,
    WorkerNotificationProvider,
};

use hubuum_domain::ResourceRevision;
use std::fmt;
pub use task_control::{
    StorageTaskCancellation, StorageTaskControl, StorageTaskExecutionObservation,
    StorageTaskExecutionPhase,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StorageErrorKind {
    /// The operation reached a cooperative cancellation checkpoint.
    TaskCancelled,
    /// The operation reached its persisted execution deadline.
    TaskDeadlineExceeded,
    /// The configured authorization provider could not answer safely.
    AuthorizationUnavailable,
    /// Caller-supplied storage input is malformed or outside its valid range.
    InvalidInput,
    /// The requested state conflicts with an existing durable state.
    Conflict,
    /// A retained idempotency key identifies a different request or task kind.
    IdempotencyConflict,
    /// A reviewed key still suppresses duplicates after its matching evidence was erased.
    IdempotencyKeyReserved,
    /// The adapter's persistence service or driver failed.
    Backend,
    /// The authenticated caller lacks the required permission.
    PermissionDenied,
    /// Hubuum or the adapter violated an internal invariant.
    Internal,
    /// The requested durable resource does not exist.
    NotFound,
    /// Caller-supplied content exceeds a documented storage limit.
    InputTooLarge,
    /// An optimistic revision precondition conflicts with the current row.
    RevisionConflict,
    /// A general conditional write precondition failed.
    PreconditionFailed,
    /// The operation is temporarily rejected by a configured rate limit.
    RateLimited,
    /// The storage service is temporarily unavailable.
    Unavailable,
    /// The operation requires an authenticated identity.
    AuthenticationRequired,
    ReauthenticationRequired,
    /// Well-formed domain content failed semantic validation.
    ValidationFailed,
}

impl StorageErrorKind {
    pub const ALL: [Self; 19] = [
        Self::TaskCancelled,
        Self::TaskDeadlineExceeded,
        Self::AuthorizationUnavailable,
        Self::InvalidInput,
        Self::Conflict,
        Self::IdempotencyConflict,
        Self::IdempotencyKeyReserved,
        Self::Backend,
        Self::PermissionDenied,
        Self::Internal,
        Self::NotFound,
        Self::InputTooLarge,
        Self::RevisionConflict,
        Self::PreconditionFailed,
        Self::RateLimited,
        Self::Unavailable,
        Self::AuthenticationRequired,
        Self::ReauthenticationRequired,
        Self::ValidationFailed,
    ];

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::TaskCancelled => "task_cancelled",
            Self::TaskDeadlineExceeded => "task_deadline_exceeded",
            Self::AuthorizationUnavailable => "authorization_unavailable",
            Self::InvalidInput => "invalid_input",
            Self::Conflict => "conflict",
            Self::IdempotencyConflict => "idempotency_key_conflict",
            Self::IdempotencyKeyReserved => "idempotency_key_reserved",
            Self::Backend => "backend",
            Self::PermissionDenied => "permission_denied",
            Self::Internal => "internal",
            Self::NotFound => "not_found",
            Self::InputTooLarge => "input_too_large",
            Self::RevisionConflict => "revision_conflict",
            Self::PreconditionFailed => "precondition_failed",
            Self::RateLimited => "rate_limited",
            Self::Unavailable => "unavailable",
            Self::AuthenticationRequired => "authentication_required",
            Self::ReauthenticationRequired => "reauthentication_required",
            Self::ValidationFailed => "validation_failed",
        }
    }

    #[must_use]
    pub const fn is_backend_failure(self) -> bool {
        matches!(
            self,
            Self::AuthorizationUnavailable | Self::Backend | Self::Internal | Self::Unavailable
        )
    }
}

/// Backend-neutral failure returned by storage capabilities.
///
/// The representation deliberately carries no Diesel, Actix, or application
/// error types. The application error layer owns transport-facing translation.
/// Messages must be safe to expose, but are diagnostic prose rather than stable
/// identifiers. Callers match [`StorageErrorKind`] and structured fields, never
/// message text.
#[derive(Debug, PartialEq, Eq)]
pub struct StorageError {
    kind: StorageErrorKind,
    message: String,
    current_revision: Option<ResourceRevision>,
    task_capacity: Option<TaskCapacityRejection>,
    api_request: Option<ApiRequestRejection>,
    history_policy_review: Option<HistoryPolicyReviewConflict>,
    history_population_gap: Option<Box<HistoryObjectPopulationGap>>,
    history_archive_budget: Option<Box<HistoryArchiveBudgetEvidence>>,
}

impl StorageError {
    /// Constructed only with prepared, bounded source evidence. Consumers must
    /// authorize it before projecting any budget outcome; it is never serialized.
    #[must_use]
    pub fn history_archive_capacity(evidence: HistoryArchiveBudgetEvidence) -> Self {
        let mut error = Self::input_too_large("History capture staging capacity exhausted");
        error.history_archive_budget = Some(Box::new(evidence));
        error
    }

    #[must_use]
    pub fn history_archive_budget_evidence(&self) -> Option<&HistoryArchiveBudgetEvidence> {
        self.history_archive_budget.as_deref()
    }

    /// Retained policy inputs must be authorized before projecting absence.
    /// Generic error translation deliberately remains unavailable.
    #[must_use]
    pub fn history_population_gap(evidence: HistoryObjectPopulationGap) -> Self {
        let mut error = Self::unavailable("Historical population requires retained authorization");
        error.history_population_gap = Some(Box::new(evidence));
        error
    }

    #[must_use]
    pub fn history_population_gap_evidence(&self) -> Option<&HistoryObjectPopulationGap> {
        self.history_population_gap.as_deref()
    }

    #[must_use]
    pub fn api_request(reason: ApiRequestRejection) -> Self {
        let kind = match reason {
            ApiRequestRejection::Deployment | ApiRequestRejection::Principal => {
                StorageErrorKind::RateLimited
            }
            ApiRequestRejection::InputBytes
            | ApiRequestRejection::Candidates
            | ApiRequestRejection::SourceBytes
            | ApiRequestRejection::OutputBytes => StorageErrorKind::InputTooLarge,
            ApiRequestRejection::DeadlineExceeded => StorageErrorKind::InvalidInput,
            ApiRequestRejection::IdentityUnavailable
            | ApiRequestRejection::ReconciliationRequired => StorageErrorKind::Unavailable,
        };
        let mut error = Self::new(kind, reason.as_str(), None);
        error.api_request = Some(reason);
        error
    }

    #[must_use]
    pub const fn api_request_rejection(&self) -> Option<ApiRequestRejection> {
        self.api_request
    }

    #[must_use]
    pub fn task_capacity(reason: TaskCapacityRejection) -> Self {
        let kind = if reason.is_unavailable() {
            StorageErrorKind::Unavailable
        } else {
            StorageErrorKind::RateLimited
        };
        let mut error = Self::new(kind, reason.as_str(), None);
        error.task_capacity = Some(reason);
        error
    }

    #[must_use]
    pub const fn task_capacity_rejection(&self) -> Option<TaskCapacityRejection> {
        self.task_capacity
    }
    #[must_use]
    pub fn task_stopped(reason: hubuum_task_core::TaskStopReason) -> Self {
        let kind = match reason {
            hubuum_task_core::TaskStopReason::Cancelled => StorageErrorKind::TaskCancelled,
            hubuum_task_core::TaskStopReason::DeadlineExceeded => {
                StorageErrorKind::TaskDeadlineExceeded
            }
        };
        Self::new(kind, reason.as_str(), None)
    }

    #[must_use]
    pub fn invalid_input(message: impl Into<String>) -> Self {
        Self::new(StorageErrorKind::InvalidInput, message, None)
    }

    #[must_use]
    pub fn history_policy_review(reason: HistoryPolicyReviewConflict) -> Self {
        let mut error = match reason {
            HistoryPolicyReviewConflict::InaccessiblePreview => Self::not_found(reason.as_str()),
            _ => Self::conflict(reason.as_str()),
        };
        error.history_policy_review = Some(reason);
        error
    }

    pub const fn history_policy_review_conflict(&self) -> Option<HistoryPolicyReviewConflict> {
        self.history_policy_review
    }

    #[must_use]
    pub fn conflict(message: impl Into<String>) -> Self {
        Self::new(StorageErrorKind::Conflict, message, None)
    }

    #[must_use]
    pub fn idempotency_conflict(message: impl Into<String>) -> Self {
        Self::new(StorageErrorKind::IdempotencyConflict, message, None)
    }

    #[must_use]
    pub fn idempotency_key_reserved(message: impl Into<String>) -> Self {
        Self::new(StorageErrorKind::IdempotencyKeyReserved, message, None)
    }

    #[must_use]
    pub fn authorization_unavailable(message: impl Into<String>) -> Self {
        Self::new(StorageErrorKind::AuthorizationUnavailable, message, None)
    }

    #[must_use]
    pub fn backend_failure(message: impl Into<String>) -> Self {
        Self::new(StorageErrorKind::Backend, message, None)
    }

    #[must_use]
    pub fn reauthentication_required() -> Self {
        Self::new(
            StorageErrorKind::ReauthenticationRequired,
            CREDENTIAL_APPROVAL_REQUIRED,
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
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(StorageErrorKind::NotFound, message, None)
    }

    #[must_use]
    pub fn input_too_large(message: impl Into<String>) -> Self {
        Self::new(StorageErrorKind::InputTooLarge, message, None)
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

    #[must_use]
    pub fn precondition_failed(
        message: impl Into<String>,
        current_revision: Option<ResourceRevision>,
    ) -> Self {
        Self::new(
            StorageErrorKind::PreconditionFailed,
            message,
            current_revision,
        )
    }

    #[must_use]
    pub fn rate_limited(message: impl Into<String>) -> Self {
        Self::new(StorageErrorKind::RateLimited, message, None)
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
    pub fn validation_failed(message: impl Into<String>) -> Self {
        Self::new(StorageErrorKind::ValidationFailed, message, None)
    }

    fn new(
        kind: StorageErrorKind,
        message: impl Into<String>,
        current_revision: Option<ResourceRevision>,
    ) -> Self {
        Self {
            kind,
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
    pub fn into_parts(
        self,
    ) -> (
        StorageErrorKind,
        String,
        Option<ResourceRevision>,
        Option<TaskCapacityRejection>,
    ) {
        (
            self.kind,
            self.message,
            self.current_revision,
            self.task_capacity,
        )
    }

    #[must_use]
    pub const fn kind(&self) -> StorageErrorKind {
        self.kind
    }

    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }

    #[must_use]
    pub const fn current_revision(&self) -> Option<ResourceRevision> {
        self.current_revision
    }
}

impl fmt::Display for StorageError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for StorageError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn storage_errors_keep_classification_and_revision_metadata() {
        let current_revision = ResourceRevision::new(2).unwrap();
        let error = StorageError::revision_conflict("stale resource", current_revision);

        assert_eq!(error.kind(), StorageErrorKind::RevisionConflict);
        assert_eq!(error.message(), "stale resource");
        assert_eq!(error.current_revision(), Some(current_revision));
        assert_eq!(
            error.into_parts(),
            (
                StorageErrorKind::RevisionConflict,
                "stale resource".to_string(),
                Some(current_revision),
                None,
            )
        );
    }
}

pub mod schema_evolution;
pub use schema_evolution::*;

pub use task_metadata::{
    StorageTaskDiscoveryState, StorageTaskMetadata, TaskExplicitTarget,
    TaskExportMissingDataPolicy, TaskExportScopeKind, TaskImportAtomicity,
    TaskImportCollisionPolicy, TaskImportPermissionPolicy, TaskMetadataDetails, TaskOutputMetadata,
    TaskOutputState,
};

mod task_discovery_search;
pub use task_discovery_search::{
    TaskDiscoveryPredicate, TaskDiscoverySearch, TaskRemoteSideEffectState,
};

pub use events::StorageEventDeliveryConfiguration;
