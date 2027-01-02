//! Generated-shape compile fixture for a downstream complete adapter.
//!
//! Keep implementations behavior-free: this file proves that all required
//! trait signatures are publicly implementable. Constructor coverage lives in
//! the sibling external adapter values fixture.

#![allow(unused_variables)]

use hubuum_domain::PrincipalIdentity;
use hubuum_domain::ResourceIdentity;
use hubuum_storage_core::StorageTaskReadTarget;
use hubuum_storage_core::artifacts::{DestinationId, TaskArtifactCleanup};
use hubuum_storage_core::{
    ArchiveCatalogWithdrawal, ArchiveCatalogWithdrawalOutcome, ArchiveErasureInspection,
    ArchiveSegmentRetirementOutcome, ArchiveSegmentRetirementRequest, ArchiveSurvivorCatalogBatch,
    ArchiveSurvivorHandoff, HistoryArchiveCatalogGeneration, HistoryArchiveDescriptor,
    HistoryWarmMigrationPublication,
};
use hubuum_storage_core::{
    HistoryArchiveKeyResolution, HistoryArchiveReadyResult, HistoryArchiveSubmissionKey,
};
use hubuum_storage_core::{
    HistoryArchivePathCheck, HistoryArchiveTimelineCheck, HistoryArchiveTimelineSnapshot,
    HistoryArchiveTimelineStage,
};
use hubuum_storage_core::{HistoryArchiveRetrievalAccess, HistoryArchiveRetrievalSnapshot};
use hubuum_storage_core::{
    HistoryExpiryTaskAdmission, HistoryExpiryTaskSubmission, HistoryPolicyReference,
    HistorySizeObservation, StorageTask, StorageTaskClaimRequest,
};
use hubuum_storage_core::{
    HistoryWarmMigrationSubmission, LifecycleDeliveryChange, LifecycleDeliverySlot,
};

use hubuum_domain::{InteractionBrowserBinding, InteractionDigest};
use hubuum_storage_core::StorageSecurityCandidateActivationOutcome;
use hubuum_storage_core::StorageTokenRevocations;
use hubuum_storage_core::StorageUpstreamRevocation;
use hubuum_storage_core::{
    DeletionAuditObservation, DeletionControlState, HotObjectHistoryCleanup,
    HotObjectHistoryDeletion, LifecycleAuditMembership, ProtectedErasureMembership,
    RuntimeRegistration, StorageExternalSyncFailure,
};
use hubuum_storage_core::{
    StorageInteractionAccess, StorageInteractionCommand, StorageInteractionComplete,
    StorageInteractionCompletion, StorageInteractionCreate, StorageInteractionOutcome,
    StorageInteractionView, StorageUpstreamClaim, StorageUpstreamClaimOutcome,
    StorageUpstreamRenewal, StorageUpstreamSession,
};

use hubuum_storage_core::LdapRefreshClaim;
use std::future::Future;
use std::pin::Pin;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use hubuum_domain::*;
use hubuum_events_core::*;
use hubuum_query::*;
use hubuum_storage_core::capabilities::{
    backend::*, common::*, events::*, identity::*, operational::*, queries::*, resources::*,
    workflows::*,
};
use uuid::Uuid;

#[derive(Clone)]
struct CompleteExternalAdapter;

#[async_trait]
impl HistoryLifecycleStorage for CompleteExternalAdapter {
    async fn observe_history_size(
        &self,
        policy: HistoryPolicyReference,
        actor: PrincipalIdentity,
    ) -> Result<HistorySizeObservation, StorageError> {
        fixture_result()
    }
    async fn reapply_history_expiry(
        &self,
        request: HistoryExpiryReapplication,
    ) -> Result<bool, StorageError> {
        fixture_result()
    }
    async fn submit_history_expiry_task(
        &self,
        request: HistoryExpiryTaskSubmission,
    ) -> Result<HistoryExpiryTaskAdmission, StorageError> {
        fixture_result()
    }
    async fn submit_history_warm_archive_task(
        &self,
        request: hubuum_storage_core::HistoryWarmArchiveSubmission,
    ) -> Result<HistoryExpiryTaskAdmission, StorageError> {
        fixture_result()
    }
    async fn discover_history_warm_archive_tasks(
        &self,
        destination: hubuum_storage_core::artifacts::DestinationId,
    ) -> Result<Vec<hubuum_storage_core::HistoryWarmArchiveSubmission>, StorageError> {
        fixture_result()
    }
    async fn recover_history_expiry_task(
        &self,
        batch: Uuid,
    ) -> Result<Option<StorageTask>, StorageError> {
        fixture_result()
    }
    async fn process_history_expiry_task(
        &self,
        request: HistoryExpiryTaskRequest,
    ) -> Result<HistoryExpiryTaskCheckpoint, StorageError> {
        fixture_result()
    }
    async fn admit_history_archive_execution(
        &self,
    ) -> Result<HistoryArchiveExecutionOwner, StorageError> {
        fixture_result()
    }
    async fn admit_history_publication(
        &self,
        kind: HistoryPublicationKind,
    ) -> Result<HistoryPublicationOwner, StorageError> {
        fixture_result()
    }
    async fn settle_history_publication(
        &self,
        settlement: HistoryPublicationSettlement,
    ) -> Result<(), StorageError> {
        fixture_result()
    }
    async fn admit_history_producer(
        &self,
        context: HistoryReadContext,
    ) -> Result<HistoryProducerOwner, StorageError> {
        fixture_result()
    }
    async fn settle_history_producer(
        &self,
        settlement: &HistoryProducerSettlement,
    ) -> Result<(), StorageError> {
        fixture_result()
    }
    async fn register_history_runtime(
        &self,
        isolation: Option<RuntimeIsolationDomain>,
    ) -> Result<RuntimeRegistration, StorageError> {
        fixture_result()
    }
    async fn scan_history_lifecycle(
        &self,
        scan: HistoryLifecycleScan,
    ) -> Result<HistoryLifecycleScanResult, StorageError> {
        fixture_result()
    }
    async fn admit_history_expiry(
        &self,
        request: HistoryExpiryAdmissionRequest,
    ) -> Result<HistoryExpiryAdmissionResult, StorageError> {
        fixture_result()
    }
    async fn recover_history_lifecycle(
        &self,
        recovery: HistoryLifecycleRecovery,
    ) -> Result<(), StorageError> {
        fixture_result()
    }
    async fn capture_history_lifecycle(&self) -> Result<HistoryLifecycleSnapshot, StorageError> {
        fixture_result()
    }
    async fn commit_history_lifecycle(
        &self,
        change: HistoryLifecycleControlChange,
    ) -> Result<HistoryLifecycleSnapshot, StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl ApiRequestAdmissionStorage for CompleteExternalAdapter {
    async fn api_request_policy(&self) -> Result<StorageApiRequestPolicy, StorageError> {
        fixture_result()
    }

    async fn replace_api_request_policy(
        &self,
        update: StorageApiRequestPolicyUpdate,
    ) -> Result<StorageApiRequestPolicy, StorageError> {
        fixture_result()
    }

    async fn admit_api_request(
        &self,
        principal: PrincipalId,
        class: ApiRequestClass,
        input_bytes: u64,
    ) -> Result<StorageApiRequestPermit, StorageError> {
        fixture_result()
    }

    async fn settle_api_request(
        &self,
        permit: StorageApiRequestPermit,
    ) -> Result<(), StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl DeletionControlStorage for CompleteExternalAdapter {
    async fn observe_deletion_checkpoint(
        &self,
        observation: DeletionAuditObservation,
    ) -> Result<DeletionControlState, StorageError> {
        fixture_result()
    }
    async fn register_runtime(&self) -> Result<RuntimeRegistration, StorageError> {
        fixture_result()
    }
    async fn unregister_runtime(
        &self,
        registration: RuntimeRegistration,
    ) -> Result<(), StorageError> {
        fixture_result()
    }
    async fn prepare_archive_erasure(
        &self,
        expected: DeletionControlState,
        intent: uuid::Uuid,
        targets: HistoryArchiveRewriteTargets,
        review: ArchiveErasureInspection,
    ) -> Result<DeletionControlState, StorageError> {
        fixture_result()
    }
    async fn observe_archive_survivors(
        &self,
        request: &ArchiveSurvivorHandoff,
    ) -> Result<ArchiveSurvivorCatalogBatch, StorageError> {
        fixture_result()
    }
    async fn handoff_archive_survivors(
        &self,
        request: ArchiveSurvivorHandoff,
        expected: HistoryArchiveCatalogGeneration,
        replacements: Vec<HistoryArchiveDescriptor>,
    ) -> Result<(), StorageError> {
        fixture_result()
    }
    async fn authorize_archive_segment_retirement(
        &self,
        request: ArchiveSegmentRetirementRequest,
    ) -> Result<ArchiveSegmentRetirementOutcome, StorageError> {
        fixture_result()
    }
    async fn withdraw_archive_catalogs(
        &self,
        request: ArchiveCatalogWithdrawal,
    ) -> Result<ArchiveCatalogWithdrawalOutcome, StorageError> {
        fixture_result()
    }
    async fn prepare_hot_object_history_deletion(
        &self,
        expected: DeletionControlState,
        request: HotObjectHistoryDeletion,
    ) -> Result<DeletionControlState, StorageError> {
        fixture_result()
    }
    async fn cleanup_hot_object_history(
        &self,
        request: HotObjectHistoryCleanup,
    ) -> Result<DeletionControlState, StorageError> {
        fixture_result()
    }
    async fn register_runtime_isolated(
        &self,
        isolation: Option<RuntimeIsolationDomain>,
    ) -> Result<RuntimeRegistration, StorageError> {
        fixture_result()
    }
    async fn capture_application_execution(
        &self,
        owner: Option<RuntimeOwner>,
    ) -> Result<StorageExecutionPermit, StorageError> {
        fixture_result()
    }
    async fn capture_application_execution_with_maintenance(
        &self,
        owner: Option<RuntimeOwner>,
    ) -> Result<ApplicationWorkAdmission, StorageError> {
        fixture_result()
    }

    async fn read_application_control(&self) -> Result<ApplicationControlState, StorageError> {
        fixture_result()
    }
    async fn acknowledge_runtime_drain(
        &self,
        owner: RuntimeOwner,
        fence: ApplicationFence,
    ) -> Result<(), StorageError> {
        fixture_result()
    }
    async fn reapply_deletion_decisions(
        &self,
        expected: DeletionControlState,
        fence: ApplicationFence,
        checkpoint: DeletionCheckpointIdentity,
    ) -> Result<ApplicationReapplication, StorageError> {
        fixture_result()
    }
    async fn release_application_exposure(
        &self,
        receipt: ApplicationExposureProof,
        checkpoint: DeletionCheckpointIdentity,
    ) -> Result<(), StorageError> {
        fixture_result()
    }
    async fn recover_application_control(
        &self,
        change: DeletionControlChange,
        isolation: RuntimeIsolationDomain,
    ) -> Result<ApplicationFence, StorageError> {
        fixture_result()
    }
    async fn capture_deletion_control(&self) -> Result<DeletionControlCapture, StorageError> {
        fixture_result()
    }
    async fn commit_deletion_control(
        &self,
        change: DeletionControlChange,
    ) -> Result<(), StorageError> {
        fixture_result()
    }
}

fn fixture_result<T>() -> Result<T, StorageError> {
    Err(StorageError::internal("external adapter compile fixture"))
}

#[async_trait]
impl CollectionStorage for CompleteExternalAdapter {
    async fn get_collection(&self, id: CollectionId) -> Result<StorageCollection, StorageError> {
        fixture_result()
    }

    async fn create_collection(
        &self,
        command: StorageCollectionCreate,
        context: &EventContext,
    ) -> Result<StorageMutationOutcome<StorageCollection>, StorageError> {
        fixture_result()
    }

    async fn update_collection(
        &self,
        id: CollectionId,
        changes: StorageCollectionUpdate,
        context: &EventContext,
    ) -> Result<StorageMutationOutcome<StorageCollection>, StorageError> {
        fixture_result()
    }

    async fn delete_collection(
        &self,
        id: CollectionId,
        context: &EventContext,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        fixture_result()
    }

    async fn list_collection_children(
        &self,
        id: CollectionId,
    ) -> Result<Vec<StorageCollection>, StorageError> {
        fixture_result()
    }

    async fn list_collection_ancestors(
        &self,
        id: CollectionId,
    ) -> Result<Vec<StorageCollection>, StorageError> {
        fixture_result()
    }

    async fn move_collection(
        &self,
        id: CollectionId,
        new_parent_id: CollectionId,
        context: &EventContext,
    ) -> Result<StorageMutationOutcome<StorageCollection>, StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl ClassStorage for CompleteExternalAdapter {
    async fn resolve_class(
        &self,
        selector: StorageClassSelector,
    ) -> Result<StorageResolvedClass, StorageError> {
        fixture_result()
    }

    async fn create_class(
        &self,
        command: StorageClassCreate,
        context: &EventContext,
    ) -> Result<StorageMutationOutcome<StorageClass>, StorageError> {
        fixture_result()
    }

    async fn update_class(
        &self,
        target: &StorageResolvedClass,
        changes: StorageClassUpdate,
        context: &EventContext,
    ) -> Result<StorageMutationOutcome<StorageClass>, StorageError> {
        fixture_result()
    }

    async fn delete_class(
        &self,
        target: &StorageResolvedClass,
        context: &EventContext,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        fixture_result()
    }

    async fn resolve_class_names(
        &self,
        class_ids: Vec<ClassId>,
    ) -> Result<Vec<(ClassId, String)>, StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl ObjectStorage for CompleteExternalAdapter {
    async fn get_object(&self, object_id: ObjectId) -> Result<StorageResolvedObject, StorageError> {
        fixture_result()
    }

    async fn resolve_object(
        &self,
        selector: StorageObjectSelector,
    ) -> Result<StorageResolvedObject, StorageError> {
        fixture_result()
    }

    async fn create_object(
        &self,
        class: &StorageResolvedClass,
        command: StorageObjectCreate,
        context: &EventContext,
    ) -> Result<StorageMutationOutcome<StorageObject>, StorageError> {
        fixture_result()
    }

    async fn update_object(
        &self,
        target: &StorageResolvedObject,
        changes: StorageObjectUpdate,
        context: &EventContext,
    ) -> Result<StorageMutationOutcome<StorageObject>, StorageError> {
        fixture_result()
    }

    async fn patch_object_data(
        &self,
        target: &StorageResolvedObject,
        patch: StorageObjectDataPatch,
        context: &EventContext,
    ) -> Result<StorageMutationOutcome<StorageObject>, StorageError> {
        fixture_result()
    }

    async fn delete_object(
        &self,
        target: &StorageResolvedObject,
        context: &EventContext,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        fixture_result()
    }

    async fn validate_object(&self, object: StorageObject) -> Result<(), StorageError> {
        fixture_result()
    }

    async fn validate_object_create(
        &self,
        command: StorageObjectCreate,
    ) -> Result<(), StorageError> {
        fixture_result()
    }

    async fn validate_object_update(
        &self,
        object_id: ObjectId,
        changes: StorageObjectUpdate,
    ) -> Result<(), StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl ClassRelationStorage for CompleteExternalAdapter {
    async fn prepare_class_relation(
        &self,
        command: StorageClassRelationCreate,
    ) -> Result<StoragePreparedClassRelation, StorageError> {
        fixture_result()
    }

    async fn resolve_class_relation(
        &self,
        id: ClassRelationId,
    ) -> Result<StorageResolvedClassRelation, StorageError> {
        fixture_result()
    }

    async fn create_class_relation(
        &self,
        prepared: &StoragePreparedClassRelation,
        context: &EventContext,
    ) -> Result<StorageMutationOutcome<StorageResolvedClassRelation>, StorageError> {
        fixture_result()
    }

    async fn update_class_relation_labels(
        &self,
        target: &StorageResolvedClassRelation,
        labels: StorageClassRelationLabelsUpdate,
        context: &EventContext,
    ) -> Result<StorageMutationOutcome<StorageResolvedClassRelation>, StorageError> {
        fixture_result()
    }

    async fn delete_class_relation(
        &self,
        target: &StorageResolvedClassRelation,
        context: &EventContext,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl ObjectRelationStorage for CompleteExternalAdapter {
    async fn prepare_object_relation(
        &self,
        selector: StorageObjectRelationCreateSelector,
    ) -> Result<StoragePreparedObjectRelation, StorageError> {
        fixture_result()
    }

    async fn resolve_object_relation(
        &self,
        selector: StorageObjectRelationSelector,
    ) -> Result<StorageResolvedObjectRelation, StorageError> {
        fixture_result()
    }

    async fn create_object_relation(
        &self,
        prepared: &StoragePreparedObjectRelation,
        context: &EventContext,
    ) -> Result<StorageMutationOutcome<StorageResolvedObjectRelation>, StorageError> {
        fixture_result()
    }

    async fn delete_object_relation(
        &self,
        target: &StorageResolvedObjectRelation,
        context: &EventContext,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl AuthenticationStorage for CompleteExternalAdapter {
    async fn create_auth_interaction(
        &self,
        request: StorageInteractionCreate,
    ) -> Result<StorageInteractionView, StorageError> {
        fixture_result()
    }
    async fn bind_auth_interaction_browser(
        &self,
        code: InteractionDigest,
        browser: InteractionBrowserBinding,
    ) -> Result<StorageInteractionOutcome, StorageError> {
        fixture_result()
    }
    async fn advance_auth_interaction(
        &self,
        command: StorageInteractionCommand,
    ) -> Result<StorageInteractionOutcome, StorageError> {
        fixture_result()
    }
    async fn complete_auth_interaction(
        &self,
        request: StorageInteractionComplete,
    ) -> Result<StorageInteractionCompletion, StorageError> {
        fixture_result()
    }
    async fn revoke_auth_interaction_session(
        &self,
        access: StorageInteractionAccess,
        context: EventContext,
    ) -> Result<
        StorageMutationOutcome<Option<hubuum_storage_core::StorageUpstreamSession>>,
        StorageError,
    > {
        fixture_result()
    }
    async fn purge_auth_interactions(&self, limit: usize) -> Result<usize, StorageError> {
        fixture_result()
    }

    async fn record_credential_creation(
        &self,
        token: TokenId,
        creation: hubuum_storage_core::StorageCredentialCreation,
    ) -> Result<(), StorageError> {
        fixture_result()
    }
    async fn observe_credential_source(
        &self,
        token: TokenId,
        source: hubuum_storage_core::ObservedSource,
        policy: hubuum_storage_core::CredentialActivityPolicy,
    ) -> Result<(), StorageError> {
        fixture_result()
    }
    async fn credential_activity(
        &self,
        query: hubuum_storage_core::StorageActivityQuery,
    ) -> Result<hubuum_storage_core::StorageCredentialActivity, StorageError> {
        fixture_result()
    }
    async fn purge_credential_sources(
        &self,
        policy: hubuum_storage_core::CredentialActivityPolicy,
        limit: usize,
    ) -> Result<usize, StorageError> {
        fixture_result()
    }

    async fn create_auth_session(
        &self,
        request: hubuum_storage_core::StorageSessionCreate,
    ) -> Result<
        hubuum_storage_core::StorageMutationOutcome<hubuum_storage_core::StorageSessionIssued>,
        StorageError,
    > {
        fixture_result()
    }
    async fn refresh_principal(
        &self,
        credential: hubuum_storage_core::RefreshCredential,
        client: hubuum_storage_core::SessionClientId,
    ) -> Result<hubuum_storage_core::RefreshPrincipal, StorageError> {
        fixture_result()
    }
    async fn rotate_auth_session(
        &self,
        request: hubuum_storage_core::StorageSessionRotate,
    ) -> Result<
        hubuum_storage_core::StorageMutationOutcome<hubuum_storage_core::StorageSessionRotation>,
        StorageError,
    > {
        fixture_result()
    }
    async fn revoke_auth_sessions(
        &self,
        target: hubuum_storage_core::SessionRevocation,
        context: hubuum_events_core::EventContext,
    ) -> Result<
        hubuum_storage_core::StorageMutationOutcome<hubuum_storage_core::StorageTokenRevocations>,
        StorageError,
    > {
        fixture_result()
    }
    async fn purge_auth_sessions(&self, limit: usize) -> Result<usize, StorageError> {
        fixture_result()
    }

    async fn authenticate_bearer_token(
        &self,
        attempt: StorageAuthenticationAttempt,
    ) -> Result<StorageAuthenticatedToken, StorageError> {
        fixture_result()
    }

    async fn get_authentication_identity(
        &self,
        principal_id: PrincipalId,
    ) -> Result<StorageAuthenticationIdentity, StorageError> {
        fixture_result()
    }

    async fn get_authentication_token_scope(
        &self,
        query: StorageAuthenticationTokenScopeQuery,
    ) -> Result<Option<StorageAuthenticationTokenScope>, StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl LocalIdentityCredentialStorage for CompleteExternalAdapter {
    async fn is_default_admin_bootstrap_required(&self) -> Result<bool, StorageError> {
        fixture_result()
    }

    async fn bootstrap_default_admin(
        &self,
        request: StorageDefaultAdminBootstrap,
    ) -> Result<bool, StorageError> {
        fixture_result()
    }

    async fn reset_local_password(
        &self,
        request: StorageLocalPasswordReset,
    ) -> Result<StorageMutationOutcome<usize>, StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl IdentityScopeStorage for CompleteExternalAdapter {
    async fn ensure_identity_scope(
        &self,
        request: StorageIdentityScopeEnsure,
    ) -> Result<StorageIdentityScope, StorageError> {
        fixture_result()
    }

    async fn resolve_identity_scope_name(
        &self,
        scope_id: IdentityScopeId,
    ) -> Result<String, StorageError> {
        fixture_result()
    }

    async fn resolve_identity_scope_names(
        &self,
        scope_ids: Vec<IdentityScopeId>,
    ) -> Result<Vec<(IdentityScopeId, String)>, StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl GroupMembershipStorage for CompleteExternalAdapter {
    async fn get_principal_group(
        &self,
        principal_id: PrincipalId,
        group_id: GroupId,
    ) -> Result<StoragePrincipalGroup, StorageError> {
        fixture_result()
    }

    async fn list_principal_groups(
        &self,
        query: StoragePrincipalGroupListQuery,
    ) -> Result<StoragePage<StorageIdentityGroup>, StorageError> {
        fixture_result()
    }

    async fn is_human_owner_group_member(
        &self,
        principal_id: PrincipalId,
        owner_group_id: GroupId,
    ) -> Result<bool, StorageError> {
        fixture_result()
    }

    async fn load_group_member_principals(
        &self,
        group_id: GroupId,
    ) -> Result<Vec<StoragePrincipal>, StorageError> {
        fixture_result()
    }

    async fn list_group_members(
        &self,
        group_id: GroupId,
        query_options: QueryOptions,
    ) -> Result<StoragePage<StorageGroupMember>, StorageError> {
        fixture_result()
    }

    async fn add_group_member(
        &self,
        principal_id: PrincipalId,
        group_id: GroupId,
        context: &EventContext,
    ) -> Result<StorageMutationOutcome<StoragePrincipalGroup>, StorageError> {
        fixture_result()
    }

    async fn remove_group_member(
        &self,
        principal_id: PrincipalId,
        group_id: GroupId,
        context: &EventContext,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl ServiceAccountStorage for CompleteExternalAdapter {
    async fn is_service_account_disabled(
        &self,
        principal_id: PrincipalId,
    ) -> Result<bool, StorageError> {
        fixture_result()
    }

    async fn get_service_account(
        &self,
        service_account_id: ServiceAccountId,
    ) -> Result<StorageServiceAccount, StorageError> {
        fixture_result()
    }

    async fn get_service_account_details(
        &self,
        service_account_id: ServiceAccountId,
    ) -> Result<StorageServiceAccountDetails, StorageError> {
        fixture_result()
    }

    async fn list_manageable_service_accounts(
        &self,
        query: StorageServiceAccountListQuery,
    ) -> Result<StoragePage<StorageServiceAccountListItem>, StorageError> {
        fixture_result()
    }

    async fn create_service_account(
        &self,
        request: StorageServiceAccountCreate,
    ) -> Result<StorageMutationOutcome<StorageServiceAccount>, StorageError> {
        fixture_result()
    }

    async fn update_service_account(
        &self,
        request: StorageServiceAccountUpdate,
    ) -> Result<StorageMutationOutcome<StorageServiceAccount>, StorageError> {
        fixture_result()
    }

    async fn disable_service_account(
        &self,
        request: StorageServiceAccountMutation,
    ) -> Result<StorageMutationOutcome<StorageServiceAccountDisableOutcome>, StorageError> {
        fixture_result()
    }

    async fn delete_service_account(
        &self,
        request: StorageServiceAccountMutation,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl ExternalIdentityStorage for CompleteExternalAdapter {
    async fn upstream_approval_session(
        &self,
        proof: FreshExternalAuthentication,
    ) -> Result<Option<hubuum_storage_core::StorageUpstreamApproval>, StorageError> {
        fixture_result()
    }
    async fn fail_upstream_renewal(
        &self,
        claim: StorageUpstreamClaim,
        failure: hubuum_storage_core::StorageUpstreamFailure,
    ) -> Result<(), StorageError> {
        fixture_result()
    }
    async fn claim_upstream_credential(
        &self,
        revision: ResourceRevision,
        principal: PrincipalId,
        observed_verification: Option<DateTime<Utc>>,
    ) -> Result<StorageUpstreamClaimOutcome, StorageError> {
        fixture_result()
    }
    async fn finish_upstream_renewal(
        &self,
        request: StorageUpstreamRenewal,
    ) -> Result<(), StorageError> {
        fixture_result()
    }
    async fn upstream_logout_credentials(
        &self,
        target: StorageUpstreamRevocation,
    ) -> Result<Vec<StorageUpstreamSession>, StorageError> {
        fixture_result()
    }
    async fn find_external_identity(
        &self,
        identity: hubuum_domain::ExternalIdentity,
    ) -> Result<Option<PrincipalId>, StorageError> {
        fixture_result()
    }

    async fn get_external_principal_state(
        &self,
        principal_id: PrincipalId,
    ) -> Result<Option<StorageExternalPrincipalState>, StorageError> {
        fixture_result()
    }

    async fn claim_ldap_refresh(
        &self,
        revision: ResourceRevision,
        principal: PrincipalId,
        observed: StorageExternalPrincipalState,
    ) -> Result<Option<LdapRefreshClaim>, StorageError> {
        fixture_result()
    }
    async fn finish_ldap_refresh(
        &self,
        claim: LdapRefreshClaim,
        result: Result<StorageExternalUserSync, StorageExternalSyncFailure>,
    ) -> Result<bool, StorageError> {
        fixture_result()
    }

    async fn record_external_sync_failure(
        &self,
        revision: ResourceRevision,
        principal_id: PrincipalId,
        failure: StorageExternalSyncFailure,
    ) -> Result<(), StorageError> {
        fixture_result()
    }

    async fn sync_external_user(
        &self,
        revision: ResourceRevision,
        request: StorageExternalUserSync,
    ) -> Result<StorageMutationOutcome<StorageSyncedHuman>, StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl UserStorage for CompleteExternalAdapter {
    async fn get_user(&self, id: UserId) -> Result<StorageUser, StorageError> {
        fixture_result()
    }

    async fn get_user_by_name(
        &self,
        identity_scope: String,
        name: String,
    ) -> Result<StorageUser, StorageError> {
        fixture_result()
    }

    async fn get_user_details(&self, id: UserId) -> Result<StorageUserDetails, StorageError> {
        fixture_result()
    }

    async fn list_users(
        &self,
        query: StorageUserListQuery,
    ) -> Result<StoragePage<StorageUserListItem>, StorageError> {
        fixture_result()
    }

    async fn create_user(
        &self,
        request: StorageUserCreate,
    ) -> Result<StorageMutationOutcome<StorageUser>, StorageError> {
        fixture_result()
    }

    async fn update_user(
        &self,
        request: StorageUserUpdate,
    ) -> Result<StorageMutationOutcome<StorageUser>, StorageError> {
        fixture_result()
    }

    async fn set_user_password(
        &self,
        request: StorageUserPasswordUpdate,
    ) -> Result<StorageMutationOutcome<usize>, StorageError> {
        fixture_result()
    }

    async fn delete_user(
        &self,
        request: StorageUserDelete,
    ) -> Result<StorageMutationOutcome<usize>, StorageError> {
        fixture_result()
    }

    async fn anonymize_user(
        &self,
        request: StorageUserAnonymize,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl TokenStorage for CompleteExternalAdapter {
    async fn create_credential_approval(
        &self,
        request: StorageCredentialApprovalCreate,
    ) -> Result<StorageMutationOutcome<StorageCredentialApprovalMetadata>, StorageError> {
        fixture_result()
    }
    async fn get_credential_approval(
        &self,
        id: i32,
    ) -> Result<StorageCredentialApprovalMetadata, StorageError> {
        fixture_result()
    }

    async fn list_retained_tokens(
        &self,
        query: StorageTokenListQuery,
    ) -> Result<StoragePage<StorageTokenMetadata>, StorageError> {
        fixture_result()
    }

    async fn token_key_usage(
        &self,
        observation: StorageTokenObservation,
    ) -> Result<Vec<StorageTokenKeyUsage>, StorageError> {
        fixture_result()
    }

    async fn create_token(
        &self,
        request: StorageTokenCreate,
    ) -> Result<StorageMutationOutcome<StorageTokenMetadata>, StorageError> {
        fixture_result()
    }

    async fn renew_token(
        &self,
        request: StorageTokenRenew,
    ) -> Result<StorageMutationOutcome<StorageTokenMetadata>, StorageError> {
        fixture_result()
    }

    async fn get_token_metadata(
        &self,
        principal_id: PrincipalId,
        token_id: TokenId,
        observation: StorageTokenObservation,
    ) -> Result<StorageTokenMetadata, StorageError> {
        fixture_result()
    }

    async fn load_token_metadata_by_ids(
        &self,
        token_ids: Vec<TokenId>,
        observation: StorageTokenObservation,
    ) -> Result<Vec<StorageTokenMetadata>, StorageError> {
        fixture_result()
    }

    async fn revoke_token(
        &self,
        request: StorageTokenRevoke,
    ) -> Result<StorageMutationOutcome<StorageTokenRevocations>, StorageError> {
        fixture_result()
    }

    async fn revoke_token_by_hash(
        &self,
        request: StorageTokenHashRevoke,
    ) -> Result<
        StorageMutationOutcome<Option<hubuum_storage_core::StorageUpstreamSession>>,
        StorageError,
    > {
        fixture_result()
    }

    async fn revoke_all_principal_tokens(
        &self,
        request: StoragePrincipalTokensRevoke,
    ) -> Result<StorageMutationOutcome<StorageTokenRevocations>, StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl AuthorizationDataStorage for CompleteExternalAdapter {
    async fn load_authorization_resources(
        &self,
        query: StorageAuthorizationResourcesQuery,
    ) -> Result<Vec<StorageAuthorizationResource>, StorageError> {
        fixture_result()
    }

    async fn get_authorization_principal(
        &self,
        principal_id: PrincipalId,
    ) -> Result<StorageAuthorizationPrincipal, StorageError> {
        fixture_result()
    }

    async fn is_authorization_principal_group_member(
        &self,
        query: StorageAuthorizationGroupMembershipQuery,
    ) -> Result<bool, StorageError> {
        fixture_result()
    }

    async fn list_authorization_classes(
        &self,
        query: StorageAuthorizationResourceIds,
    ) -> Result<Vec<StorageAuthorizationClassResource>, StorageError> {
        fixture_result()
    }

    async fn list_authorization_objects(
        &self,
        query: StorageAuthorizationResourceIds,
    ) -> Result<Vec<StorageAuthorizationObjectResource>, StorageError> {
        fixture_result()
    }

    async fn authorize_local_collection_batch(
        &self,
        queries: Vec<StorageAuthorizationCollectionAccessQuery>,
    ) -> Result<Vec<bool>, StorageError> {
        fixture_result()
    }

    async fn authorize_local_collection(
        &self,
        query: StorageAuthorizationCollectionAccessQuery,
    ) -> Result<bool, StorageError> {
        fixture_result()
    }

    async fn authorize_local_collections(
        &self,
        query: StorageAuthorizationCollectionsAccessQuery,
    ) -> Result<bool, StorageError> {
        fixture_result()
    }

    async fn list_local_authorized_collections(
        &self,
        query: StorageAuthorizationCollectionsQuery,
    ) -> Result<Vec<StorageAuthorizationCollection>, StorageError> {
        fixture_result()
    }

    async fn load_authorization_collection_candidates(
        &self,
        query: StorageAuthorizationCollectionCandidateQuery,
    ) -> Result<StorageCandidatePage<StorageAuthorizationCollection>, StorageError> {
        fixture_result()
    }

    async fn load_authorization_group_candidates(
        &self,
        query: StorageAuthorizationGroupCandidateQuery,
    ) -> Result<StorageCandidatePage<StorageAuthorizationGroup>, StorageError> {
        fixture_result()
    }

    async fn get_authorization_policy_snapshot(
        &self,
    ) -> Result<Vec<StorageAuthorizationPolicySnapshotRow>, StorageError> {
        fixture_result()
    }

    async fn list_local_collection_grants(
        &self,
        query: StorageAuthorizationCollectionGrantListQuery,
    ) -> Result<StoragePage<StorageAuthorizationGroupGrant>, StorageError> {
        fixture_result()
    }

    async fn get_local_collection_grant(
        &self,
        key: StorageAuthorizationGrantKey,
    ) -> Result<Option<StorageAuthorizationGrant>, StorageError> {
        fixture_result()
    }

    async fn get_local_collection_permission_set(
        &self,
        query: StorageAuthorizationPermissionSetQuery,
    ) -> Result<StorageAuthorizationPermissionSet, StorageError> {
        fixture_result()
    }

    async fn apply_local_collection_grant(
        &self,
        mutation: StorageAuthorizationGrantMutation,
    ) -> Result<StorageMutationOutcome<StorageAuthorizationGrant>, StorageError> {
        fixture_result()
    }

    async fn revoke_local_collection_grant(
        &self,
        mutation: StorageAuthorizationGrantMutation,
    ) -> Result<StorageMutationOutcome<StorageAuthorizationGrant>, StorageError> {
        fixture_result()
    }

    async fn revoke_all_local_collection_grants(
        &self,
        request: StorageAuthorizationGrantDelete,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl CatalogStorage for CompleteExternalAdapter {
    async fn list_collections(
        &self,
        query: StorageCatalogListQuery,
    ) -> Result<StoragePage<StorageCollection>, StorageError> {
        fixture_result()
    }

    async fn list_classes(
        &self,
        query: StorageCatalogListQuery,
    ) -> Result<StoragePage<StorageClassWithCollection>, StorageError> {
        fixture_result()
    }

    async fn list_objects(
        &self,
        query: StorageCatalogListQuery,
    ) -> Result<StoragePage<StorageObject>, StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl ComputedFieldStorage for CompleteExternalAdapter {
    async fn get_computed_field_state(
        &self,
        class_id: ClassId,
    ) -> Result<StorageClassComputationState, StorageError> {
        fixture_result()
    }

    async fn list_shared_computed_fields(
        &self,
        class_id: ClassId,
    ) -> Result<Vec<StorageComputedFieldDefinition>, StorageError> {
        fixture_result()
    }

    async fn list_personal_computed_fields(
        &self,
        query: StoragePersonalComputedFieldListQuery,
    ) -> Result<StoragePage<StorageComputedFieldDefinition>, StorageError> {
        fixture_result()
    }

    async fn get_computed_field(
        &self,
        definition_id: ComputedFieldDefinitionId,
    ) -> Result<StorageComputedFieldDefinition, StorageError> {
        fixture_result()
    }

    async fn create_shared_computed_field(
        &self,
        request: StorageSharedComputedFieldCreate,
    ) -> Result<StorageMutationOutcome<StorageComputedFieldMutation>, StorageError> {
        fixture_result()
    }

    async fn update_shared_computed_field(
        &self,
        request: StorageSharedComputedFieldUpdate,
    ) -> Result<StorageMutationOutcome<StorageComputedFieldMutation>, StorageError> {
        fixture_result()
    }

    async fn delete_shared_computed_field(
        &self,
        request: StorageSharedComputedFieldDelete,
    ) -> Result<StorageMutationOutcome<StorageClassComputationState>, StorageError> {
        fixture_result()
    }

    async fn create_personal_computed_field(
        &self,
        request: StoragePersonalComputedFieldCreate,
    ) -> Result<StorageMutationOutcome<StorageComputedFieldDefinition>, StorageError> {
        fixture_result()
    }

    async fn update_personal_computed_field(
        &self,
        request: StoragePersonalComputedFieldUpdate,
    ) -> Result<StorageMutationOutcome<StorageComputedFieldDefinition>, StorageError> {
        fixture_result()
    }

    async fn delete_personal_computed_field(
        &self,
        request: StoragePersonalComputedFieldDelete,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        fixture_result()
    }

    async fn request_computed_field_rebuild(
        &self,
        request: StorageComputedFieldRebuildRequest,
    ) -> Result<StorageClassComputationState, StorageError> {
        fixture_result()
    }

    async fn execute_computed_field_rebuild(
        &self,
        lease: StorageTaskLease,
    ) -> Result<StorageTask, StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl ComputedObjectStorage for CompleteExternalAdapter {
    async fn list_computed_objects(
        &self,
        query: StorageComputedObjectListQuery,
    ) -> Result<StorageComputedObjectPage, StorageError> {
        fixture_result()
    }

    async fn enrich_objects_with_computed(
        &self,
        query: StorageComputedObjectEnrichmentQuery,
    ) -> Result<Vec<StorageComputedObject>, StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl ObjectAggregateStorage for CompleteExternalAdapter {
    async fn aggregate_objects(
        &self,
        query: StorageObjectAggregateQuery,
        authorization: StorageObjectAggregateAuthorization<'_>,
    ) -> Result<StorageObjectAggregatePage, StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl RelationQueryStorage for CompleteExternalAdapter {
    async fn list_class_relations(
        &self,
        query: StorageRelationListQuery,
    ) -> Result<StoragePage<StorageClassRelation>, StorageError> {
        fixture_result()
    }

    async fn list_object_relations(
        &self,
        query: StorageRelationListQuery,
    ) -> Result<StoragePage<StorageObjectRelation>, StorageError> {
        fixture_result()
    }

    async fn list_class_relations_touching(
        &self,
        query: StorageRelationTouchingQuery,
    ) -> Result<StoragePage<StorageClassRelation>, StorageError> {
        fixture_result()
    }

    async fn list_object_relations_touching(
        &self,
        query: StorageRelationTouchingQuery,
    ) -> Result<StoragePage<StorageObjectRelation>, StorageError> {
        fixture_result()
    }

    async fn list_class_relations_touching_ids(
        &self,
        query: StorageRelationIdsQuery,
    ) -> Result<Vec<StorageClassRelation>, StorageError> {
        fixture_result()
    }

    async fn list_class_relations_between_ids(
        &self,
        query: StorageRelationIdsQuery,
    ) -> Result<Vec<StorageClassRelation>, StorageError> {
        fixture_result()
    }

    async fn list_object_relations_touching_ids(
        &self,
        query: StorageObjectRelationsTouchingIdsQuery,
    ) -> Result<Vec<StorageObjectRelation>, StorageError> {
        fixture_result()
    }

    async fn list_object_relations_between_ids(
        &self,
        query: StorageRelationIdsQuery,
    ) -> Result<Vec<StorageObjectRelation>, StorageError> {
        fixture_result()
    }

    async fn list_related_classes(
        &self,
        query: StorageRelationGraphQuery,
    ) -> Result<StoragePage<StorageClassGraphRow>, StorageError> {
        fixture_result()
    }

    async fn list_related_objects(
        &self,
        query: StorageRelationGraphQuery,
    ) -> Result<StoragePage<StorageObjectGraphRow>, StorageError> {
        fixture_result()
    }

    async fn list_related_objects_for_roots(
        &self,
        query: StorageRelatedObjectsForRootsQuery,
    ) -> Result<Vec<StorageRelatedObjectIncludeRow>, StorageError> {
        fixture_result()
    }

    async fn list_bidirectionally_related_objects_for_roots(
        &self,
        query: StorageBidirectionalRelatedObjectsQuery,
    ) -> Result<Vec<StorageRelatedObjectForRootRow>, StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl AuditEventStorage for CompleteExternalAdapter {
    async fn read_archive_movement_membership(
        &self,
        event: Uuid,
        scope: StorageHistoryCollectionScope,
    ) -> Result<Option<LifecycleAuditMembership>, StorageError> {
        fixture_result()
    }

    async fn read_protected_erasure_membership(
        &self,
        event: Uuid,
    ) -> Result<Option<ProtectedErasureMembership>, StorageError> {
        fixture_result()
    }

    async fn list_audit_events(
        &self,
        query: StorageAuditEventListQuery,
    ) -> Result<StoragePage<StorageAuditEvent>, StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl EventConfigurationStorage for CompleteExternalAdapter {
    async fn resolve_event_sink_use(
        &self,
        collection_id: CollectionId,
        sink_id: EventSinkId,
    ) -> Result<StorageAuthorizedEventSink, StorageError> {
        fixture_result()
    }
    async fn list_event_sink_collections(
        &self,
        sink_id: EventSinkId,
    ) -> Result<Vec<CollectionId>, StorageError> {
        fixture_result()
    }
    async fn change_event_sink_grant(
        &self,
        request: StorageEventSinkGrantChange,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        fixture_result()
    }

    async fn count_enabled_event_sinks(&self) -> Result<i64, StorageError> {
        fixture_result()
    }

    async fn list_event_sinks(
        &self,
        query: StorageEventSinkListQuery,
    ) -> Result<StoragePage<StorageEventSink>, StorageError> {
        fixture_result()
    }

    async fn get_event_sink(&self, sink_id: EventSinkId) -> Result<StorageEventSink, StorageError> {
        fixture_result()
    }

    async fn create_event_sink(
        &self,
        request: StorageEventSinkCreate,
    ) -> Result<StorageMutationOutcome<StorageEventSink>, StorageError> {
        fixture_result()
    }

    async fn update_event_sink(
        &self,
        request: StorageEventSinkUpdate,
    ) -> Result<StorageMutationOutcome<StorageEventSink>, StorageError> {
        fixture_result()
    }

    async fn delete_event_sink(
        &self,
        request: StorageEventSinkDelete,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        fixture_result()
    }

    async fn list_event_subscriptions(
        &self,
        query: StorageEventSubscriptionListQuery,
    ) -> Result<StoragePage<StorageEventSubscription>, StorageError> {
        fixture_result()
    }

    async fn get_event_subscription(
        &self,
        scope: hubuum_events_core::EventSubscriptionScope,
        subscription_id: EventSubscriptionId,
    ) -> Result<StorageEventSubscription, StorageError> {
        fixture_result()
    }

    async fn create_event_subscription(
        &self,
        request: StorageEventSubscriptionCreate,
    ) -> Result<StorageMutationOutcome<StorageEventSubscription>, StorageError> {
        fixture_result()
    }

    async fn update_event_subscription(
        &self,
        request: StorageEventSubscriptionUpdate,
    ) -> Result<StorageMutationOutcome<StorageEventSubscription>, StorageError> {
        fixture_result()
    }

    async fn delete_event_subscription(
        &self,
        request: StorageEventSubscriptionDelete,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl EventDeliveryAdministrationStorage for CompleteExternalAdapter {
    async fn load_event_notification(
        &self,
        selection: StorageEventNotificationSelection,
    ) -> Result<StorageEventNotificationInput, StorageError> {
        fixture_result()
    }
    async fn enqueue_event_notification_test(
        &self,
        selection: StorageEventNotificationSelection,
        context: EventContext,
    ) -> Result<StorageMutationOutcome<StorageEventDelivery>, StorageError> {
        fixture_result()
    }

    async fn list_event_deliveries(
        &self,
        query: StorageEventDeliveryListQuery,
    ) -> Result<StoragePage<StorageEventDelivery>, StorageError> {
        fixture_result()
    }

    async fn get_event_delivery(
        &self,
        delivery_id: EventDeliveryId,
    ) -> Result<StorageEventDelivery, StorageError> {
        fixture_result()
    }

    async fn release_event_delivery_for_retry(
        &self,
        delivery_id: EventDeliveryId,
    ) -> Result<StorageEventDelivery, StorageError> {
        fixture_result()
    }

    async fn mark_event_delivery_dead(
        &self,
        delivery_id: EventDeliveryId,
    ) -> Result<StorageEventDelivery, StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl EventDeliveryWorkerStorage for CompleteExternalAdapter {
    async fn finish_event_delivery(
        &self,
        claim: &StorageEventDeliveryClaim,
        disposition: StorageEventDeliveryDisposition,
    ) -> Result<(), StorageError> {
        fixture_result()
    }

    async fn claim_event_delivery_batch(
        &self,
        settings: hubuum_domain::EventDeliverySettings,
    ) -> Result<StorageEventDeliveryBatch, StorageError> {
        fixture_result()
    }

    async fn begin_event_delivery(
        &self,
        claim: &StorageEventDeliveryClaim,
    ) -> Result<Option<StorageEventDeliveryLease>, StorageError> {
        fixture_result()
    }

    async fn mark_event_delivery_succeeded(
        &self,
        claim: &StorageEventDeliveryClaim,
    ) -> Result<(), StorageError> {
        fixture_result()
    }

    async fn mark_event_delivery_failed(
        &self,
        claim: &StorageEventDeliveryClaim,
        settings: hubuum_domain::EventDeliverySettings,
        error: &str,
    ) -> Result<(), StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl EventFanoutStorage for CompleteExternalAdapter {
    async fn change_lifecycle_delivery(
        &self,
        _subscription: ResourceIdentity,
        _change: LifecycleDeliveryChange,
    ) -> Result<(), StorageError> {
        fixture_result()
    }
    async fn lifecycle_delivery_slot(
        &self,
        _subscription: ResourceIdentity,
    ) -> Result<Option<LifecycleDeliverySlot>, StorageError> {
        fixture_result()
    }

    async fn process_event_fanout_batch(
        &self,
        settings: EventFanoutSettings,
    ) -> Result<StorageEventFanoutOutcome, StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl EventHealthStorage for CompleteExternalAdapter {
    async fn get_event_delivery_health(
        &self,
    ) -> Result<StorageEventDeliveryHealthSnapshot, StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl EventRetentionStorage for CompleteExternalAdapter {
    async fn claim_event_retention_batch(
        &self,
        settings: EventRetentionSettings,
    ) -> Result<Option<StorageEventRetentionBatch>, StorageError> {
        fixture_result()
    }

    async fn complete_event_retention_batch(
        &self,
        batch_id: StorageEventRetentionBatchId,
    ) -> Result<StorageEventRetentionSummary, StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl HistoryStorage for CompleteExternalAdapter {
    async fn get_computed_field_history(
        &self,
        query: StorageComputedFieldHistoryQuery,
    ) -> Result<Option<StorageHistoricalComputedFields>, StorageError> {
        fixture_result()
    }
    async fn list_relation_history(
        &self,
        query: StorageRelationHistoryQuery,
    ) -> Result<StoragePage<StorageRelationHistoryEntry>, StorageError> {
        fixture_result()
    }

    async fn list_history_markers(
        &self,
        query: StorageHistoryNavigationQuery,
    ) -> Result<StoragePage<StorageHistoryMarker>, StorageError> {
        let _ = query;
        Err(StorageError::internal("compile-only adapter"))
    }

    async fn get_history_entry(
        &self,
        query: StorageHistoryEntryQuery,
    ) -> Result<Option<StorageHistoryEntry>, StorageError> {
        let _ = query;
        Err(StorageError::internal("compile-only adapter"))
    }

    async fn resolve_history_principal_names(
        &self,
        principal_ids: Vec<PrincipalIdentity>,
    ) -> Result<Vec<StorageHistoryPrincipalName>, StorageError> {
        fixture_result()
    }

    async fn list_collection_history(
        &self,
        query: StorageHistoryListQuery,
    ) -> Result<StoragePage<StorageCollectionHistoryRecord>, StorageError> {
        fixture_result()
    }

    async fn get_collection_history_as_of(
        &self,
        query: StorageHistoryAsOfQuery,
    ) -> Result<Option<StorageCollectionHistoryRecord>, StorageError> {
        fixture_result()
    }

    async fn list_class_history(
        &self,
        query: StorageHistoryListQuery,
    ) -> Result<StoragePage<StorageClassHistoryRecord>, StorageError> {
        fixture_result()
    }

    async fn get_class_history_as_of(
        &self,
        query: StorageHistoryAsOfQuery,
    ) -> Result<Option<StorageClassHistoryRecord>, StorageError> {
        fixture_result()
    }

    async fn list_object_history(
        &self,
        query: StorageObjectHistoryListQuery,
    ) -> Result<StoragePage<StorageObjectHistoryRecord>, StorageError> {
        fixture_result()
    }

    async fn list_class_objects_as_of(
        &self,
        query: StorageClassObjectsAsOfQuery,
    ) -> Result<StoragePage<StorageObjectHistoryRecord>, StorageError> {
        fixture_result()
    }

    async fn list_object_history_by_name(
        &self,
        query: StorageObjectHistoryNameQuery,
    ) -> Result<StoragePage<StorageObjectHistoryRecord>, StorageError> {
        fixture_result()
    }

    async fn get_object_history_as_of(
        &self,
        query: StorageObjectHistoryAsOfQuery,
    ) -> Result<Option<StorageObjectHistoryRecord>, StorageError> {
        fixture_result()
    }

    async fn list_export_template_history(
        &self,
        query: StorageHistoryListQuery,
    ) -> Result<StoragePage<StorageExportTemplateHistoryRecord>, StorageError> {
        fixture_result()
    }

    async fn get_export_template_history_as_of(
        &self,
        query: StorageHistoryAsOfQuery,
    ) -> Result<Option<StorageExportTemplateHistoryRecord>, StorageError> {
        fixture_result()
    }

    async fn list_remote_target_history(
        &self,
        query: StorageHistoryListQuery,
    ) -> Result<StoragePage<StorageRemoteTargetHistoryRecord>, StorageError> {
        fixture_result()
    }

    async fn get_remote_target_history_as_of(
        &self,
        query: StorageHistoryAsOfQuery,
    ) -> Result<Option<StorageRemoteTargetHistoryRecord>, StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl InventoryStorage for CompleteExternalAdapter {
    async fn get_inventory_counts(&self) -> Result<StorageInventoryCounts, StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl MetricsStorage for CompleteExternalAdapter {
    async fn get_inventory_metrics_snapshot(
        &self,
    ) -> Result<StorageInventoryGaugeSnapshot, StorageError> {
        fixture_result()
    }

    async fn get_task_metrics_snapshot(&self) -> Result<StorageTaskGaugeSnapshot, StorageError> {
        fixture_result()
    }

    async fn get_event_metrics_snapshot(
        &self,
    ) -> Result<StorageEventMetricsSnapshot, StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl OperationalStateStorage for CompleteExternalAdapter {
    async fn get_readiness_snapshot(&self) -> Result<StorageReadinessSnapshot, StorageError> {
        fixture_result()
    }

    async fn get_maintenance_state(&self) -> Result<MaintenanceState, StorageError> {
        fixture_result()
    }

    async fn get_task_queue_snapshot(
        &self,
    ) -> Result<StorageOperationalTaskQueueSnapshot, StorageError> {
        fixture_result()
    }

    async fn load_export_template_health(
        &self,
    ) -> Result<Vec<StorageOperationalExportTemplateHealth>, StorageError> {
        fixture_result()
    }

    async fn load_export_templates_for_audit(
        &self,
    ) -> Result<Vec<StorageOperationalExportTemplateAuditEntry>, StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl TokenRetentionStorage for CompleteExternalAdapter {
    async fn purge_expired_tokens(
        &self,
        settings: TokenRetentionSettings,
    ) -> Result<usize, StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl UnifiedSearchStorage for CompleteExternalAdapter {
    async fn search_collections(
        &self,
        query: StorageUnifiedSearchQuery,
    ) -> Result<StorageCandidatePage<StorageUnifiedSearchCandidate<StorageCollection>>, StorageError>
    {
        fixture_result()
    }

    async fn search_classes(
        &self,
        query: StorageUnifiedSearchQuery,
    ) -> Result<
        StorageCandidatePage<StorageUnifiedSearchCandidate<StorageClassWithCollection>>,
        StorageError,
    > {
        fixture_result()
    }

    async fn search_objects(
        &self,
        query: StorageUnifiedSearchQuery,
    ) -> Result<StorageCandidatePage<StorageUnifiedSearchCandidate<StorageObject>>, StorageError>
    {
        fixture_result()
    }
}

#[async_trait]
impl GroupStorage for CompleteExternalAdapter {
    async fn list_groups(
        &self,
        query: StorageGroupListQuery,
    ) -> Result<StoragePage<StorageIdentityGroup>, StorageError> {
        fixture_result()
    }

    async fn get_group(&self, group_id: GroupId) -> Result<StorageIdentityGroup, StorageError> {
        fixture_result()
    }

    async fn resolve_group_identity_scope_name(
        &self,
        group_id: GroupId,
    ) -> Result<String, StorageError> {
        fixture_result()
    }

    async fn create_group(
        &self,
        command: StorageGroupCreate,
        context: &EventContext,
    ) -> Result<crate::StorageMutationOutcome<StorageIdentityGroup>, StorageError> {
        fixture_result()
    }

    async fn update_group(
        &self,
        group_id: GroupId,
        update: StorageGroupUpdate,
        context: &EventContext,
    ) -> Result<crate::StorageMutationOutcome<StorageIdentityGroup>, StorageError> {
        fixture_result()
    }

    async fn delete_group(
        &self,
        group_id: GroupId,
        context: &EventContext,
    ) -> Result<crate::StorageMutationOutcome<usize>, StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl PrincipalStorage for CompleteExternalAdapter {
    async fn get_principal(
        &self,
        principal_id: PrincipalId,
    ) -> Result<StoragePrincipal, StorageError> {
        fixture_result()
    }

    async fn get_principal_settings(
        &self,
        principal_id: PrincipalId,
    ) -> Result<StoragePrincipalSettings, StorageError> {
        fixture_result()
    }

    async fn update_principal_settings(
        &self,
        principal_id: PrincipalId,
        mutation: StoragePrincipalSettingsMutation,
        context: &EventContext,
    ) -> Result<crate::StorageMutationOutcome<StoragePrincipalSettings>, StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl CollectionAuthorizationQueryStorage for CompleteExternalAdapter {
    async fn load_principal_collection_permissions(
        &self,
        query: StorageAuthorizationPrincipalCollectionQuery,
    ) -> Result<Vec<StorageAuthorizationGroupGrant>, StorageError> {
        fixture_result()
    }

    async fn list_all_principal_collection_permissions(
        &self,
        principal_id: PrincipalId,
    ) -> Result<Vec<StorageAuthorizationPolicySnapshotRow>, StorageError> {
        fixture_result()
    }

    async fn list_principal_collection_permissions(
        &self,
        query: StorageAuthorizationPrincipalCollectionPageQuery,
    ) -> Result<StoragePage<StorageAuthorizationGroupGrant>, StorageError> {
        fixture_result()
    }

    async fn list_effective_principal_collection_permissions(
        &self,
        query: StorageAuthorizationPrincipalCollectionQuery,
    ) -> Result<Vec<StorageAuthorizationEffectiveGroupGrant>, StorageError> {
        fixture_result()
    }

    async fn list_visible_collections(
        &self,
        query: StorageAuthorizationCollectionVisibilityQuery,
    ) -> Result<Vec<StorageAuthorizationCollection>, StorageError> {
        fixture_result()
    }

    async fn has_group_collection_permission(
        &self,
        query: StorageAuthorizationGroupCollectionQuery,
    ) -> Result<bool, StorageError> {
        fixture_result()
    }

    async fn list_effective_group_collection_permissions(
        &self,
        collection_id: CollectionId,
        group_id: GroupId,
    ) -> Result<Vec<StorageAuthorizationEffectiveGroupGrant>, StorageError> {
        fixture_result()
    }

    async fn load_groups_with_collection_permission(
        &self,
        query: StorageAuthorizationCollectionGroupsQuery,
    ) -> Result<Vec<StorageAuthorizationGroup>, StorageError> {
        fixture_result()
    }

    async fn list_groups_with_collection_permission(
        &self,
        query: StorageAuthorizationCollectionGroupsPageQuery,
    ) -> Result<StoragePage<StorageAuthorizationGroup>, StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl RemoteTargetStorage for CompleteExternalAdapter {
    async fn get_remote_target(
        &self,
        target_id: RemoteTargetId,
    ) -> Result<StorageRemoteTarget, StorageError> {
        fixture_result()
    }

    async fn list_remote_targets(
        &self,
        query: StorageRemoteTargetListQuery,
    ) -> Result<StoragePage<StorageRemoteTarget>, StorageError> {
        fixture_result()
    }

    async fn create_remote_target(
        &self,
        request: StorageRemoteTargetCreate,
    ) -> Result<StorageMutationOutcome<StorageRemoteTarget>, StorageError> {
        fixture_result()
    }

    async fn update_remote_target(
        &self,
        request: StorageRemoteTargetUpdate,
    ) -> Result<StorageMutationOutcome<StorageRemoteTarget>, StorageError> {
        fixture_result()
    }

    async fn delete_remote_target(
        &self,
        request: StorageRemoteTargetDelete,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        fixture_result()
    }

    async fn record_remote_target_invocation(
        &self,
        request: StorageRemoteTargetInvocation,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl TaskCapacityStorage for CompleteExternalAdapter {
    async fn initialize_task_policy(
        &self,
        policy: TaskAdmissionPolicy,
    ) -> Result<StorageTaskPolicy, StorageError> {
        fixture_result()
    }
    async fn task_policy(&self) -> Result<StorageTaskPolicy, StorageError> {
        fixture_result()
    }
    async fn replace_task_policy(
        &self,
        update: StorageTaskPolicyUpdate,
    ) -> Result<StorageTaskPolicy, StorageError> {
        fixture_result()
    }
    async fn task_capacity_snapshot(&self) -> Result<StorageTaskCapacitySnapshot, StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl TaskRetentionStorage for CompleteExternalAdapter {
    async fn prepare_expired_task_outputs(
        &self,
        selection: TaskPurgeSelection,
    ) -> Result<Option<TaskPurgeTicket>, StorageError> {
        fixture_result()
    }
    async fn read_task_receipt_activation(&self) -> Result<TaskReceiptActivation, StorageError> {
        fixture_result()
    }
    async fn list_pending_task_admissions(
        &self,
        limit: u32,
    ) -> Result<Vec<TaskAdmissionTicket>, StorageError> {
        fixture_result()
    }
    async fn read_task_control(&self) -> Result<TaskControlState, StorageError> {
        fixture_result()
    }
    async fn capture_control_checkpoint(&self) -> Result<ControlCheckpointCapture, StorageError> {
        fixture_result()
    }
    async fn commit_task_control(
        &self,
        change: TaskControlChange,
    ) -> Result<TaskControlState, StorageError> {
        fixture_result()
    }
    async fn recover_task_control(
        &self,
        change: TaskControlRecovery,
    ) -> Result<TaskControlRevision, StorageError> {
        fixture_result()
    }
    async fn read_task_retention_policy(&self) -> Result<TaskRetentionPolicy, StorageError> {
        fixture_result()
    }
    async fn replace_task_retention_policy(
        &self,
        change: TaskRetentionPolicyChange,
    ) -> Result<TaskControlRevision, StorageError> {
        fixture_result()
    }
    async fn change_task_hold(
        &self,
        change: TaskHoldChange,
    ) -> Result<TaskControlRevision, StorageError> {
        fixture_result()
    }
    async fn advance_task_receipt_erasure(
        &self,
        request: ProtectedReceiptErasure,
    ) -> Result<TaskControlRevision, StorageError> {
        fixture_result()
    }
    async fn select_expired_task_receipts(
        &self,
        request: ReceiptExpirySelection,
    ) -> Result<Option<ReceiptExpiryBatch>, StorageError> {
        fixture_result()
    }
    async fn expire_task_receipts(
        &self,
        request: ProtectedReceiptExpiry,
    ) -> Result<TaskControlRevision, StorageError> {
        fixture_result()
    }
    async fn prepare_task_details_purge(
        &self,
        selection: TaskPurgeSelection,
    ) -> Result<Option<TaskPurgeTicket>, StorageError> {
        fixture_result()
    }
    async fn purge_task_details_batch(
        &self,
        request: ProtectedTaskPurge,
        budget: TaskPurgeBudget,
    ) -> Result<TaskPurgeProgress, StorageError> {
        fixture_result()
    }
    async fn list_pending_task_purges(
        &self,
        limit: u32,
    ) -> Result<Vec<TaskPurgeTicket>, StorageError> {
        fixture_result()
    }
    async fn reapply_task_retention(
        &self,
        request: ProtectedTaskReapplication,
        budget: TaskPurgeBudget,
    ) -> Result<TaskReapplicationProgress, StorageError> {
        fixture_result()
    }
    async fn list_legacy_task_receipts(
        &self,
        budget: TaskPurgeBudget,
    ) -> Result<Vec<TaskLegacyReceiptCandidate>, StorageError> {
        fixture_result()
    }
    async fn backfill_task_receipts(
        &self,
        expected: TaskControlRevision,
        bindings: Vec<TaskLegacyReceiptBinding>,
    ) -> Result<TaskControlRevision, StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl TaskQueueStorage for CompleteExternalAdapter {
    async fn lookup_task_submission(
        &self,
        lookup: TaskSubmissionLookup,
    ) -> Result<TaskSubmissionResolution, StorageError> {
        fixture_result()
    }
    async fn activate_task_submission(
        &self,
        request: ProtectedTaskAdmission,
    ) -> Result<TaskActivationOutcome, StorageError> {
        fixture_result()
    }
    async fn create_task(
        &self,
        request: StorageTaskCreateRequest,
    ) -> Result<StorageTaskSubmissionOutcome, StorageError> {
        fixture_result()
    }

    async fn get_task_access(&self, task_id: TaskId) -> Result<StorageTaskAccess, StorageError> {
        fixture_result()
    }

    async fn task_review_cutoff(&self) -> Result<DateTime<Utc>, StorageError> {
        fixture_result()
    }

    async fn acknowledge_tasks(&self, targets: Vec<StorageTaskReview>) -> Result<(), StorageError> {
        fixture_result()
    }

    async fn list_tasks(
        &self,
        query: StorageTaskListQuery,
    ) -> Result<StoragePage<StorageTask>, StorageError> {
        fixture_result()
    }

    async fn list_task_events(
        &self,
        query: StorageTaskChildListQuery,
    ) -> Result<StoragePage<StorageTaskEvent>, StorageError> {
        fixture_result()
    }

    async fn list_import_task_results(
        &self,
        query: StorageTaskChildListQuery,
    ) -> Result<StoragePage<StorageImportTaskResult>, StorageError> {
        fixture_result()
    }

    async fn list_export_output_summaries(
        &self,
        task_ids: Vec<TaskId>,
    ) -> Result<Vec<StorageExportOutputSummary>, StorageError> {
        fixture_result()
    }

    async fn list_backup_output_summaries(
        &self,
        task_ids: Vec<TaskId>,
    ) -> Result<Vec<StorageBackupOutputSummary>, StorageError> {
        fixture_result()
    }

    async fn get_export_output_summary(
        &self,
        task_id: TaskId,
    ) -> Result<StorageTaskOutputLookup<StorageExportOutputSummary>, StorageError> {
        fixture_result()
    }

    async fn get_backup_output_summary(
        &self,
        task_id: TaskId,
    ) -> Result<StorageTaskOutputLookup<StorageBackupOutputSummary>, StorageError> {
        fixture_result()
    }

    async fn get_export_output(
        &self,
        target: StorageTaskReadTarget,
    ) -> Result<StorageTaskOutputLookup<StorageExportOutput>, StorageError> {
        fixture_result()
    }

    async fn get_backup_output(
        &self,
        target: StorageTaskReadTarget,
    ) -> Result<StorageTaskOutputLookup<StorageBackupOutput>, StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl TaskExecutionStorage for CompleteExternalAdapter {
    async fn wait_task(
        &self,
        request: StorageTaskWaitRequest,
    ) -> Result<StorageTaskWait, StorageError> {
        fixture_result()
    }

    async fn resume_task(
        &self,
        request: StorageTaskResumeRequest,
    ) -> Result<StorageTaskResumeOutcome, StorageError> {
        fixture_result()
    }

    async fn get_schema_profile_output(
        &self,
        task_id: hubuum_domain::TaskId,
    ) -> Result<StorageTaskOutputLookup<StorageSchemaProfileArtifact>, StorageError> {
        fixture_result()
    }
    async fn purge_expired_schema_profile_outputs(&self) -> Result<usize, StorageError> {
        fixture_result()
    }

    async fn request_task_cancellation(
        &self,
        request: StorageTaskCancellationRequest,
    ) -> Result<StorageTaskCancellationOutcome, StorageError> {
        fixture_result()
    }
    async fn admit_task_execution(
        &self,
        request: StorageTaskExecutionAdmission,
    ) -> Result<StorageTaskExecutionObservation, StorageError> {
        fixture_result()
    }
    async fn poll_task_execution(
        &self,
        lease: StorageTaskLease,
    ) -> Result<StorageTaskExecutionObservation, StorageError> {
        fixture_result()
    }
    async fn acknowledge_task_stop(
        &self,
        lease: StorageTaskLease,
    ) -> Result<StorageTask, StorageError> {
        fixture_result()
    }
    async fn begin_remote_dispatch(
        &self,
        request: StorageTaskRemoteDispatch,
    ) -> Result<(), StorageError> {
        fixture_result()
    }

    async fn claim_next_task(
        &self,
        request: StorageTaskClaimRequest,
    ) -> Result<Option<StorageTaskClaim>, StorageError> {
        fixture_result()
    }

    async fn renew_task_lease(
        &self,
        lease: StorageTaskLease,
        lease_duration: StorageTaskLeaseDuration,
    ) -> Result<bool, StorageError> {
        fixture_result()
    }

    async fn recover_expired_task_leases(
        &self,
        batch_size: usize,
    ) -> Result<Vec<StorageTask>, StorageError> {
        fixture_result()
    }

    async fn append_task_event(&self, event: StorageTaskEventAppend) -> Result<(), StorageError> {
        fixture_result()
    }

    async fn update_task_state(
        &self,
        update: StorageTaskActiveUpdate,
    ) -> Result<StorageTask, StorageError> {
        fixture_result()
    }

    async fn complete_task(
        &self,
        completion: StorageTaskCompletion,
    ) -> Result<StorageTask, StorageError> {
        fixture_result()
    }

    async fn fail_task(&self, failure: StorageTaskFailure) -> Result<StorageTask, StorageError> {
        fixture_result()
    }

    async fn purge_expired_export_outputs(&self) -> Result<usize, StorageError> {
        fixture_result()
    }

    async fn purge_expired_backup_outputs(&self) -> Result<usize, StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl BackupSnapshotStorage for CompleteExternalAdapter {
    async fn capture_backup_replay(
        &self,
        include_history: bool,
        _budget: StorageBackupBudget,
    ) -> Result<StorageBackupReplay, StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl RestoreStorage for CompleteExternalAdapter {
    async fn stage_restore_artifact(
        &self,
        request: StorageRestoreStageArtifact,
    ) -> Result<StorageRestoreStatus, StorageError> {
        fixture_result()
    }

    async fn get_restore_artifact(
        &self,
        job_id: RestoreJobId,
    ) -> Result<StorageRestoreArtifactJob, StorageError> {
        fixture_result()
    }

    async fn get_restore_status(
        &self,
        job_id: RestoreJobId,
    ) -> Result<StorageRestoreStatus, StorageError> {
        fixture_result()
    }

    async fn expire_restore_stage(&self, job_id: RestoreJobId) -> Result<bool, StorageError> {
        fixture_result()
    }

    async fn start_restore_draining(
        &self,
        request: hubuum_storage_core::StorageRestoreConfirmation,
    ) -> Result<DateTime<Utc>, StorageError> {
        fixture_result()
    }

    async fn apply_restore_replay(
        &self,
        request: StorageRestoreReplayApply,
    ) -> Result<StorageRestoreCompletion, StorageError> {
        fixture_result()
    }

    async fn fail_restore_and_resume(
        &self,
        request: StorageRestoreFailure,
    ) -> Result<(), StorageError> {
        fixture_result()
    }

    async fn get_restore_coordinator_snapshot(
        &self,
    ) -> Result<StorageRestoreCoordinatorSnapshot, StorageError> {
        fixture_result()
    }

    async fn resume_maintenance_without_restore(&self) -> Result<(), StorageError> {
        fixture_result()
    }

    async fn resume_terminal_restore(&self, job_id: RestoreJobId) -> Result<(), StorageError> {
        fixture_result()
    }

    async fn tick_restore_coordinator(
        &self,
        instance_id: Uuid,
        local_work_is_idle: &(dyn Fn() -> bool + Send + Sync),
        expire_validated_jobs: bool,
    ) -> Result<StorageRestoreCoordinatorSnapshot, StorageError> {
        fixture_result()
    }

    async fn get_restore_drain_state(
        &self,
        heartbeat_cutoff: DateTime<Utc>,
    ) -> Result<StorageRestoreDrainState, StorageError> {
        fixture_result()
    }

    async fn remove_restore_instance(&self, instance_id: Uuid) -> Result<(), StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl ImportStorage for CompleteExternalAdapter {
    async fn get_import_root_collection(&self) -> Result<StorageCollection, StorageError> {
        fixture_result()
    }

    async fn get_import_collection_by_id(
        &self,
        collection_id: CollectionId,
    ) -> Result<Option<StorageCollection>, StorageError> {
        fixture_result()
    }

    async fn get_import_collection_by_key(
        &self,
        key: &StorageImportCollectionKey,
    ) -> Result<Option<StorageCollection>, StorageError> {
        fixture_result()
    }

    async fn list_import_collections_by_name(
        &self,
        name: &str,
    ) -> Result<Vec<StorageCollection>, StorageError> {
        fixture_result()
    }

    async fn get_import_collection_child_by_name(
        &self,
        parent_collection_id: CollectionId,
        name: &str,
    ) -> Result<Option<StorageCollection>, StorageError> {
        fixture_result()
    }

    async fn get_import_class_by_name(
        &self,
        collection_id: CollectionId,
        name: &str,
    ) -> Result<Option<StorageClass>, StorageError> {
        fixture_result()
    }

    async fn list_import_classes_by_names(
        &self,
        collection_id: CollectionId,
        names: &[String],
    ) -> Result<Vec<StorageClass>, StorageError> {
        fixture_result()
    }

    async fn get_import_object_by_name(
        &self,
        class_id: ClassId,
        name: &str,
    ) -> Result<Option<StorageObject>, StorageError> {
        fixture_result()
    }

    async fn list_import_objects_by_names(
        &self,
        class_id: ClassId,
        names: &[String],
    ) -> Result<Vec<StorageObject>, StorageError> {
        fixture_result()
    }

    async fn has_import_class_relation(
        &self,
        left_class_id: ClassId,
        right_class_id: ClassId,
    ) -> Result<bool, StorageError> {
        fixture_result()
    }

    async fn has_import_object_relation(
        &self,
        left_object_id: ObjectId,
        right_object_id: ObjectId,
    ) -> Result<bool, StorageError> {
        fixture_result()
    }

    async fn has_import_group(
        &self,
        identity_scope: &str,
        group_name: &str,
    ) -> Result<bool, StorageError> {
        fixture_result()
    }

    async fn preflight_import(
        &self,
        plan: StorageImportPlan,
        mode: StorageImportMode,
    ) -> Result<StorageImportPreflight, StorageError> {
        fixture_result()
    }

    async fn apply_claimed_import_strict(
        &self,
        plan: FencedImportPlan,
    ) -> Result<(), StorageError> {
        fixture_result()
    }
    async fn apply_claimed_import_best_effort(
        &self,
        plan: FencedImportPlan,
        mode: StorageImportMode,
    ) -> Result<StorageImportApply, StorageError> {
        fixture_result()
    }

    async fn apply_import_strict(&self, plan: StorageImportPlan) -> Result<(), StorageError> {
        fixture_result()
    }

    async fn apply_import_best_effort(
        &self,
        plan: StorageImportPlan,
        mode: StorageImportMode,
    ) -> Result<StorageImportApply, StorageError> {
        fixture_result()
    }

    async fn record_import_results(
        &self,
        results: Vec<StorageImportResult>,
    ) -> Result<(), StorageError> {
        fixture_result()
    }

    async fn record_claimed_import_results(
        &self,
        results: FencedImportResults,
    ) -> Result<(), StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl ExportTemplateStorage for CompleteExternalAdapter {
    async fn get_export_template(
        &self,
        template_id: ExportTemplateId,
    ) -> Result<StorageExportTemplate, StorageError> {
        fixture_result()
    }

    async fn get_export_template_run(
        &self,
        target: &StorageExportTemplateRunTarget,
    ) -> Result<StorageExportTemplateRun, StorageError> {
        fixture_result()
    }

    async fn list_export_templates(
        &self,
        query: StorageExportTemplateListQuery,
    ) -> Result<StoragePage<StorageExportTemplate>, StorageError> {
        fixture_result()
    }

    async fn list_export_templates_in_collection(
        &self,
        collection_id: CollectionId,
        exclude_template_id: Option<ExportTemplateId>,
    ) -> Result<Vec<StorageExportTemplate>, StorageError> {
        fixture_result()
    }

    async fn create_export_template(
        &self,
        request: StorageExportTemplateCreate,
    ) -> Result<StorageMutationOutcome<StorageExportTemplate>, StorageError> {
        fixture_result()
    }

    async fn replace_export_template(
        &self,
        request: StorageExportTemplateReplace,
    ) -> Result<StorageMutationOutcome<StorageExportTemplate>, StorageError> {
        fixture_result()
    }

    async fn delete_export_template(
        &self,
        request: StorageExportTemplateDelete,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        fixture_result()
    }
}

impl ExecutionStorage for CompleteExternalAdapter {
    fn current_execution_scope(&self) -> StorageExecutionScope {
        StorageExecutionScope::default()
    }
    fn run_in_scope_sync<F, R>(&self, scope: StorageExecutionScope, operation: F) -> R
    where
        F: FnOnce() -> R,
    {
        operation()
    }

    fn run_in_scope<'a, F, R>(
        &'a self,
        scope: StorageExecutionScope,
        future: F,
    ) -> Pin<Box<dyn Future<Output = R> + 'a>>
    where
        F: Future<Output = R> + 'a,
        R: 'a,
    {
        Box::pin(future)
    }

    fn run_in_scope_send<'a, F, R>(
        &'a self,
        scope: StorageExecutionScope,
        future: F,
    ) -> Pin<Box<dyn Future<Output = R> + Send + 'a>>
    where
        F: Future<Output = R> + Send + 'a,
        R: Send + 'a,
    {
        Box::pin(future)
    }
}

#[async_trait]
impl TransactionStorage for CompleteExternalAdapter {
    async fn with_transaction<F, R>(
        &self,
        event_context: EventContext,
        operation: F,
    ) -> Result<R, StorageError>
    where
        F: for<'transaction> FnOnce(
                &'transaction dyn StorageTransaction,
            ) -> StorageTransactionFuture<'transaction, R>
            + Send,
        R: Send,
    {
        fixture_result()
    }
}

#[async_trait]
impl SchemaEvolutionStorage for CompleteExternalAdapter {
    async fn get_schema_impact_boundary(
        &self,
        target: SchemaReference,
    ) -> Result<StorageSchemaImpactBoundary, StorageError> {
        fixture_result()
    }
    async fn schema_compliance_counts(&self) -> Result<StorageComplianceCounts, StorageError> {
        fixture_result()
    }
    async fn list_schema_revisions(
        &self,
        query: StorageSchemaPage,
    ) -> Result<Vec<StorageSchemaRevision>, StorageError> {
        fixture_result()
    }
    async fn get_schema_state(
        &self,
        class_id: ClassId,
    ) -> Result<StorageClassSchemaState, StorageError> {
        fixture_result()
    }
    async fn stage_schema_revision(
        &self,
        request: StorageSchemaStage,
    ) -> Result<StorageMutationOutcome<StorageSchemaRevision>, StorageError> {
        fixture_result()
    }
    async fn abandon_schema_revision(
        &self,
        target: SchemaReference,
        authorized_collection: CollectionId,
        context: &EventContext,
    ) -> Result<StorageMutationOutcome<StorageSchemaRevision>, StorageError> {
        fixture_result()
    }
    async fn activate_schema_revision(
        &self,
        request: StorageSchemaActivation,
    ) -> Result<StorageMutationOutcome<StorageSchemaActivationResult>, StorageError> {
        fixture_result()
    }
    async fn request_schema_work(
        &self,
        request: StorageSchemaWorkRequest,
    ) -> Result<StorageMutationOutcome<StorageSchemaWork>, StorageError> {
        fixture_result()
    }
    async fn get_schema_work(&self, task_id: TaskId) -> Result<StorageSchemaWork, StorageError> {
        fixture_result()
    }
    async fn get_schema_work_report(
        &self,
        task_id: TaskId,
        budget: StorageSchemaReportBudget,
    ) -> Result<StorageSchemaWorkReport, StorageError> {
        fixture_result()
    }
    async fn save_schema_repair_report(
        &self,
        request: StorageSchemaRepairReportWrite,
    ) -> Result<(), StorageError> {
        fixture_result()
    }
    async fn get_schema_repair_report(
        &self,
        task_id: TaskId,
    ) -> Result<StorageSchemaRepairReport, StorageError> {
        fixture_result()
    }
    async fn process_schema_work(
        &self,
        lease: StorageTaskLease,
        limits: StorageSchemaBatchLimits,
    ) -> Result<StorageSchemaWork, StorageError> {
        fixture_result()
    }
    async fn cancel_schema_work(
        &self,
        task_id: TaskId,
        authorized_collection: CollectionId,
        context: &EventContext,
    ) -> Result<StorageMutationOutcome<StorageSchemaWork>, StorageError> {
        fixture_result()
    }
    async fn list_schema_compliance(
        &self,
        query: StorageSchemaPage,
        status: Option<StorageComplianceStatus>,
    ) -> Result<Vec<StorageObjectCompliance>, StorageError> {
        fixture_result()
    }
}

impl StorageBackend for CompleteExternalAdapter {}

#[async_trait]
impl LogicalIdentityStorage for CompleteExternalAdapter {
    async fn resolve_logical_identity(
        &self,
        target: StorageIdentityTarget,
    ) -> Result<StorageIdentityEvidence, StorageError> {
        fixture_result()
    }
}

#[async_trait]
impl RuntimeSettingsStorage for CompleteExternalAdapter {
    async fn recover_security_settings(
        &self,
        request: StorageSecurityRecovery,
    ) -> Result<[StorageRuntimeSettingsUpdateOutcome; 2], StorageError> {
        fixture_result()
    }
    async fn purge_security_candidates(&self) -> Result<usize, StorageError> {
        fixture_result()
    }
    async fn authentication_provider_binding(
        &self,
        name: IdentityScopeName,
    ) -> Result<Option<StorageProviderIdentityBinding>, StorageError> {
        fixture_result()
    }
    async fn create_security_candidate(
        &self,
        candidate: StorageSecurityCandidate,
    ) -> Result<(), StorageError> {
        fixture_result()
    }
    async fn get_security_candidate(
        &self,
        id: Uuid,
        owner: StorageSecurityCandidateOwner,
    ) -> Result<StorageSecurityCandidate, StorageError> {
        fixture_result()
    }
    async fn verify_security_candidate(
        &self,
        candidate: StorageSecurityCandidate,
    ) -> Result<(), StorageError> {
        fixture_result()
    }
    async fn activate_security_candidate(
        &self,
        request: StorageSecurityCandidateActivation,
    ) -> Result<StorageSecurityCandidateActivationOutcome, StorageError> {
        fixture_result()
    }

    async fn load_runtime_settings(&self) -> Result<StorageRuntimeSettingsSnapshot, StorageError> {
        fixture_result()
    }
    async fn update_runtime_settings(
        &self,
        _request: StorageRuntimeSettingsUpdate,
    ) -> Result<StorageRuntimeSettingsUpdateOutcome, StorageError> {
        fixture_result()
    }
    async fn list_runtime_settings_changes(
        &self,
        _query: StorageRuntimeSettingsHistoryQuery,
    ) -> Result<Vec<StorageRuntimeSettingsChange>, StorageError> {
        fixture_result()
    }
}

#[test]
fn an_external_crate_can_implement_the_complete_backend_contract() {
    fn assert_complete<T: StorageBackend + Clone + 'static>() {}
    assert_complete::<CompleteExternalAdapter>();
}

#[async_trait]
impl QueryUsageStorage for CompleteExternalAdapter {
    async fn list_query_usage(
        &self,
        _request: StorageQueryUsageScope,
    ) -> Result<Vec<StorageQueryUsageDeclaration>, StorageError> {
        unimplemented!("compile-only adapter")
    }
    async fn create_query_usage(
        &self,
        _request: StorageQueryUsageCreate,
    ) -> Result<StorageMutationOutcome<StorageQueryUsageDeclaration>, StorageError> {
        unimplemented!("compile-only adapter")
    }
    async fn replace_query_usage(
        &self,
        _request: StorageQueryUsageReplace,
    ) -> Result<StorageMutationOutcome<StorageQueryUsageDeclaration>, StorageError> {
        unimplemented!("compile-only adapter")
    }
    async fn delete_query_usage(
        &self,
        _request: StorageQueryUsageDelete,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        unimplemented!("compile-only adapter")
    }
}

use hubuum_storage_core::artifacts::*;
#[async_trait]
impl ArtifactStore for CompleteExternalAdapter {
    async fn register_destination(&self, destination: &Destination) -> ArtifactResult<()> {
        Err(ArtifactError::Backend(
            "external adapter compile fixture".into(),
        ))
    }
    async fn stage(
        &self,
        identity: &ArtifactIdentity,
        limits: ArtifactLimits,
    ) -> ArtifactResult<()> {
        Err(ArtifactError::Backend(
            "external adapter compile fixture".into(),
        ))
    }
    async fn append(
        &self,
        identity: &ArtifactIdentity,
        ordinal: u32,
        bytes: &[u8],
    ) -> ArtifactResult<()> {
        Err(ArtifactError::Backend(
            "external adapter compile fixture".into(),
        ))
    }
    async fn seal(&self, manifest: &ArtifactManifest) -> ArtifactResult<()> {
        Err(ArtifactError::Backend(
            "external adapter compile fixture".into(),
        ))
    }
    async fn manifest(&self, identity: &ArtifactIdentity) -> ArtifactResult<Vec<u8>> {
        Err(ArtifactError::Backend(
            "external adapter compile fixture".into(),
        ))
    }
    async fn published_manifest(&self, reference: &ArtifactReference) -> ArtifactResult<Vec<u8>> {
        Err(ArtifactError::Backend(
            "external adapter compile fixture".into(),
        ))
    }
    async fn block(
        &self,
        identity: &ArtifactIdentity,
        ordinal: u32,
    ) -> ArtifactResult<Option<Vec<u8>>> {
        Err(ArtifactError::Backend(
            "external adapter compile fixture".into(),
        ))
    }
    async fn publish(&self, verified: &VerifiedArtifact) -> ArtifactResult<ArtifactReference> {
        Err(ArtifactError::Backend(
            "external adapter compile fixture".into(),
        ))
    }
    async fn abort(&self, identity: &ArtifactIdentity) -> ArtifactResult<()> {
        Err(ArtifactError::Backend(
            "external adapter compile fixture".into(),
        ))
    }
    async fn cleanup(&self) -> ArtifactResult<u32> {
        Err(ArtifactError::Backend(
            "external adapter compile fixture".into(),
        ))
    }
}
#[async_trait]
impl TaskArtifactStore for CompleteExternalAdapter {
    async fn abort_task(&self, cleanup: &TaskArtifactCleanup) -> ArtifactResult<()> {
        Err(ArtifactError::Backend(
            "external adapter compile fixture".into(),
        ))
    }

    async fn bind_task(
        &self,
        identity: &ArtifactIdentity,
        lease: &StorageTaskLease,
        reservation: ArtifactReservation,
        output_expires_at: chrono::DateTime<chrono::Utc>,
    ) -> ArtifactResult<()> {
        Err(ArtifactError::Backend(
            "external adapter compile fixture".into(),
        ))
    }
}

#[async_trait]
impl HistoryArchiveStorage for CompleteExternalAdapter {
    async fn handoff_history_warm_migration(
        &self,
        _publication: &HistoryWarmMigrationPublication,
    ) -> Result<HistoryArchiveCatalogGeneration, StorageError> {
        fixture_result()
    }

    async fn reserve_history_warm_migration_attempt(
        &self,
        request: HistoryWarmMigrationAttemptRequest,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryWarmMigrationAttempt, StorageError> {
        fixture_result()
    }

    async fn submit_history_warm_migration_task(
        &self,
        request: HistoryWarmMigrationSubmission,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryExpiryTaskAdmission, StorageError> {
        fixture_result()
    }

    async fn lookup_history_archive_submission(
        &self,
        key: &HistoryArchiveSubmissionKey,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchiveKeyResolution, StorageError> {
        fixture_result()
    }

    async fn review_history_archive_task(
        &self,
        request: HistoryArchiveCaptureRequest,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<hubuum_storage_core::HistoryArchiveTaskReview, StorageError> {
        fixture_result()
    }

    async fn review_warm_archive_retirement(
        &self,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<Option<hubuum_storage_core::HistoryArchiveSettledPublication>, StorageError> {
        fixture_result()
    }

    async fn retire_warm_archive_source(
        &self,
        readback: &hubuum_storage_core::HistoryWarmArchiveReadback,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<(), StorageError> {
        fixture_result()
    }

    async fn admit_history_archive_task(
        &self,
        admission: hubuum_storage_core::HistoryArchiveTaskAdmission,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<hubuum_storage_core::HistoryArchiveTaskOutcome, StorageError> {
        fixture_result()
    }

    async fn review_history_archive_destination(
        &self,
        destination: DestinationId,
        fence: ApplicationFence,
    ) -> Result<hubuum_storage_core::HistoryArchiveDestinationReview, StorageError> {
        fixture_result()
    }

    async fn review_history_archive_catalog_window(
        &self,
        window: hubuum_storage_core::HistoryArchiveCatalogWindow,
        fence: ApplicationFence,
    ) -> Result<hubuum_storage_core::HistoryArchiveCatalogWindowReview, StorageError> {
        fixture_result()
    }

    async fn history_archive_rewrite_inventory(
        &self,
        targets: &HistoryArchiveRewriteTargets,
        fence: ApplicationFence,
    ) -> Result<HistoryArchiveRewriteInventory, StorageError> {
        fixture_result()
    }

    async fn history_archive_task_result(
        &self,
        task: TaskIdentity,
        principal: PrincipalIdentity,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<Option<HistoryArchiveReadyResult>, StorageError> {
        fixture_result()
    }

    async fn resume_history_archive_retrieval(
        &self,
        id: Uuid,
        principal: PrincipalIdentity,
        access: HistoryArchiveRetrievalAccess,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<Option<HistoryArchiveRetrievalSnapshot>, StorageError> {
        fixture_result()
    }

    async fn claim_history_archive_retrieval_poll(
        &self,
        destination: DestinationId,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<Option<HistoryArchiveRetrievalPoll>, StorageError> {
        fixture_result()
    }

    async fn confirm_history_archive_dispatch(
        &self,
        receipt: &HistoryArchiveDispatchReceipt,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<(), StorageError> {
        fixture_result()
    }

    async fn record_history_archive_retrieval_observation(
        &self,
        poll: &HistoryArchiveRetrievalPoll,
        observation: HistoryArchiveRetrievalObservation,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<(), StorageError> {
        fixture_result()
    }

    async fn withdraw_history_archive_retrieval(
        &self,
        capture: Uuid,
        principal: PrincipalIdentity,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<(), StorageError> {
        fixture_result()
    }

    async fn reserve_history_archive_retrieval(
        &self,
        request: &HistoryArchiveRetrievalRequest,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchiveRetrievalAdmission, StorageError> {
        fixture_result()
    }

    async fn history_archive_copy_history(
        &self,
        target: StorageRecordIdentity,
        fence: ApplicationFence,
    ) -> Result<HistoryArchiveCopyHistory, StorageError> {
        fixture_result()
    }

    async fn complete_history_archive_handoff(
        &self,
        completion: &HistoryArchiveLiveHandoff,
    ) -> Result<(), StorageError> {
        fixture_result()
    }
    async fn load_history_archive_handoff(
        &self,
        request: &HistoryArchiveCleanupRequest,
    ) -> Result<HistoryArchiveHandoffStatus, StorageError> {
        fixture_result()
    }
    async fn settle_history_archive_handoff(
        &self,
        settlement: HistoryArchiveHandoffSettlement,
    ) -> Result<(), StorageError> {
        fixture_result()
    }
    async fn load_history_archive_cleanup(
        &self,
        request: &HistoryArchiveCleanupRequest,
    ) -> Result<HistoryArchiveCleanupClaim, StorageError> {
        fixture_result()
    }
    async fn settle_history_archive_cleanup(
        &self,
        settlement: HistoryArchiveCleanupSettlement,
    ) -> Result<(), StorageError> {
        fixture_result()
    }
    async fn checkpoint_verified_history_archive(
        &self,
        checkpoint: HistoryArchiveVerifiedCheckpoint<'_>,
    ) -> Result<(), StorageError> {
        fixture_result()
    }
    async fn handoff_history_archive(
        &self,
        handoff: HistoryArchiveCatalogHandoff<'_>,
    ) -> Result<HistoryArchiveCatalog, StorageError> {
        fixture_result()
    }
    async fn claim_history_archive_publication(
        &self,
        request: HistoryArchivePublicationRequest,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchivePublicationClaim, StorageError> {
        fixture_result()
    }

    async fn history_archive_catalog(
        &self,
        resource: ResourceIdentity,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchiveCatalog, StorageError> {
        fixture_result()
    }
    async fn publish_history_archive(
        &self,
        expected: HistoryArchiveCatalogGeneration,
        descriptors: Vec<HistoryArchiveDescriptor>,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchiveCatalog, StorageError> {
        fixture_result()
    }
    async fn capture_history_archive(
        &self,
        request: HistoryArchiveCaptureRequest,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchiveCapture, StorageError> {
        fixture_result()
    }
    async fn history_archive_capture(
        &self,
        id: Uuid,
        principal: PrincipalIdentity,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<Option<HistoryArchiveCapture>, StorageError> {
        fixture_result()
    }
    async fn validate_history_archive_path(
        &self,
        check: &HistoryArchivePathCheck,
    ) -> Result<(), StorageError> {
        fixture_result()
    }
    async fn validate_history_archive_timeline(
        &self,
        check: &HistoryArchiveTimelineCheck<'_>,
    ) -> Result<(), StorageError> {
        fixture_result()
    }
    async fn stage_history_archive_timeline(
        &self,
        stage: &HistoryArchiveTimelineStage<'_>,
    ) -> Result<(), StorageError> {
        fixture_result()
    }
    async fn load_history_archive_timeline(
        &self,
        id: Uuid,
        principal: PrincipalIdentity,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<Option<HistoryArchiveTimelineSnapshot>, StorageError> {
        fixture_result()
    }
    async fn reserve_history_archive_read(
        &self,
        id: Uuid,
        principal: PrincipalIdentity,
        bytes: u64,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchiveCapture, StorageError> {
        fixture_result()
    }
}
