use super::*;
use hubuum_domain::ExternalIdentity;
use hubuum_domain::ResourceRevision;
use hubuum_domain::{InteractionBrowserBinding, InteractionDigest};
use hubuum_storage_core::StorageTokenRevocations;
use hubuum_storage_core::StorageUpstreamClaim;
use hubuum_storage_core::StorageUpstreamClaimOutcome;
use hubuum_storage_core::StorageUpstreamRenewal;
use hubuum_storage_core::{
    CredentialActivityPolicy, ObservedSource, StorageActivityQuery, StorageCredentialActivity,
    StorageCredentialCreation,
};
use hubuum_storage_core::{LdapRefreshClaim, StorageExternalSyncFailure};
use hubuum_storage_core::{
    RefreshCredential, SessionRevocation, StorageSessionCreate, StorageSessionIssued,
    StorageSessionRotate, StorageSessionRotation,
};
use hubuum_storage_core::{StorageAuthorizationResource, StorageAuthorizationResourcesQuery};
use hubuum_storage_core::{
    StorageInteractionAccess, StorageInteractionCommand, StorageInteractionComplete,
    StorageInteractionCompletion, StorageInteractionCreate, StorageInteractionOutcome,
    StorageInteractionView,
};
use hubuum_storage_core::{
    StorageUpstreamFailure, StorageUpstreamRevocation, StorageUpstreamSession,
};

#[async_trait]
impl AuthenticationStorage for StorageHandle {
    async fn create_auth_interaction(
        &self,
        request: StorageInteractionCreate,
    ) -> Result<StorageInteractionView, StorageError> {
        observed_backend!(self, Authentication, create_auth_interaction(request))
    }
    async fn bind_auth_interaction_browser(
        &self,
        code: InteractionDigest,
        browser: InteractionBrowserBinding,
    ) -> Result<StorageInteractionOutcome, StorageError> {
        observed_backend!(
            self,
            Authentication,
            bind_auth_interaction_browser(code, browser)
        )
    }
    async fn advance_auth_interaction(
        &self,
        command: StorageInteractionCommand,
    ) -> Result<StorageInteractionOutcome, StorageError> {
        observed_backend!(self, Authentication, advance_auth_interaction(command))
    }
    async fn complete_auth_interaction(
        &self,
        request: StorageInteractionComplete,
    ) -> Result<StorageInteractionCompletion, StorageError> {
        observed_backend!(self, Authentication, complete_auth_interaction(request))
    }
    async fn revoke_auth_interaction_session(
        &self,
        access: StorageInteractionAccess,
        context: EventContext,
    ) -> Result<StorageMutationOutcome<Option<StorageUpstreamSession>>, StorageError> {
        observed_backend!(
            self,
            Authentication,
            revoke_auth_interaction_session(access, context)
        )
    }
    async fn purge_auth_interactions(&self, limit: usize) -> Result<usize, StorageError> {
        observed_backend!(self, Authentication, purge_auth_interactions(limit))
    }

    async fn record_credential_creation(
        &self,
        token: TokenId,
        creation: StorageCredentialCreation,
    ) -> Result<(), StorageError> {
        observed_backend!(
            self,
            Authentication,
            record_credential_creation(token, creation)
        )
    }
    async fn observe_credential_source(
        &self,
        token: TokenId,
        source: ObservedSource,
        policy: CredentialActivityPolicy,
    ) -> Result<(), StorageError> {
        observed_backend!(
            self,
            Authentication,
            observe_credential_source(token, source, policy)
        )
    }
    async fn credential_activity(
        &self,
        query: StorageActivityQuery,
    ) -> Result<StorageCredentialActivity, StorageError> {
        observed_backend!(self, Authentication, credential_activity(query))
    }
    async fn purge_credential_sources(
        &self,
        policy: CredentialActivityPolicy,
        limit: usize,
    ) -> Result<usize, StorageError> {
        observed_backend!(
            self,
            Authentication,
            purge_credential_sources(policy, limit)
        )
    }

    async fn create_auth_session(
        &self,
        request: StorageSessionCreate,
    ) -> Result<StorageMutationOutcome<StorageSessionIssued>, StorageError> {
        observed_backend!(self, Authentication, create_auth_session(request))
    }
    async fn refresh_principal(
        &self,
        credential: RefreshCredential,
        client: hubuum_storage_core::SessionClientId,
    ) -> Result<hubuum_storage_core::RefreshPrincipal, StorageError> {
        observed_backend!(self, Authentication, refresh_principal(credential, client))
    }
    async fn rotate_auth_session(
        &self,
        request: StorageSessionRotate,
    ) -> Result<StorageMutationOutcome<StorageSessionRotation>, StorageError> {
        observed_backend!(self, Authentication, rotate_auth_session(request))
    }
    async fn revoke_auth_sessions(
        &self,
        target: SessionRevocation,
        context: EventContext,
    ) -> Result<StorageMutationOutcome<StorageTokenRevocations>, StorageError> {
        observed_backend!(self, Authentication, revoke_auth_sessions(target, context))
    }
    async fn purge_auth_sessions(&self, limit: usize) -> Result<usize, StorageError> {
        observed_backend!(self, Authentication, purge_auth_sessions(limit))
    }

    async fn authenticate_bearer_token(
        &self,
        attempt: StorageAuthenticationAttempt,
    ) -> Result<StorageAuthenticatedToken, StorageError> {
        observed_backend!(self, Authentication, authenticate_bearer_token(attempt))
    }

    async fn get_authentication_identity(
        &self,
        principal_id: PrincipalId,
    ) -> Result<StorageAuthenticationIdentity, StorageError> {
        observed_backend!(
            self,
            Authentication,
            get_authentication_identity(principal_id)
        )
    }

    async fn get_authentication_token_scope(
        &self,
        query: StorageAuthenticationTokenScopeQuery,
    ) -> Result<Option<StorageAuthenticationTokenScope>, StorageError> {
        observed_backend!(self, Authentication, get_authentication_token_scope(query))
    }
}

#[async_trait]
impl LocalIdentityCredentialStorage for StorageHandle {
    async fn is_default_admin_bootstrap_required(&self) -> Result<bool, StorageError> {
        observed_backend!(
            self,
            LocalIdentityCredential,
            is_default_admin_bootstrap_required()
        )
    }

    async fn bootstrap_default_admin(
        &self,
        request: StorageDefaultAdminBootstrap,
    ) -> Result<bool, StorageError> {
        observed_backend!(
            self,
            LocalIdentityCredential,
            bootstrap_default_admin(request)
        )
    }

    async fn reset_local_password(
        &self,
        request: StorageLocalPasswordReset,
    ) -> Result<StorageMutationOutcome<usize>, StorageError> {
        observed_backend!(self, LocalIdentityCredential, reset_local_password(request))
    }
}

#[async_trait]
impl IdentityScopeStorage for StorageHandle {
    async fn ensure_identity_scope(
        &self,
        request: StorageIdentityScopeEnsure,
    ) -> Result<StorageIdentityScope, StorageError> {
        observed_backend!(self, IdentityScope, ensure_identity_scope(request))
    }

    async fn resolve_identity_scope_name(
        &self,
        scope_id: IdentityScopeId,
    ) -> Result<String, StorageError> {
        observed_backend!(self, IdentityScope, resolve_identity_scope_name(scope_id))
    }

    async fn resolve_identity_scope_names(
        &self,
        scope_ids: Vec<IdentityScopeId>,
    ) -> Result<Vec<(IdentityScopeId, String)>, StorageError> {
        observed_backend!(self, IdentityScope, resolve_identity_scope_names(scope_ids))
    }
}

#[async_trait]
impl GroupMembershipStorage for StorageHandle {
    async fn get_principal_group(
        &self,
        principal_id: PrincipalId,
        group_id: GroupId,
    ) -> Result<StoragePrincipalGroup, StorageError> {
        observed_backend!(
            self,
            GroupMembership,
            get_principal_group(principal_id, group_id)
        )
    }

    async fn list_principal_groups(
        &self,
        query: StoragePrincipalGroupListQuery,
    ) -> Result<StoragePage<StorageIdentityGroup>, StorageError> {
        observed_backend!(self, GroupMembership, list_principal_groups(query))
    }

    async fn is_human_owner_group_member(
        &self,
        principal_id: PrincipalId,
        owner_group_id: GroupId,
    ) -> Result<bool, StorageError> {
        observed_backend!(
            self,
            GroupMembership,
            is_human_owner_group_member(principal_id, owner_group_id)
        )
    }

    async fn load_group_member_principals(
        &self,
        group_id: GroupId,
    ) -> Result<Vec<StoragePrincipal>, StorageError> {
        observed_backend!(
            self,
            GroupMembership,
            load_group_member_principals(group_id)
        )
    }

    async fn list_group_members(
        &self,
        group_id: GroupId,
        query_options: QueryOptions,
    ) -> Result<StoragePage<StorageGroupMember>, StorageError> {
        observed_backend!(
            self,
            GroupMembership,
            list_group_members(group_id, query_options)
        )
    }

    async fn add_group_member(
        &self,
        principal_id: PrincipalId,
        group_id: GroupId,
        context: &EventContext,
    ) -> Result<StorageMutationOutcome<StoragePrincipalGroup>, StorageError> {
        observed_backend!(
            self,
            GroupMembership,
            add_group_member(principal_id, group_id, context)
        )
    }

    async fn remove_group_member(
        &self,
        principal_id: PrincipalId,
        group_id: GroupId,
        context: &EventContext,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        observed_backend!(
            self,
            GroupMembership,
            remove_group_member(principal_id, group_id, context)
        )
    }
}

#[async_trait]
impl ServiceAccountStorage for StorageHandle {
    async fn is_service_account_disabled(
        &self,
        principal_id: PrincipalId,
    ) -> Result<bool, StorageError> {
        observed_backend!(
            self,
            ServiceAccount,
            is_service_account_disabled(principal_id)
        )
    }

    async fn get_service_account(
        &self,
        service_account_id: ServiceAccountId,
    ) -> Result<StorageServiceAccount, StorageError> {
        observed_backend!(
            self,
            ServiceAccount,
            get_service_account(service_account_id)
        )
    }

    async fn get_service_account_details(
        &self,
        service_account_id: ServiceAccountId,
    ) -> Result<StorageServiceAccountDetails, StorageError> {
        observed_backend!(
            self,
            ServiceAccount,
            get_service_account_details(service_account_id)
        )
    }

    async fn list_manageable_service_accounts(
        &self,
        query: StorageServiceAccountListQuery,
    ) -> Result<StoragePage<StorageServiceAccountListItem>, StorageError> {
        observed_backend!(
            self,
            ServiceAccount,
            list_manageable_service_accounts(query)
        )
    }

    async fn create_service_account(
        &self,
        request: StorageServiceAccountCreate,
    ) -> Result<StorageMutationOutcome<StorageServiceAccount>, StorageError> {
        observed_backend!(self, ServiceAccount, create_service_account(request))
    }

    async fn update_service_account(
        &self,
        request: StorageServiceAccountUpdate,
    ) -> Result<StorageMutationOutcome<StorageServiceAccount>, StorageError> {
        observed_backend!(self, ServiceAccount, update_service_account(request))
    }

    async fn disable_service_account(
        &self,
        request: StorageServiceAccountMutation,
    ) -> Result<StorageMutationOutcome<StorageServiceAccountDisableOutcome>, StorageError> {
        observed_backend!(self, ServiceAccount, disable_service_account(request))
    }

    async fn delete_service_account(
        &self,
        request: StorageServiceAccountMutation,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        observed_backend!(self, ServiceAccount, delete_service_account(request))
    }
}

#[async_trait]
impl ExternalIdentityStorage for StorageHandle {
    async fn upstream_approval_session(
        &self,
        proof: hubuum_domain::FreshExternalAuthentication,
    ) -> Result<Option<hubuum_storage_core::StorageUpstreamApproval>, StorageError> {
        observed_backend!(self, ExternalIdentity, upstream_approval_session(proof))
    }
    async fn fail_upstream_renewal(
        &self,
        claim: StorageUpstreamClaim,
        failure: StorageUpstreamFailure,
    ) -> Result<(), StorageError> {
        observed_backend!(
            self,
            ExternalIdentity,
            fail_upstream_renewal(claim, failure)
        )
    }
    async fn claim_upstream_credential(
        &self,
        revision: ResourceRevision,
        principal: PrincipalId,
        observed_verification: Option<DateTime<Utc>>,
    ) -> Result<StorageUpstreamClaimOutcome, StorageError> {
        observed_backend!(
            self,
            ExternalIdentity,
            claim_upstream_credential(revision, principal, observed_verification)
        )
    }
    async fn finish_upstream_renewal(
        &self,
        request: StorageUpstreamRenewal,
    ) -> Result<(), StorageError> {
        observed_backend!(self, ExternalIdentity, finish_upstream_renewal(request))
    }
    async fn upstream_logout_credentials(
        &self,
        target: StorageUpstreamRevocation,
    ) -> Result<Vec<StorageUpstreamSession>, StorageError> {
        observed_backend!(self, ExternalIdentity, upstream_logout_credentials(target))
    }
    async fn find_external_identity(
        &self,
        identity: ExternalIdentity,
    ) -> Result<Option<PrincipalId>, StorageError> {
        observed_backend!(self, ExternalIdentity, find_external_identity(identity))
    }

    async fn get_external_principal_state(
        &self,
        principal_id: PrincipalId,
    ) -> Result<Option<StorageExternalPrincipalState>, StorageError> {
        observed_backend!(
            self,
            ExternalIdentity,
            get_external_principal_state(principal_id)
        )
    }

    async fn claim_ldap_refresh(
        &self,
        revision: ResourceRevision,
        principal: PrincipalId,
        observed: StorageExternalPrincipalState,
    ) -> Result<Option<LdapRefreshClaim>, StorageError> {
        observed_backend!(
            self,
            ExternalIdentity,
            claim_ldap_refresh(revision, principal, observed)
        )
    }

    async fn finish_ldap_refresh(
        &self,
        claim: LdapRefreshClaim,
        result: Result<StorageExternalUserSync, StorageExternalSyncFailure>,
    ) -> Result<bool, StorageError> {
        observed_backend!(self, ExternalIdentity, finish_ldap_refresh(claim, result))
    }

    async fn record_external_sync_failure(
        &self,
        revision: ResourceRevision,
        principal_id: PrincipalId,
        failure: StorageExternalSyncFailure,
    ) -> Result<(), StorageError> {
        self.observe_storage_call(
            self.backend_name(),
            StorageCapability::ExternalIdentity,
            // Keep the established telemetry label for existing dashboards.
            "mark_external_sync_attempted",
            async {
                dispatch_backend!(self, |backend| {
                    backend
                        .record_external_sync_failure(revision, principal_id, failure)
                        .await
                })
            },
        )
        .await
    }

    async fn sync_external_user(
        &self,
        revision: ResourceRevision,
        request: StorageExternalUserSync,
    ) -> Result<StorageMutationOutcome<StorageSyncedHuman>, StorageError> {
        observed_backend!(
            self,
            ExternalIdentity,
            sync_external_user(revision, request)
        )
    }
}

#[async_trait]
impl UserStorage for StorageHandle {
    async fn get_user(&self, id: UserId) -> Result<StorageUser, StorageError> {
        observed_backend!(self, User, get_user(id))
    }

    async fn get_user_by_name(
        &self,
        identity_scope: String,
        name: String,
    ) -> Result<StorageUser, StorageError> {
        observed_backend!(self, User, get_user_by_name(identity_scope, name))
    }

    async fn get_user_details(&self, id: UserId) -> Result<StorageUserDetails, StorageError> {
        observed_backend!(self, User, get_user_details(id))
    }

    async fn list_users(
        &self,
        query: StorageUserListQuery,
    ) -> Result<StoragePage<StorageUserListItem>, StorageError> {
        observed_backend!(self, User, list_users(query))
    }

    async fn create_user(
        &self,
        request: StorageUserCreate,
    ) -> Result<StorageMutationOutcome<StorageUser>, StorageError> {
        observed_backend!(self, User, create_user(request))
    }

    async fn update_user(
        &self,
        request: StorageUserUpdate,
    ) -> Result<StorageMutationOutcome<StorageUser>, StorageError> {
        observed_backend!(self, User, update_user(request))
    }

    async fn set_user_password(
        &self,
        request: StorageUserPasswordUpdate,
    ) -> Result<StorageMutationOutcome<usize>, StorageError> {
        observed_backend!(self, User, set_user_password(request))
    }

    async fn delete_user(
        &self,
        request: StorageUserDelete,
    ) -> Result<StorageMutationOutcome<usize>, StorageError> {
        observed_backend!(self, User, delete_user(request))
    }

    async fn anonymize_user(
        &self,
        request: StorageUserAnonymize,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        observed_backend!(self, User, anonymize_user(request))
    }
}

#[async_trait]
impl TokenStorage for StorageHandle {
    async fn create_credential_approval(
        &self,
        request: StorageCredentialApprovalCreate,
    ) -> Result<StorageMutationOutcome<StorageCredentialApprovalMetadata>, StorageError> {
        observed_backend!(self, Token, create_credential_approval(request))
    }
    async fn get_credential_approval(
        &self,
        id: i32,
    ) -> Result<StorageCredentialApprovalMetadata, StorageError> {
        observed_backend!(self, Token, get_credential_approval(id))
    }

    async fn list_retained_tokens(
        &self,
        query: StorageTokenListQuery,
    ) -> Result<StoragePage<StorageTokenMetadata>, StorageError> {
        observed_backend!(self, Token, list_retained_tokens(query))
    }

    async fn token_key_usage(
        &self,
        observation: StorageTokenObservation,
    ) -> Result<Vec<StorageTokenKeyUsage>, StorageError> {
        observed_backend!(self, Token, token_key_usage(observation))
    }

    async fn create_token(
        &self,
        request: StorageTokenCreate,
    ) -> Result<StorageMutationOutcome<StorageTokenMetadata>, StorageError> {
        observed_backend!(self, Token, create_token(request))
    }

    async fn renew_token(
        &self,
        request: StorageTokenRenew,
    ) -> Result<StorageMutationOutcome<StorageTokenMetadata>, StorageError> {
        observed_backend!(self, Token, renew_token(request))
    }

    async fn get_token_metadata(
        &self,
        principal_id: PrincipalId,
        token_id: TokenId,
        observation: StorageTokenObservation,
    ) -> Result<StorageTokenMetadata, StorageError> {
        observed_backend!(
            self,
            Token,
            get_token_metadata(principal_id, token_id, observation)
        )
    }

    async fn load_token_metadata_by_ids(
        &self,
        token_ids: Vec<TokenId>,
        observation: StorageTokenObservation,
    ) -> Result<Vec<StorageTokenMetadata>, StorageError> {
        observed_backend!(
            self,
            Token,
            load_token_metadata_by_ids(token_ids, observation)
        )
    }

    async fn revoke_token(
        &self,
        request: StorageTokenRevoke,
    ) -> Result<StorageMutationOutcome<StorageTokenRevocations>, StorageError> {
        observed_backend!(self, Token, revoke_token(request))
    }

    async fn revoke_token_by_hash(
        &self,
        request: StorageTokenHashRevoke,
    ) -> Result<StorageMutationOutcome<Option<StorageUpstreamSession>>, StorageError> {
        observed_backend!(self, Token, revoke_token_by_hash(request))
    }

    async fn revoke_all_principal_tokens(
        &self,
        request: StoragePrincipalTokensRevoke,
    ) -> Result<StorageMutationOutcome<StorageTokenRevocations>, StorageError> {
        observed_backend!(self, Token, revoke_all_principal_tokens(request))
    }
}

#[async_trait]
impl AuthorizationDataStorage for StorageHandle {
    async fn load_authorization_resources(
        &self,
        query: StorageAuthorizationResourcesQuery,
    ) -> Result<Vec<StorageAuthorizationResource>, StorageError> {
        observed_backend!(self, AuthorizationData, load_authorization_resources(query))
    }

    async fn get_authorization_principal(
        &self,
        principal_id: PrincipalId,
    ) -> Result<StorageAuthorizationPrincipal, StorageError> {
        observed_backend!(
            self,
            AuthorizationData,
            get_authorization_principal(principal_id)
        )
    }

    async fn is_authorization_principal_group_member(
        &self,
        query: StorageAuthorizationGroupMembershipQuery,
    ) -> Result<bool, StorageError> {
        observed_backend!(
            self,
            AuthorizationData,
            is_authorization_principal_group_member(query)
        )
    }

    async fn list_authorization_classes(
        &self,
        query: StorageAuthorizationResourceIds,
    ) -> Result<Vec<StorageAuthorizationClassResource>, StorageError> {
        observed_backend!(self, AuthorizationData, list_authorization_classes(query))
    }

    async fn list_authorization_objects(
        &self,
        query: StorageAuthorizationResourceIds,
    ) -> Result<Vec<StorageAuthorizationObjectResource>, StorageError> {
        observed_backend!(self, AuthorizationData, list_authorization_objects(query))
    }

    async fn authorize_local_collection_batch(
        &self,
        queries: Vec<StorageAuthorizationCollectionAccessQuery>,
    ) -> Result<Vec<bool>, StorageError> {
        observed_backend!(
            self,
            AuthorizationData,
            authorize_local_collection_batch(queries)
        )
    }

    async fn authorize_local_collection(
        &self,
        query: StorageAuthorizationCollectionAccessQuery,
    ) -> Result<bool, StorageError> {
        observed_backend!(self, AuthorizationData, authorize_local_collection(query))
    }

    async fn authorize_local_collections(
        &self,
        query: StorageAuthorizationCollectionsAccessQuery,
    ) -> Result<bool, StorageError> {
        observed_backend!(self, AuthorizationData, authorize_local_collections(query))
    }

    async fn list_local_authorized_collections(
        &self,
        query: StorageAuthorizationCollectionsQuery,
    ) -> Result<Vec<StorageAuthorizationCollection>, StorageError> {
        observed_backend!(
            self,
            AuthorizationData,
            list_local_authorized_collections(query)
        )
    }

    async fn load_authorization_collection_candidates(
        &self,
        query: StorageAuthorizationCollectionCandidateQuery,
    ) -> Result<StorageCandidatePage<StorageAuthorizationCollection>, StorageError> {
        observed_backend!(
            self,
            AuthorizationData,
            load_authorization_collection_candidates(query)
        )
    }

    async fn load_authorization_group_candidates(
        &self,
        query: StorageAuthorizationGroupCandidateQuery,
    ) -> Result<StorageCandidatePage<StorageAuthorizationGroup>, StorageError> {
        observed_backend!(
            self,
            AuthorizationData,
            load_authorization_group_candidates(query)
        )
    }

    async fn get_authorization_policy_snapshot(
        &self,
    ) -> Result<Vec<StorageAuthorizationPolicySnapshotRow>, StorageError> {
        observed_backend!(self, AuthorizationData, get_authorization_policy_snapshot())
    }

    async fn list_local_collection_grants(
        &self,
        query: StorageAuthorizationCollectionGrantListQuery,
    ) -> Result<StoragePage<StorageAuthorizationGroupGrant>, StorageError> {
        observed_backend!(self, AuthorizationData, list_local_collection_grants(query))
    }

    async fn get_local_collection_grant(
        &self,
        key: StorageAuthorizationGrantKey,
    ) -> Result<Option<StorageAuthorizationGrant>, StorageError> {
        observed_backend!(self, AuthorizationData, get_local_collection_grant(key))
    }

    async fn get_local_collection_permission_set(
        &self,
        query: StorageAuthorizationPermissionSetQuery,
    ) -> Result<StorageAuthorizationPermissionSet, StorageError> {
        observed_backend!(
            self,
            AuthorizationData,
            get_local_collection_permission_set(query)
        )
    }

    async fn apply_local_collection_grant(
        &self,
        mutation: StorageAuthorizationGrantMutation,
    ) -> Result<StorageMutationOutcome<StorageAuthorizationGrant>, StorageError> {
        observed_backend!(
            self,
            AuthorizationData,
            apply_local_collection_grant(mutation)
        )
    }

    async fn revoke_local_collection_grant(
        &self,
        mutation: StorageAuthorizationGrantMutation,
    ) -> Result<StorageMutationOutcome<StorageAuthorizationGrant>, StorageError> {
        observed_backend!(
            self,
            AuthorizationData,
            revoke_local_collection_grant(mutation)
        )
    }

    async fn revoke_all_local_collection_grants(
        &self,
        request: StorageAuthorizationGrantDelete,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        observed_backend!(
            self,
            AuthorizationData,
            revoke_all_local_collection_grants(request)
        )
    }
}
