use super::super::*;
use chrono::{DateTime, Utc};
use hubuum_domain::ResourceRevision;
use hubuum_domain::{InteractionBrowserBinding, InteractionDigest};
use hubuum_storage_core::StorageTokenRevocations;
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
impl AuthenticationStorage for PostgresStorage {
    async fn create_auth_interaction(
        &self,
        request: StorageInteractionCreate,
    ) -> Result<StorageInteractionView, StorageError> {
        crate::operations::auth_interactions::create(self.runtime(), request)
            .await
            .map_err(StorageError::from)
    }
    async fn bind_auth_interaction_browser(
        &self,
        code: InteractionDigest,
        browser: InteractionBrowserBinding,
    ) -> Result<StorageInteractionOutcome, StorageError> {
        crate::operations::auth_interactions::bind_browser(self.runtime(), code, browser)
            .await
            .map_err(StorageError::from)
    }
    async fn advance_auth_interaction(
        &self,
        command: StorageInteractionCommand,
    ) -> Result<StorageInteractionOutcome, StorageError> {
        crate::operations::auth_interactions::advance(self.runtime(), command)
            .await
            .map_err(StorageError::from)
    }
    async fn complete_auth_interaction(
        &self,
        request: StorageInteractionComplete,
    ) -> Result<StorageInteractionCompletion, StorageError> {
        crate::operations::auth_interactions::complete(self.runtime(), request)
            .await
            .map_err(StorageError::from)
    }
    async fn revoke_auth_interaction_session(
        &self,
        access: StorageInteractionAccess,
        context: EventContext,
    ) -> Result<StorageMutationOutcome<Option<StorageUpstreamSession>>, StorageError> {
        crate::operations::auth_interactions::revoke(self.runtime(), access, context)
            .await
            .map_err(StorageError::from)
    }
    async fn purge_auth_interactions(&self, limit: usize) -> Result<usize, StorageError> {
        crate::operations::auth_interactions::purge(self.runtime(), limit)
            .await
            .map_err(StorageError::from)
    }

    async fn record_credential_creation(
        &self,
        token: TokenId,
        creation: StorageCredentialCreation,
    ) -> Result<(), StorageError> {
        crate::operations::credential_activity::creation(self.runtime(), token, creation)
            .await
            .map_err(StorageError::from)
    }
    async fn observe_credential_source(
        &self,
        token: TokenId,
        source: ObservedSource,
        policy: CredentialActivityPolicy,
    ) -> Result<(), StorageError> {
        crate::operations::credential_activity::observe(self.runtime(), token, source, policy)
            .await
            .map_err(StorageError::from)
    }
    async fn credential_activity(
        &self,
        query: StorageActivityQuery,
    ) -> Result<StorageCredentialActivity, StorageError> {
        crate::operations::credential_activity::read(self.runtime(), query)
            .await
            .map_err(StorageError::from)
    }
    async fn purge_credential_sources(
        &self,
        policy: CredentialActivityPolicy,
        limit: usize,
    ) -> Result<usize, StorageError> {
        crate::operations::credential_activity::purge(self.runtime(), policy, limit)
            .await
            .map_err(StorageError::from)
    }

    async fn create_auth_session(
        &self,
        request: StorageSessionCreate,
    ) -> Result<StorageMutationOutcome<StorageSessionIssued>, StorageError> {
        crate::operations::auth_sessions::create(self.runtime(), request)
            .await
            .map_err(StorageError::from)
    }
    async fn refresh_principal(
        &self,
        credential: RefreshCredential,
        client: hubuum_storage_core::SessionClientId,
    ) -> Result<hubuum_storage_core::RefreshPrincipal, StorageError> {
        crate::operations::auth_sessions::refresh_principal(self.runtime(), credential, client)
            .await
            .map_err(StorageError::from)
    }
    async fn rotate_auth_session(
        &self,
        request: StorageSessionRotate,
    ) -> Result<StorageMutationOutcome<StorageSessionRotation>, StorageError> {
        crate::operations::auth_sessions::rotate(self.runtime(), request)
            .await
            .map_err(StorageError::from)
    }
    async fn revoke_auth_sessions(
        &self,
        target: SessionRevocation,
        context: EventContext,
    ) -> Result<StorageMutationOutcome<StorageTokenRevocations>, StorageError> {
        crate::operations::auth_sessions::revoke(self.runtime(), target, context)
            .await
            .map_err(StorageError::from)
    }
    async fn purge_auth_sessions(&self, limit: usize) -> Result<usize, StorageError> {
        crate::operations::auth_sessions::purge(self.runtime(), limit)
            .await
            .map_err(StorageError::from)
    }

    async fn authenticate_bearer_token(
        &self,
        attempt: StorageAuthenticationAttempt,
    ) -> Result<StorageAuthenticatedToken, StorageError> {
        crate::operations::authentication::authenticate_bearer_token(self.runtime(), attempt)
            .await
            .map_err(StorageError::from)
    }

    async fn get_authentication_identity(
        &self,
        principal_id: PrincipalId,
    ) -> Result<StorageAuthenticationIdentity, StorageError> {
        crate::operations::authentication::get_authentication_identity(
            self.runtime(),
            principal_id.id(),
        )
        .await
        .map_err(StorageError::from)
    }

    async fn get_authentication_token_scope(
        &self,
        query: StorageAuthenticationTokenScopeQuery,
    ) -> Result<Option<StorageAuthenticationTokenScope>, StorageError> {
        crate::operations::authentication::get_authentication_token_scope(self.runtime(), query)
            .await
            .map_err(StorageError::from)
    }
}

#[async_trait]
impl LocalIdentityCredentialStorage for PostgresStorage {
    async fn is_default_admin_bootstrap_required(&self) -> Result<bool, StorageError> {
        crate::operations::bootstrap::is_default_admin_bootstrap_required(self.runtime())
            .await
            .map_err(StorageError::from)
    }

    async fn bootstrap_default_admin(
        &self,
        request: StorageDefaultAdminBootstrap,
    ) -> Result<bool, StorageError> {
        crate::operations::bootstrap::bootstrap_default_admin(self.runtime(), request)
            .await
            .map_err(StorageError::from)
    }

    async fn reset_local_password(
        &self,
        request: StorageLocalPasswordReset,
    ) -> Result<StorageMutationOutcome<usize>, StorageError> {
        crate::operations::identity_credentials::reset_local_password(self.runtime(), request)
            .await
            .map_err(StorageError::from)
    }
}

#[async_trait]
impl IdentityScopeStorage for PostgresStorage {
    async fn ensure_identity_scope(
        &self,
        request: StorageIdentityScopeEnsure,
    ) -> Result<StorageIdentityScope, StorageError> {
        crate::operations::identity_scope::ensure_identity_scope(self.runtime(), request)
            .await
            .map_err(StorageError::from)
    }

    async fn resolve_identity_scope_name(
        &self,
        scope_id: IdentityScopeId,
    ) -> Result<String, StorageError> {
        crate::operations::identity_scope::resolve_identity_scope_name(
            self.runtime(),
            scope_id.id(),
        )
        .await
        .map_err(StorageError::from)
    }

    async fn resolve_identity_scope_names(
        &self,
        scope_ids: Vec<IdentityScopeId>,
    ) -> Result<Vec<(IdentityScopeId, String)>, StorageError> {
        let scope_ids = scope_ids.into_iter().map(IdentityScopeId::id).collect();
        crate::operations::identity_scope::resolve_identity_scope_names(self.runtime(), scope_ids)
            .await?
            .into_iter()
            .map(identity_scope_from_persisted)
            .collect()
    }
}

fn identity_scope_from_persisted(
    (id, name): (i32, String),
) -> Result<(IdentityScopeId, String), StorageError> {
    IdentityScopeId::new(id)
        .map(|id| (id, name))
        .map_err(|error| {
            StorageError::from(PostgresStorageError::invalid_persisted_value(
                "identity scope identifier",
                error,
            ))
        })
}

#[async_trait]
impl GroupMembershipStorage for PostgresStorage {
    async fn get_principal_group(
        &self,
        principal_id: PrincipalId,
        group_id: GroupId,
    ) -> Result<StoragePrincipalGroup, StorageError> {
        crate::operations::identity_principals::get_principal_group(
            self.runtime(),
            principal_id.id(),
            group_id.id(),
        )
        .await
        .map_err(StorageError::from)
    }

    async fn list_principal_groups(
        &self,
        query: StoragePrincipalGroupListQuery,
    ) -> Result<StoragePage<StorageIdentityGroup>, StorageError> {
        crate::operations::group::list_principal_groups(self.runtime(), query)
            .await
            .map_err(StorageError::from)
    }

    async fn is_human_owner_group_member(
        &self,
        principal_id: PrincipalId,
        owner_group_id: GroupId,
    ) -> Result<bool, StorageError> {
        crate::operations::identity_principals::is_human_owner_group_member(
            self.runtime(),
            principal_id.id(),
            owner_group_id.id(),
        )
        .await
        .map_err(StorageError::from)
    }

    async fn load_group_member_principals(
        &self,
        group_id: GroupId,
    ) -> Result<Vec<StoragePrincipal>, StorageError> {
        crate::operations::group::load_group_member_principals(self.runtime(), group_id.id())
            .await
            .map_err(StorageError::from)
    }

    async fn list_group_members(
        &self,
        group_id: GroupId,
        query_options: QueryOptions,
    ) -> Result<StoragePage<StorageGroupMember>, StorageError> {
        crate::operations::group::list_group_members(self.runtime(), group_id.id(), query_options)
            .await
            .map_err(StorageError::from)
    }

    async fn add_group_member(
        &self,
        principal_id: PrincipalId,
        group_id: GroupId,
        context: &EventContext,
    ) -> Result<StorageMutationOutcome<StoragePrincipalGroup>, StorageError> {
        crate::operations::group::add_group_member(
            self.runtime(),
            principal_id.id(),
            group_id.id(),
            context,
        )
        .await
        .map_err(StorageError::from)
    }

    async fn remove_group_member(
        &self,
        principal_id: PrincipalId,
        group_id: GroupId,
        context: &EventContext,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        crate::operations::group::remove_group_member(
            self.runtime(),
            principal_id.id(),
            group_id.id(),
            context,
        )
        .await
        .map_err(StorageError::from)
    }
}

#[async_trait]
impl ServiceAccountStorage for PostgresStorage {
    async fn is_service_account_disabled(
        &self,
        principal_id: PrincipalId,
    ) -> Result<bool, StorageError> {
        crate::operations::identity_principals::is_service_account_disabled(
            self.runtime(),
            principal_id.id(),
        )
        .await
        .map_err(StorageError::from)
    }

    async fn get_service_account(
        &self,
        service_account_id: ServiceAccountId,
    ) -> Result<StorageServiceAccount, StorageError> {
        crate::operations::service_account::get_service_account(
            self.runtime(),
            service_account_id.id(),
        )
        .await
        .map_err(StorageError::from)
    }

    async fn get_service_account_details(
        &self,
        service_account_id: ServiceAccountId,
    ) -> Result<StorageServiceAccountDetails, StorageError> {
        crate::operations::service_account::get_service_account_details(
            self.runtime(),
            service_account_id.id(),
        )
        .await
        .map_err(StorageError::from)
    }

    async fn list_manageable_service_accounts(
        &self,
        query: StorageServiceAccountListQuery,
    ) -> Result<StoragePage<StorageServiceAccountListItem>, StorageError> {
        crate::operations::service_account::list_manageable_service_accounts(self.runtime(), query)
            .await
            .map_err(StorageError::from)
    }

    async fn create_service_account(
        &self,
        request: StorageServiceAccountCreate,
    ) -> Result<StorageMutationOutcome<StorageServiceAccount>, StorageError> {
        crate::operations::service_account::create_service_account(self.runtime(), request)
            .await
            .map_err(StorageError::from)
    }

    async fn update_service_account(
        &self,
        request: StorageServiceAccountUpdate,
    ) -> Result<StorageMutationOutcome<StorageServiceAccount>, StorageError> {
        crate::operations::service_account::update_service_account(self.runtime(), request)
            .await
            .map_err(StorageError::from)
    }

    async fn disable_service_account(
        &self,
        request: StorageServiceAccountMutation,
    ) -> Result<StorageMutationOutcome<StorageServiceAccountDisableOutcome>, StorageError> {
        crate::operations::service_account::disable_service_account(self.runtime(), request)
            .await
            .map_err(StorageError::from)
    }

    async fn delete_service_account(
        &self,
        request: StorageServiceAccountMutation,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        crate::operations::service_account::delete_service_account(self.runtime(), request)
            .await
            .map_err(StorageError::from)
    }
}

#[async_trait]
impl ExternalIdentityStorage for PostgresStorage {
    async fn upstream_approval_session(
        &self,
        proof: hubuum_domain::FreshExternalAuthentication,
    ) -> Result<Option<hubuum_storage_core::StorageUpstreamApproval>, StorageError> {
        crate::operations::upstream_authentication::approval_session(self.runtime(), proof)
            .await
            .map_err(StorageError::from)
    }
    async fn fail_upstream_renewal(
        &self,
        claim: hubuum_storage_core::StorageUpstreamClaim,
        failure: StorageUpstreamFailure,
    ) -> Result<(), StorageError> {
        crate::operations::upstream_authentication::fail(self.runtime(), claim, failure)
            .await
            .map_err(StorageError::from)
    }
    async fn claim_upstream_credential(
        &self,
        revision: ResourceRevision,
        principal: PrincipalId,
        observed_verification: Option<DateTime<Utc>>,
    ) -> Result<hubuum_storage_core::StorageUpstreamClaimOutcome, StorageError> {
        crate::operations::upstream_authentication::claim(
            self.runtime(),
            revision,
            principal,
            observed_verification,
        )
        .await
        .map_err(StorageError::from)
    }
    async fn finish_upstream_renewal(
        &self,
        request: hubuum_storage_core::StorageUpstreamRenewal,
    ) -> Result<(), StorageError> {
        crate::operations::upstream_authentication::finish(self.runtime(), request)
            .await
            .map_err(StorageError::from)
    }
    async fn upstream_logout_credentials(
        &self,
        target: StorageUpstreamRevocation,
    ) -> Result<Vec<StorageUpstreamSession>, StorageError> {
        crate::operations::upstream_authentication::logout_credentials(self.runtime(), target)
            .await
            .map_err(StorageError::from)
    }
    async fn find_external_identity(
        &self,
        identity: hubuum_domain::ExternalIdentity,
    ) -> Result<Option<PrincipalId>, StorageError> {
        crate::operations::external_identity::find_external_identity(self.runtime(), identity)
            .await
            .map_err(StorageError::from)
    }

    async fn get_external_principal_state(
        &self,
        principal_id: PrincipalId,
    ) -> Result<Option<StorageExternalPrincipalState>, StorageError> {
        crate::operations::external_identity::get_external_principal_state(
            self.runtime(),
            principal_id.id(),
        )
        .await
        .map_err(StorageError::from)
    }

    async fn claim_ldap_refresh(
        &self,
        revision: ResourceRevision,
        principal: PrincipalId,
        observed: StorageExternalPrincipalState,
    ) -> Result<Option<LdapRefreshClaim>, StorageError> {
        crate::operations::external_identity::claim_ldap_refresh(
            self.runtime(),
            revision,
            principal,
            observed,
        )
        .await
        .map_err(StorageError::from)
    }

    async fn finish_ldap_refresh(
        &self,
        claim: LdapRefreshClaim,
        result: Result<StorageExternalUserSync, StorageExternalSyncFailure>,
    ) -> Result<bool, StorageError> {
        crate::operations::external_identity::finish_ldap_refresh(self.runtime(), claim, result)
            .await
            .map_err(StorageError::from)
    }

    async fn record_external_sync_failure(
        &self,
        revision: ResourceRevision,
        principal_id: PrincipalId,
        failure: StorageExternalSyncFailure,
    ) -> Result<(), StorageError> {
        crate::operations::external_identity::record_external_sync_failure(
            self.runtime(),
            revision,
            principal_id.id(),
            failure,
        )
        .await
        .map_err(StorageError::from)
    }

    async fn sync_external_user(
        &self,
        revision: ResourceRevision,
        request: StorageExternalUserSync,
    ) -> Result<StorageMutationOutcome<StorageSyncedHuman>, StorageError> {
        crate::operations::external_identity::sync_external_user(self.runtime(), revision, request)
            .await
            .map_err(StorageError::from)
    }
}

#[async_trait]
impl UserStorage for PostgresStorage {
    async fn get_user(&self, id: UserId) -> Result<StorageUser, StorageError> {
        crate::operations::user::get_user(self.runtime(), id.id())
            .await
            .map_err(StorageError::from)
    }

    async fn get_user_by_name(
        &self,
        identity_scope: String,
        name: String,
    ) -> Result<StorageUser, StorageError> {
        crate::operations::user::get_user_by_name(self.runtime(), identity_scope, name)
            .await
            .map_err(StorageError::from)
    }

    async fn get_user_details(&self, id: UserId) -> Result<StorageUserDetails, StorageError> {
        crate::operations::user::get_user_details(self.runtime(), id.id())
            .await
            .map_err(StorageError::from)
    }

    async fn list_users(
        &self,
        query: StorageUserListQuery,
    ) -> Result<StoragePage<StorageUserListItem>, StorageError> {
        crate::operations::user::list_users(self.runtime(), query)
            .await
            .map_err(StorageError::from)
    }

    async fn create_user(
        &self,
        request: StorageUserCreate,
    ) -> Result<StorageMutationOutcome<StorageUser>, StorageError> {
        crate::operations::user::create_user(self.runtime(), request)
            .await
            .map_err(StorageError::from)
    }

    async fn update_user(
        &self,
        request: StorageUserUpdate,
    ) -> Result<StorageMutationOutcome<StorageUser>, StorageError> {
        crate::operations::user::update_user(self.runtime(), request)
            .await
            .map_err(StorageError::from)
    }

    async fn set_user_password(
        &self,
        request: StorageUserPasswordUpdate,
    ) -> Result<StorageMutationOutcome<usize>, StorageError> {
        crate::operations::user::set_user_password(self.runtime(), request)
            .await
            .map_err(StorageError::from)
    }

    async fn delete_user(
        &self,
        request: StorageUserDelete,
    ) -> Result<StorageMutationOutcome<usize>, StorageError> {
        crate::operations::user::delete_user(self.runtime(), request)
            .await
            .map_err(StorageError::from)
    }

    async fn anonymize_user(
        &self,
        request: StorageUserAnonymize,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        crate::operations::user::anonymize_user(self.runtime(), request)
            .await
            .map_err(StorageError::from)
    }
}

#[async_trait]
impl TokenStorage for PostgresStorage {
    async fn create_credential_approval(
        &self,
        request: hubuum_storage_core::StorageCredentialApprovalCreate,
    ) -> Result<
        StorageMutationOutcome<hubuum_storage_core::StorageCredentialApprovalMetadata>,
        StorageError,
    > {
        crate::operations::credential_approval::create(self.runtime(), request)
            .await
            .map_err(StorageError::from)
    }
    async fn get_credential_approval(
        &self,
        id: i32,
    ) -> Result<hubuum_storage_core::StorageCredentialApprovalMetadata, StorageError> {
        crate::operations::credential_approval::get(self.runtime(), id)
            .await
            .map_err(StorageError::from)
    }

    async fn list_retained_tokens(
        &self,
        query: StorageTokenListQuery,
    ) -> Result<StoragePage<StorageTokenMetadata>, StorageError> {
        crate::operations::token::list_retained_tokens(self.runtime(), query)
            .await
            .map_err(StorageError::from)
    }

    async fn token_key_usage(
        &self,
        observation: StorageTokenObservation,
    ) -> Result<Vec<StorageTokenKeyUsage>, StorageError> {
        crate::operations::token::token_key_usage(self.runtime(), observation)
            .await
            .map_err(StorageError::from)
    }

    async fn create_token(
        &self,
        request: StorageTokenCreate,
    ) -> Result<StorageMutationOutcome<StorageTokenMetadata>, StorageError> {
        crate::operations::token::create_token(self.runtime(), request)
            .await
            .map_err(StorageError::from)
    }

    async fn renew_token(
        &self,
        request: StorageTokenRenew,
    ) -> Result<StorageMutationOutcome<StorageTokenMetadata>, StorageError> {
        crate::operations::token::renew_token(self.runtime(), request)
            .await
            .map_err(StorageError::from)
    }

    async fn get_token_metadata(
        &self,
        principal_id: PrincipalId,
        token_id: TokenId,
        observation: StorageTokenObservation,
    ) -> Result<StorageTokenMetadata, StorageError> {
        crate::operations::token::get_token_metadata(
            self.runtime(),
            principal_id.id(),
            token_id.id(),
            observation,
        )
        .await
        .map_err(StorageError::from)
    }

    async fn load_token_metadata_by_ids(
        &self,
        token_ids: Vec<TokenId>,
        observation: StorageTokenObservation,
    ) -> Result<Vec<StorageTokenMetadata>, StorageError> {
        let token_ids = token_ids.into_iter().map(TokenId::id).collect();
        crate::operations::token::load_token_metadata_by_ids(self.runtime(), token_ids, observation)
            .await
            .map_err(StorageError::from)
    }

    async fn revoke_token(
        &self,
        request: StorageTokenRevoke,
    ) -> Result<StorageMutationOutcome<StorageTokenRevocations>, StorageError> {
        crate::operations::token::revoke_token(self.runtime(), request)
            .await
            .map_err(StorageError::from)
    }

    async fn revoke_token_by_hash(
        &self,
        request: StorageTokenHashRevoke,
    ) -> Result<StorageMutationOutcome<Option<StorageUpstreamSession>>, StorageError> {
        crate::operations::token::revoke_token_by_hash(self.runtime(), request)
            .await
            .map_err(StorageError::from)
    }

    async fn revoke_all_principal_tokens(
        &self,
        request: StoragePrincipalTokensRevoke,
    ) -> Result<StorageMutationOutcome<StorageTokenRevocations>, StorageError> {
        crate::operations::token::revoke_all_principal_tokens(self.runtime(), request)
            .await
            .map_err(StorageError::from)
    }
}

#[async_trait]
impl AuthorizationDataStorage for PostgresStorage {
    async fn load_authorization_resources(
        &self,
        query: StorageAuthorizationResourcesQuery,
    ) -> Result<Vec<StorageAuthorizationResource>, StorageError> {
        crate::operations::authorization::load_authorization_resources(self.runtime(), query)
            .await
            .map_err(StorageError::from)
    }

    async fn get_authorization_principal(
        &self,
        principal_id: PrincipalId,
    ) -> Result<StorageAuthorizationPrincipal, StorageError> {
        crate::operations::authorization::get_authorization_principal(
            self.runtime(),
            principal_id.id(),
        )
        .await
        .map_err(StorageError::from)
    }

    async fn is_authorization_principal_group_member(
        &self,
        query: StorageAuthorizationGroupMembershipQuery,
    ) -> Result<bool, StorageError> {
        crate::operations::authorization::is_authorization_principal_group_member(
            self.runtime(),
            query,
        )
        .await
        .map_err(StorageError::from)
    }

    async fn list_authorization_classes(
        &self,
        query: StorageAuthorizationResourceIds,
    ) -> Result<Vec<StorageAuthorizationClassResource>, StorageError> {
        crate::operations::authorization::list_authorization_classes(self.runtime(), query)
            .await
            .map_err(StorageError::from)
    }

    async fn list_authorization_objects(
        &self,
        query: StorageAuthorizationResourceIds,
    ) -> Result<Vec<StorageAuthorizationObjectResource>, StorageError> {
        crate::operations::authorization::list_authorization_objects(self.runtime(), query)
            .await
            .map_err(StorageError::from)
    }

    async fn authorize_local_collection_batch(
        &self,
        queries: Vec<StorageAuthorizationCollectionAccessQuery>,
    ) -> Result<Vec<bool>, StorageError> {
        crate::operations::authorization::authorize_local_collection_batch(self.runtime(), queries)
            .await
            .map_err(StorageError::from)
    }

    async fn authorize_local_collection(
        &self,
        query: StorageAuthorizationCollectionAccessQuery,
    ) -> Result<bool, StorageError> {
        crate::operations::authorization::authorize_local_collection(self.runtime(), query)
            .await
            .map_err(StorageError::from)
    }

    async fn authorize_local_collections(
        &self,
        query: StorageAuthorizationCollectionsAccessQuery,
    ) -> Result<bool, StorageError> {
        crate::operations::authorization::authorize_local_collections(self.runtime(), query)
            .await
            .map_err(StorageError::from)
    }

    async fn list_local_authorized_collections(
        &self,
        query: StorageAuthorizationCollectionsQuery,
    ) -> Result<Vec<StorageAuthorizationCollection>, StorageError> {
        crate::operations::authorization::list_local_authorized_collections(self.runtime(), query)
            .await
            .map_err(StorageError::from)
    }

    async fn load_authorization_collection_candidates(
        &self,
        query: StorageAuthorizationCollectionCandidateQuery,
    ) -> Result<StorageCandidatePage<StorageAuthorizationCollection>, StorageError> {
        crate::operations::authorization::load_authorization_collection_candidates(
            self.runtime(),
            query,
        )
        .await
        .map_err(StorageError::from)
    }

    async fn load_authorization_group_candidates(
        &self,
        query: StorageAuthorizationGroupCandidateQuery,
    ) -> Result<StorageCandidatePage<StorageAuthorizationGroup>, StorageError> {
        crate::operations::authorization::load_authorization_group_candidates(self.runtime(), query)
            .await
            .map_err(StorageError::from)
    }

    async fn get_authorization_policy_snapshot(
        &self,
    ) -> Result<Vec<StorageAuthorizationPolicySnapshotRow>, StorageError> {
        crate::operations::authorization::get_authorization_policy_snapshot(self.runtime())
            .await
            .map_err(StorageError::from)
    }

    async fn list_local_collection_grants(
        &self,
        query: StorageAuthorizationCollectionGrantListQuery,
    ) -> Result<StoragePage<StorageAuthorizationGroupGrant>, StorageError> {
        crate::operations::authorization::list_local_collection_grants(self.runtime(), query)
            .await
            .map_err(StorageError::from)
    }

    async fn get_local_collection_grant(
        &self,
        key: StorageAuthorizationGrantKey,
    ) -> Result<Option<StorageAuthorizationGrant>, StorageError> {
        crate::operations::authorization::get_local_collection_grant(self.runtime(), key)
            .await
            .map_err(StorageError::from)
    }

    async fn get_local_collection_permission_set(
        &self,
        query: StorageAuthorizationPermissionSetQuery,
    ) -> Result<StorageAuthorizationPermissionSet, StorageError> {
        crate::operations::authorization::get_local_collection_permission_set(self.runtime(), query)
            .await
            .map_err(StorageError::from)
    }

    async fn apply_local_collection_grant(
        &self,
        mutation: StorageAuthorizationGrantMutation,
    ) -> Result<StorageMutationOutcome<StorageAuthorizationGrant>, StorageError> {
        crate::operations::authorization::apply_local_collection_grant(self.runtime(), mutation)
            .await
            .map_err(StorageError::from)
    }

    async fn revoke_local_collection_grant(
        &self,
        mutation: StorageAuthorizationGrantMutation,
    ) -> Result<StorageMutationOutcome<StorageAuthorizationGrant>, StorageError> {
        crate::operations::authorization::revoke_local_collection_grant(self.runtime(), mutation)
            .await
            .map_err(StorageError::from)
    }

    async fn revoke_all_local_collection_grants(
        &self,
        request: StorageAuthorizationGrantDelete,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        crate::operations::authorization::revoke_all_local_collection_grants(
            self.runtime(),
            request,
        )
        .await
        .map_err(StorageError::from)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invalid_persisted_identity_scope_ids_are_backend_failures() {
        let error = identity_scope_from_persisted((0, "invalid".to_string()))
            .expect_err("non-positive persisted scope identifiers must fail validation");

        assert_eq!(error.kind(), StorageErrorKind::Backend);
    }
}
