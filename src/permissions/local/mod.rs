use hubuum_domain::{CollectionId, PrincipalId};
use std::time::Instant;

use async_trait::async_trait;

use crate::errors::ApiError;
use crate::events::EventContext;
use crate::models::identity::LOCAL_IDENTITY_SCOPE;
use crate::models::search::QueryOptions;
use crate::models::{
    Collection, CollectionID, GroupID, GroupPermission, Permission, Permissions, PermissionsList,
};
use crate::pagination::{SKIPPED_TOTAL_COUNT, prepare_db_pagination};
use crate::permissions::storage::{
    collection_from_storage, grant_from_storage, group_grant_from_storage, permission_to_storage,
};

use crate::storage::{
    AuthorizationDataStorage, StorageAuthorizationCollectionAccessQuery,
    StorageAuthorizationCollectionGrantListQuery, StorageAuthorizationCollectionsQuery,
    StorageAuthorizationGrantDelete, StorageAuthorizationGrantKey,
    StorageAuthorizationGrantMutation, StorageAuthorizationGroupMembershipQuery, StorageHandle,
};

use super::backend::{CompleteCollectionCandidateLimit, PermissionBackend};
use super::observability::{record_authorize_many, record_is_admin, record_reverse_query};
use super::types::{PermissionDecision, PermissionRequest, PrincipalRef};

const BACKEND_KIND: &str = "local";

/// Built-in permission backend backed by the mandatory authorization storage
/// contract.
///
/// Policy decisions and grant management use backend-neutral requests and
/// DTOs. The selected storage adapter owns its persistence and query details.
pub struct LocalPermissionBackend {
    storage: StorageHandle,
    admin_groupname: String,
}

impl LocalPermissionBackend {
    pub(crate) fn new(storage: StorageHandle, admin_groupname: String) -> Self {
        Self {
            storage,
            admin_groupname,
        }
    }
    fn admin_query(
        &self,
        principal: PrincipalId,
    ) -> Result<StorageAuthorizationGroupMembershipQuery, ApiError> {
        let identity_scope = crate::config::get_config()?
            .admin_identity_scope
            .clone()
            .unwrap_or_else(|| LOCAL_IDENTITY_SCOPE.to_string());
        Ok(StorageAuthorizationGroupMembershipQuery::new(
            principal,
            &self.admin_groupname,
            identity_scope,
        ))
    }
}

#[async_trait]
impl PermissionBackend for LocalPermissionBackend {
    async fn authorize_many(
        &self,
        principal: &PrincipalRef,
        requests: Vec<PermissionRequest>,
    ) -> Result<Vec<PermissionDecision>, ApiError> {
        use super::types::ResourceKind;

        let start = Instant::now();
        let request_count = requests.len();
        let is_admin = self.is_admin(principal).await?;

        let decisions = if is_admin {
            vec![PermissionDecision::Allow; request_count]
        } else {
            let mut checks = Vec::new();
            let mut ranges = Vec::with_capacity(request_count);
            for request in requests {
                let collections = match request.resource.kind() {
                    ResourceKind::System => None,
                    ResourceKind::ClassRelation | ResourceKind::ObjectRelation => {
                        match (
                            request.resource.fields().from_collection_id,
                            request.resource.fields().to_collection_id,
                        ) {
                            (Some(from), Some(to)) if from == to => Some(vec![from]),
                            (Some(from), Some(to)) => Some(vec![from, to]),
                            _ => None,
                        }
                    }
                    _ => request.resource.collection_id().map(|id| vec![id]),
                };
                ranges.push(
                    collections
                        .map(|collections| {
                            let start = checks.len();
                            for collection in collections {
                                checks.push(StorageAuthorizationCollectionAccessQuery::new(
                                    PrincipalId::new(principal.user_id)?,
                                    CollectionId::new(collection)?,
                                    request
                                        .permissions
                                        .iter()
                                        .copied()
                                        .map(permission_to_storage),
                                ));
                            }
                            Ok::<_, ApiError>(start..checks.len())
                        })
                        .transpose()?,
                );
            }
            let expected = checks.len();
            let allowed = self
                .storage
                .authorize_local_collection_batch(checks)
                .await?;
            if allowed.len() != expected {
                return Err(ApiError::InternalServerError(
                    "Storage returned an unexpected number of collection decisions".into(),
                ));
            }
            ranges
                .into_iter()
                .map(|range| {
                    if range.is_some_and(|range| allowed[range].iter().all(|allowed| *allowed)) {
                        PermissionDecision::Allow
                    } else {
                        PermissionDecision::Deny
                    }
                })
                .collect::<Vec<_>>()
        };

        let allow_count = decisions
            .iter()
            .filter(|decision| **decision == PermissionDecision::Allow)
            .count();
        let deny_count = decisions.len() - allow_count;
        record_authorize_many(
            BACKEND_KIND,
            request_count,
            request_count,
            allow_count,
            deny_count,
            start.elapsed(),
        );
        Ok(decisions)
    }

    async fn collections_user_can(
        &self,
        principal: &PrincipalRef,
        permissions: &[Permissions],
        candidate_limit: CompleteCollectionCandidateLimit,
    ) -> Result<Vec<Collection>, ApiError> {
        let start = Instant::now();
        let query = StorageAuthorizationCollectionsQuery::new(
            PrincipalId::new(principal.user_id)?,
            permissions.iter().copied().map(permission_to_storage),
        );
        let rows = self
            .storage
            .list_local_authorized_collections(query)
            .await?
            .into_iter()
            .map(collection_from_storage)
            .collect::<Result<Vec<_>, _>>()?;
        if rows.len() > candidate_limit.get() {
            return Err(ApiError::ServiceUnavailable(format!(
                "Local authorization collection enumeration exceeds the requested {}-candidate bound",
                candidate_limit.get()
            )));
        }
        record_reverse_query(
            BACKEND_KIND,
            "collections_user_can",
            rows.len(),
            rows.len(),
            start.elapsed(),
        );
        Ok(rows)
    }

    async fn groups_with_permissions_on(
        &self,
        collection_id: CollectionID,
        permissions_filter: &[Permissions],
        page: &QueryOptions,
    ) -> Result<(Vec<GroupPermission>, i64), ApiError> {
        let start = Instant::now();
        let prepared_page = prepare_db_pagination::<GroupPermission>(page)?;
        let query = StorageAuthorizationCollectionGrantListQuery::new(
            collection_id,
            permissions_filter
                .iter()
                .copied()
                .map(permission_to_storage),
            prepared_page,
        );
        let (rows, total) = self
            .storage
            .list_local_collection_grants(query)
            .await?
            .into_parts();
        let rows = rows
            .into_iter()
            .map(group_grant_from_storage)
            .collect::<Result<Vec<_>, _>>()?;
        let observed_total = total
            .and_then(|value| usize::try_from(value).ok())
            .unwrap_or(rows.len());
        record_reverse_query(
            BACKEND_KIND,
            "groups_with_permissions_on",
            observed_total,
            rows.len(),
            start.elapsed(),
        );
        Ok((rows, total.unwrap_or(SKIPPED_TOTAL_COUNT)))
    }

    async fn group_permission_on(
        &self,
        collection_id: CollectionID,
        group_id: GroupID,
    ) -> Result<Option<Permission>, ApiError> {
        let start = Instant::now();
        let key = StorageAuthorizationGrantKey::new(collection_id, group_id);
        let result = self
            .storage
            .get_local_collection_grant(key)
            .await
            .map(|grant| grant.map(grant_from_storage))
            .map_err(ApiError::from);
        let result_count = result
            .as_ref()
            .map(|row| row.is_some() as usize)
            .unwrap_or(0);
        record_reverse_query(
            BACKEND_KIND,
            "group_permission_on",
            1,
            result_count,
            start.elapsed(),
        );
        result
    }

    async fn apply_permissions(
        &self,
        collection_id: CollectionID,
        group_id: GroupID,
        list: PermissionsList,
        replace_existing: bool,
    ) -> Result<Permission, ApiError> {
        let mutation = StorageAuthorizationGrantMutation::new(
            StorageAuthorizationGrantKey::new(collection_id, group_id),
            list.iter().copied().map(permission_to_storage),
            replace_existing,
            EventContext::system(),
        );
        Ok(grant_from_storage(
            self.storage
                .apply_local_collection_grant(mutation)
                .await?
                .into_value(),
        ))
    }

    async fn revoke_permissions(
        &self,
        collection_id: CollectionID,
        group_id: GroupID,
        list: PermissionsList,
    ) -> Result<Permission, ApiError> {
        let mutation = StorageAuthorizationGrantMutation::new(
            StorageAuthorizationGrantKey::new(collection_id, group_id),
            list.iter().copied().map(permission_to_storage),
            false,
            EventContext::system(),
        );
        Ok(grant_from_storage(
            self.storage
                .revoke_local_collection_grant(mutation)
                .await?
                .into_value(),
        ))
    }

    async fn revoke_all(
        &self,
        collection_id: CollectionID,
        group_id: GroupID,
    ) -> Result<(), ApiError> {
        let request = StorageAuthorizationGrantDelete::new(
            StorageAuthorizationGrantKey::new(collection_id, group_id),
            EventContext::system(),
        );
        self.storage
            .revoke_all_local_collection_grants(request)
            .await?
            .into_value();
        Ok(())
    }

    fn supports_mutation(&self) -> bool {
        true
    }

    fn kind(&self) -> &'static str {
        BACKEND_KIND
    }

    fn local_admin_membership(
        &self,
        principal: PrincipalId,
    ) -> Result<Option<StorageAuthorizationGroupMembershipQuery>, ApiError> {
        self.admin_query(principal).map(Some)
    }

    async fn is_admin(&self, principal: &PrincipalRef) -> Result<bool, ApiError> {
        let start = Instant::now();
        let query = self.admin_query(PrincipalId::new(principal.user_id)?)?;
        let allowed = self
            .storage
            .is_authorization_principal_group_member(query)
            .await?;
        record_is_admin(BACKEND_KIND, allowed, start.elapsed());
        Ok(allowed)
    }

    fn supports_storage_visibility_filtering(&self) -> bool {
        true
    }

    fn uses_local_permission_store(&self) -> bool {
        true
    }

    fn supports_permission_provenance(&self) -> bool {
        true
    }
}
