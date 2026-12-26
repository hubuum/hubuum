use super::*;

#[async_trait]
impl GroupStorage for StorageHandle {
    async fn list_groups(
        &self,
        query: StorageGroupListQuery,
    ) -> Result<StoragePage<StorageIdentityGroup>, StorageError> {
        observed_backend!(self, Group, list_groups(query))
    }

    async fn get_group(&self, group_id: GroupId) -> Result<StorageIdentityGroup, StorageError> {
        observed_backend!(self, Group, get_group(group_id))
    }

    async fn resolve_group_identity_scope_name(
        &self,
        group_id: GroupId,
    ) -> Result<String, StorageError> {
        observed_backend!(self, Group, resolve_group_identity_scope_name(group_id))
    }

    async fn create_group(
        &self,
        command: StorageGroupCreate,
        context: &EventContext,
    ) -> Result<StorageMutationOutcome<StorageIdentityGroup>, StorageError> {
        observed_backend!(self, Group, create_group(command, context))
    }

    async fn update_group(
        &self,
        group_id: GroupId,
        update: StorageGroupUpdate,
        context: &EventContext,
    ) -> Result<StorageMutationOutcome<StorageIdentityGroup>, StorageError> {
        observed_backend!(self, Group, update_group(group_id, update, context))
    }

    async fn delete_group(
        &self,
        group_id: GroupId,
        context: &EventContext,
    ) -> Result<StorageMutationOutcome<usize>, StorageError> {
        observed_backend!(self, Group, delete_group(group_id, context))
    }
}

#[async_trait]
impl PrincipalStorage for StorageHandle {
    async fn get_principal(
        &self,
        principal_id: PrincipalId,
    ) -> Result<StoragePrincipal, StorageError> {
        observed_backend!(self, Principal, get_principal(principal_id))
    }

    async fn get_principal_settings(
        &self,
        principal_id: PrincipalId,
    ) -> Result<StoragePrincipalSettings, StorageError> {
        observed_backend!(self, Principal, get_principal_settings(principal_id))
    }

    async fn update_principal_settings(
        &self,
        principal_id: PrincipalId,
        mutation: StoragePrincipalSettingsMutation,
        context: &EventContext,
    ) -> Result<StorageMutationOutcome<StoragePrincipalSettings>, StorageError> {
        observed_backend!(
            self,
            Principal,
            update_principal_settings(principal_id, mutation, context)
        )
    }
}

#[async_trait]
impl CollectionAuthorizationQueryStorage for StorageHandle {
    async fn load_principal_collection_permissions(
        &self,
        query: StorageAuthorizationPrincipalCollectionQuery,
    ) -> Result<Vec<StorageAuthorizationGroupGrant>, StorageError> {
        observed_backend!(
            self,
            CollectionAuthorizationQuery,
            load_principal_collection_permissions(query)
        )
    }

    async fn list_all_principal_collection_permissions(
        &self,
        principal_id: PrincipalId,
    ) -> Result<Vec<StorageAuthorizationPolicySnapshotRow>, StorageError> {
        observed_backend!(
            self,
            CollectionAuthorizationQuery,
            list_all_principal_collection_permissions(principal_id)
        )
    }

    async fn list_principal_collection_permissions(
        &self,
        query: StorageAuthorizationPrincipalCollectionPageQuery,
    ) -> Result<StoragePage<StorageAuthorizationGroupGrant>, StorageError> {
        observed_backend!(
            self,
            CollectionAuthorizationQuery,
            list_principal_collection_permissions(query)
        )
    }

    async fn list_effective_principal_collection_permissions(
        &self,
        query: StorageAuthorizationPrincipalCollectionQuery,
    ) -> Result<Vec<StorageAuthorizationEffectiveGroupGrant>, StorageError> {
        observed_backend!(
            self,
            CollectionAuthorizationQuery,
            list_effective_principal_collection_permissions(query)
        )
    }

    async fn list_visible_collections(
        &self,
        query: StorageAuthorizationCollectionVisibilityQuery,
    ) -> Result<Vec<StorageAuthorizationCollection>, StorageError> {
        observed_backend!(
            self,
            CollectionAuthorizationQuery,
            list_visible_collections(query)
        )
    }

    async fn has_group_collection_permission(
        &self,
        query: StorageAuthorizationGroupCollectionQuery,
    ) -> Result<bool, StorageError> {
        observed_backend!(
            self,
            CollectionAuthorizationQuery,
            has_group_collection_permission(query)
        )
    }

    async fn list_effective_group_collection_permissions(
        &self,
        collection_id: CollectionId,
        group_id: GroupId,
    ) -> Result<Vec<StorageAuthorizationEffectiveGroupGrant>, StorageError> {
        observed_backend!(
            self,
            CollectionAuthorizationQuery,
            list_effective_group_collection_permissions(collection_id, group_id)
        )
    }

    async fn load_groups_with_collection_permission(
        &self,
        query: StorageAuthorizationCollectionGroupsQuery,
    ) -> Result<Vec<StorageAuthorizationGroup>, StorageError> {
        observed_backend!(
            self,
            CollectionAuthorizationQuery,
            load_groups_with_collection_permission(query)
        )
    }

    async fn list_groups_with_collection_permission(
        &self,
        query: StorageAuthorizationCollectionGroupsPageQuery,
    ) -> Result<StoragePage<StorageAuthorizationGroup>, StorageError> {
        observed_backend!(
            self,
            CollectionAuthorizationQuery,
            list_groups_with_collection_permission(query)
        )
    }
}
