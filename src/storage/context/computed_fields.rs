use super::*;

#[async_trait]
impl ComputedFieldStorage for StorageHandle {
    async fn get_computed_field_state(
        &self,
        class_id: ClassId,
    ) -> Result<StorageClassComputationState, StorageError> {
        observed_backend!(self, ComputedField, get_computed_field_state(class_id))
    }

    async fn list_shared_computed_fields(
        &self,
        class_id: ClassId,
    ) -> Result<Vec<StorageComputedFieldDefinition>, StorageError> {
        observed_backend!(self, ComputedField, list_shared_computed_fields(class_id))
    }

    async fn list_personal_computed_fields(
        &self,
        query: StoragePersonalComputedFieldListQuery,
    ) -> Result<StoragePage<StorageComputedFieldDefinition>, StorageError> {
        observed_backend!(self, ComputedField, list_personal_computed_fields(query))
    }

    async fn get_computed_field(
        &self,
        definition_id: ComputedFieldDefinitionId,
    ) -> Result<StorageComputedFieldDefinition, StorageError> {
        observed_backend!(self, ComputedField, get_computed_field(definition_id))
    }

    async fn create_shared_computed_field(
        &self,
        request: StorageSharedComputedFieldCreate,
    ) -> Result<StorageMutationOutcome<StorageComputedFieldMutation>, StorageError> {
        observed_backend!(self, ComputedField, create_shared_computed_field(request))
    }

    async fn update_shared_computed_field(
        &self,
        request: StorageSharedComputedFieldUpdate,
    ) -> Result<StorageMutationOutcome<StorageComputedFieldMutation>, StorageError> {
        observed_backend!(self, ComputedField, update_shared_computed_field(request))
    }

    async fn delete_shared_computed_field(
        &self,
        request: StorageSharedComputedFieldDelete,
    ) -> Result<StorageMutationOutcome<StorageClassComputationState>, StorageError> {
        observed_backend!(self, ComputedField, delete_shared_computed_field(request))
    }

    async fn create_personal_computed_field(
        &self,
        request: StoragePersonalComputedFieldCreate,
    ) -> Result<StorageMutationOutcome<StorageComputedFieldDefinition>, StorageError> {
        observed_backend!(self, ComputedField, create_personal_computed_field(request))
    }

    async fn update_personal_computed_field(
        &self,
        request: StoragePersonalComputedFieldUpdate,
    ) -> Result<StorageMutationOutcome<StorageComputedFieldDefinition>, StorageError> {
        observed_backend!(self, ComputedField, update_personal_computed_field(request))
    }

    async fn delete_personal_computed_field(
        &self,
        request: StoragePersonalComputedFieldDelete,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        observed_backend!(self, ComputedField, delete_personal_computed_field(request))
    }

    async fn request_computed_field_rebuild(
        &self,
        request: StorageComputedFieldRebuildRequest,
    ) -> Result<StorageClassComputationState, StorageError> {
        observed_backend!(self, ComputedField, request_computed_field_rebuild(request))
    }

    async fn execute_computed_field_rebuild(
        &self,
        lease: StorageTaskLease,
    ) -> Result<StorageTask, StorageError> {
        observed_backend!(self, ComputedField, execute_computed_field_rebuild(lease))
    }
}
