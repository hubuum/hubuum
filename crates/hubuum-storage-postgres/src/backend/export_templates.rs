use async_trait::async_trait;
use hubuum_domain::{CollectionId, ExportTemplateId};

use hubuum_storage_core::{
    ExportTemplateStorage, StorageError, StorageExportTemplate, StorageExportTemplateCreate,
    StorageExportTemplateDelete, StorageExportTemplateListQuery, StorageExportTemplateReplace,
    StorageExportTemplateRun, StorageExportTemplateRunTarget, StorageMutationOutcome, StoragePage,
};

use super::PostgresStorage;

#[async_trait]
impl ExportTemplateStorage for PostgresStorage {
    async fn get_export_template(
        &self,
        template_id: ExportTemplateId,
    ) -> Result<StorageExportTemplate, StorageError> {
        crate::operations::export_template::get_export_template(self.runtime(), template_id.id())
            .await
            .map_err(StorageError::from)
    }

    async fn get_export_template_run(
        &self,
        target: &StorageExportTemplateRunTarget,
    ) -> Result<StorageExportTemplateRun, StorageError> {
        crate::operations::export_template::get_export_template_run(self.runtime(), target)
            .await
            .map_err(StorageError::from)
    }

    async fn list_export_templates(
        &self,
        query: StorageExportTemplateListQuery,
    ) -> Result<StoragePage<StorageExportTemplate>, StorageError> {
        crate::operations::export_template::list_export_templates(self.runtime(), query)
            .await
            .map_err(StorageError::from)
    }

    async fn list_export_templates_in_collection(
        &self,
        collection_id: CollectionId,
        exclude_template_id: Option<ExportTemplateId>,
    ) -> Result<Vec<StorageExportTemplate>, StorageError> {
        crate::operations::export_template::list_export_templates_in_collection(
            self.runtime(),
            collection_id.id(),
            exclude_template_id.map(ExportTemplateId::id),
        )
        .await
        .map_err(StorageError::from)
    }

    async fn create_export_template(
        &self,
        request: StorageExportTemplateCreate,
    ) -> Result<StorageMutationOutcome<StorageExportTemplate>, StorageError> {
        crate::operations::export_template::create_export_template(self.runtime(), request)
            .await
            .map_err(StorageError::from)
    }

    async fn replace_export_template(
        &self,
        request: StorageExportTemplateReplace,
    ) -> Result<StorageMutationOutcome<StorageExportTemplate>, StorageError> {
        crate::operations::export_template::replace_export_template(self.runtime(), request)
            .await
            .map_err(StorageError::from)
    }

    async fn delete_export_template(
        &self,
        request: StorageExportTemplateDelete,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        crate::operations::export_template::delete_export_template(self.runtime(), request)
            .await
            .map_err(StorageError::from)
    }
}
