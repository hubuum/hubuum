use super::*;
use hubuum_storage_core::{
    QueryUsageStorage, StorageQueryUsageCreate, StorageQueryUsageDeclaration,
    StorageQueryUsageDelete, StorageQueryUsageReplace, StorageQueryUsageScope,
};

#[async_trait]
impl QueryUsageStorage for StorageHandle {
    async fn list_query_usage(
        &self,
        request: StorageQueryUsageScope,
    ) -> Result<Vec<StorageQueryUsageDeclaration>, StorageError> {
        observed_backend!(self, QueryUsage, list_query_usage(request))
    }
    async fn create_query_usage(
        &self,
        request: StorageQueryUsageCreate,
    ) -> Result<StorageMutationOutcome<StorageQueryUsageDeclaration>, StorageError> {
        observed_backend!(self, QueryUsage, create_query_usage(request))
    }
    async fn replace_query_usage(
        &self,
        request: StorageQueryUsageReplace,
    ) -> Result<StorageMutationOutcome<StorageQueryUsageDeclaration>, StorageError> {
        observed_backend!(self, QueryUsage, replace_query_usage(request))
    }
    async fn delete_query_usage(
        &self,
        request: StorageQueryUsageDelete,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        observed_backend!(self, QueryUsage, delete_query_usage(request))
    }
}

impl StorageHandle {
    pub(crate) async fn analyze_query_usage(
        &self,
        scope: StorageQueryUsageScope,
        proposed: Vec<hubuum_storage_core::StorageQueryUsagePattern>,
    ) -> Result<hubuum_storage_core::StorageQueryUsageAnalysis, StorageError> {
        use hubuum_storage_core::{
            StorageQueryUsageAnalysis, StorageQueryUsageAnalysisRequest,
            StorageQueryUsageAnalysisStatus,
        };
        let settings = self.query_observation_settings(&self.applied_runtime_settings());
        let request = StorageQueryUsageAnalysisRequest::try_new(
            scope,
            proposed,
            self.inner
                .query_observations
                .snapshot_with_settings(scope.class_id(), settings),
        )
        .map_err(|error| error.into_request_error())?;
        self.observe_storage_call(self.backend_name(), StorageCapability::QueryUsage, "analyze_query_usage", async {
            match &self.inner.query_usage_analysis {
                Some(provider) => provider.analyze_query_usage(request).await,
                None => {
                    // Recheck the authorized class scope even when analysis is unavailable.
                    self.list_query_usage(scope).await?;
                    let mut report = StorageQueryUsageAnalysis::new(StorageQueryUsageAnalysisStatus::Unavailable, request.into_observations());
                    report.limitation("The selected storage backend has no query usage analysis provider. Declarations remain valid and query behavior is unchanged.");
                    Ok(report)
                }
            }
        }).await
    }
}
