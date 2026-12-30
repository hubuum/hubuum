use async_trait::async_trait;

use super::*;

#[async_trait]
impl TransactionStorage for StorageHandle {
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
        observed_backend!(
            self,
            Transaction,
            with_transaction(event_context, operation)
        )
    }
}
