use std::sync::{Arc, Mutex};

use crate::{ApiRequestExactTotal, ApiRequestRejection, StorageError};

/// History rows selected for one synchronous API request, including lookahead
/// and candidates sent for delegated authorization.
#[derive(Clone, Debug, Default)]
pub struct StorageHistoryPageBudget(Arc<Mutex<Usage>>);

#[derive(Debug, Default)]
struct Usage {
    rows: i64,
    bytes: u64,
}

impl StorageHistoryPageBudget {
    pub const MAX_BYTES: u64 = 64 * 1024 * 1024;

    /// Reserve a complete selected batch before its variable-length rows leave
    /// the adapter. Rereading the same row consumes the allowance again.
    pub fn charge(&self, rows: i64, bytes: u64) -> Result<(), StorageError> {
        let rows = ApiRequestExactTotal::new(rows)?.get();
        let mut usage = self
            .0
            .lock()
            .map_err(|_| StorageError::internal("History page accounting unavailable"))?;
        let rows = ApiRequestExactTotal::new(usage.rows + rows)?.get();
        let bytes = usage
            .bytes
            .checked_add(bytes)
            .filter(|&n| n <= Self::MAX_BYTES)
            .ok_or_else(|| StorageError::api_request(ApiRequestRejection::SourceBytes))?;
        *usage = Usage { rows, bytes };
        Ok(())
    }
}
