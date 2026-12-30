//! PostgreSQL-owned connection and transaction execution.

use hubuum_domain::JsonSchemaLimits;
use std::fmt;
use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, Instant};

use diesel::QueryableByName;
use diesel::result::{DatabaseErrorKind, Error as DieselError};
use diesel::sql_types::{BigInt, Bool, Integer, Text};
use diesel_async::{AsyncConnection, RunQueryDsl};
use hubuum_events_core::{EventContext, MutationProvenance, TraceLink};
use hubuum_storage_core::{
    HistoryArchiveExecutionPermit, HistoryProducerContext, HistoryReadContext, RuntimeOwner,
    StorageApiRequestPermit, StorageCallSite, StorageErrorKind, StorageExecutionPermit,
    StorageExecutionScope, StorageQueryBudget, StorageRevisionPrecondition, StorageTaskLease,
};
use hubuum_task_core::{TaskExecutionContext, TaskStopReason};
use tracing::{debug, warn};

use crate::revision::revision_owner_key;
use crate::{PostgresConnection, PostgresPool, PostgresPooledConnection, PostgresStorageError};

mod history_publication;
use history_publication::HistoryEntryMode;

/// Latest packaged checkpoint used by readiness regressions.
#[cfg(test)]
const REQUIRED_DATABASE_MIGRATION_VERSION: &str = env!("PACKAGED_POSTGRES_MIGRATION_VERSION");
// Parallel branch checkpoints cannot prove that every predecessor is present.
// Require the complete packaged set and reject migrations unknown to this binary.
include!(concat!(env!("OUT_DIR"), "/migration_versions.rs"));
const REQUIRED_DATABASE_MIGRATION_VERSIONS: &[&str] = KNOWN_DATABASE_MIGRATION_VERSIONS;
pub const DEFAULT_COMPUTED_REINDEX_BATCH_SIZE: NonZeroUsize = NonZeroUsize::new(100).unwrap();

/// Adapter-level observation hook supplied by the application composition root.
///
/// The PostgreSQL adapter owns the timing points because it knows when pool
/// acquisition and database operations actually begin and end. Applications
/// decide how to export those measurements without coupling this crate to a
/// metrics implementation or global registry.
pub trait PostgresObserver: Send + Sync {
    fn connection_acquired(&self, _call_site: StorageCallSite, _duration: Duration) {}

    fn connection_acquisition_failed(&self, _call_site: StorageCallSite, _duration: Duration) {}

    fn operation_finished(
        &self,
        _call_site: StorageCallSite,
        _operation: &'static str,
        _duration: Duration,
        _error: Option<StorageErrorKind>,
    ) {
    }

    fn computed_evaluation(&self, _scope: &'static str, _error_codes: &[&'static str]) {}

    fn computed_live_fallback(&self) {}

    fn computed_read_repair(&self, _outcome: &'static str) {}

    fn revision_condition(&self, _outcome: &'static str) {}

    fn task_completed(
        &self,
        _kind: &'static str,
        _status: &'static str,
        _duration: Option<Duration>,
    ) {
    }

    fn computed_rebuild_finished(&self, _outcome: &'static str, _duration: Duration) {}

    fn computed_rebuild_batch(&self, _object_count: usize) {}
}

/// Explicit telemetry opt-out for tests, benchmarks, and one-shot maintenance
/// tools that intentionally do not export adapter observations.
///
/// Normal application composition should pass its own [`PostgresObserver`]
/// implementation to [`PostgresRuntime::new`].
#[derive(Debug, Default)]
pub struct NoopPostgresObserver;

impl PostgresObserver for NoopPostgresObserver {}

/// Runtime dependencies shared by PostgreSQL operations.
#[derive(Clone)]
pub struct PostgresRuntime {
    api_request_slots: Arc<tokio::sync::Semaphore>,
    schema_limits: JsonSchemaLimits,
    pool: PostgresPool,
    task_lease_pool: PostgresPool,
    computed_reindex_batch_size: NonZeroUsize,
    observer: Arc<dyn PostgresObserver>,
    runtime_owner: Option<RuntimeOwner>,
}

impl fmt::Debug for PostgresRuntime {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PostgresRuntime")
            .field("pool", &"<postgresql pool>")
            .field("task_lease_pool", &"<postgresql pool>")
            .field(
                "computed_reindex_batch_size",
                &self.computed_reindex_batch_size,
            )
            .field("observer", &"<postgresql observer>")
            .finish()
    }
}

/// Adjacent waits leading up to BEGIN. Keep the request semaphore separate
/// from the database pool, whose own acquisition timer starts later.
pub(crate) struct TransactionSetup {
    started: Instant,
    pub(crate) slot_us: u64,
    pub(crate) pool_us: u64,
}

impl TransactionSetup {
    pub(crate) fn new(started: Instant) -> Self {
        Self {
            started,
            slot_us: 0,
            pool_us: 0,
        }
    }

    fn elapsed_us(&self, at: Instant) -> u64 {
        u64::try_from(at.duration_since(self.started).as_micros()).unwrap_or(u64::MAX)
    }
}

impl PostgresRuntime {
    #[must_use]
    pub fn new(pool: PostgresPool, observer: Arc<dyn PostgresObserver>) -> Self {
        Self {
            api_request_slots: Arc::new(tokio::sync::Semaphore::new(1)),
            schema_limits: JsonSchemaLimits::default(),
            task_lease_pool: pool.clone(),
            computed_reindex_batch_size: DEFAULT_COMPUTED_REINDEX_BATCH_SIZE,
            pool,
            observer,
            runtime_owner: None,
        }
    }

    #[must_use]
    pub fn with_runtime_owner(mut self, owner: RuntimeOwner) -> Self {
        self.runtime_owner = Some(owner);
        self
    }

    #[must_use]
    pub fn with_api_request_execution_slots(mut self, slots: NonZeroUsize) -> Self {
        self.api_request_slots = Arc::new(tokio::sync::Semaphore::new(slots.get()));
        self
    }

    async fn acquire_api_request_slot(
        &self,
        context: &TransactionLocalContext,
    ) -> Result<Option<tokio::sync::OwnedSemaphorePermit>, PostgresStorageError> {
        let Some(permit) = context.api_request.as_ref().filter(|_| !context.exempt) else {
            return Ok(None);
        };
        let wait = self.api_request_slots.clone().acquire_owned();
        let bounded = tokio::time::timeout(
            Duration::from_millis(permit.policy().duration().milliseconds()),
            wait,
        );
        let result = if let Some(execution) = &context.task_execution {
            tokio::select! {
                result = bounded => result,
                reason = wait_for_task_stop(execution) => return Err(PostgresStorageError::task_stopped(reason)),
            }
        } else {
            bounded.await
        };
        result
            .map_err(|_| {
                PostgresStorageError::from(hubuum_storage_core::StorageError::api_request(
                    hubuum_storage_core::ApiRequestRejection::DeadlineExceeded,
                ))
            })?
            .map(Some)
            .map_err(|_| PostgresStorageError::unavailable("Request execution capacity closed"))
    }

    pub(crate) fn runtime_owner(&self) -> Option<&RuntimeOwner> {
        self.runtime_owner.as_ref()
    }

    /// Construct a runtime with an explicit telemetry opt-out.
    ///
    /// This is intended for tests, benchmarks, and one-shot maintenance tools.
    #[cfg(any(feature = "integration-test-support", feature = "benchmark-support"))]
    #[must_use]
    pub fn unobserved(pool: PostgresPool) -> Self {
        Self::new(pool, Arc::new(NoopPostgresObserver))
    }

    /// Use a small isolated pool for lease heartbeats.
    ///
    /// A worker may hold a connection from the execution pool while it renews
    /// its lease. Keeping renewal on a separate pool prevents that safety path
    /// from deadlocking behind the work it is protecting.
    #[must_use]
    pub fn with_schema_limits(mut self, schema_limits: JsonSchemaLimits) -> Self {
        self.schema_limits = schema_limits;
        self
    }

    #[must_use]
    pub const fn schema_limits(&self) -> JsonSchemaLimits {
        self.schema_limits
    }

    #[must_use]
    pub fn with_task_lease_pool(mut self, task_lease_pool: PostgresPool) -> Self {
        self.task_lease_pool = task_lease_pool;
        self
    }

    /// Configure the bounded number of objects rebuilt in one transaction.
    #[must_use]
    pub fn with_computed_reindex_batch_size(mut self, batch_size: NonZeroUsize) -> Self {
        self.computed_reindex_batch_size = batch_size;
        self
    }

    #[must_use]
    pub fn pool(&self) -> &PostgresPool {
        &self.pool
    }

    pub(crate) fn computed_reindex_batch_size(&self) -> usize {
        self.computed_reindex_batch_size.get()
    }

    #[tracing::instrument(name = "storage.pool.acquire", skip_all)]
    async fn acquire_connection_from<'pool>(
        &self,
        pool: &'pool PostgresPool,
    ) -> Result<PostgresPooledConnection<'pool>, PostgresStorageError> {
        let started_at = Instant::now();
        let call_site = ambient_storage_call_site();
        match pool.get().await {
            Ok(connection) => {
                #[cfg(feature = "query-capture")]
                let mut connection = connection;
                #[cfg(feature = "query-capture")]
                crate::configure_connection(&mut connection);
                let duration = started_at.elapsed();
                self.observer.connection_acquired(call_site, duration);
                debug!(
                    message = "storage backend connection acquired",
                    backend = "postgresql",
                    caller = call_site.as_str(),
                    elapsed_ms = duration.as_millis(),
                );
                Ok(connection)
            }
            Err(error) => {
                let duration = started_at.elapsed();
                self.observer
                    .connection_acquisition_failed(call_site, duration);
                warn!(
                    message = "storage backend connection acquisition failed",
                    backend = "postgresql",
                    caller = call_site.as_str(),
                    elapsed_ms = duration.as_millis(),
                    error = %error,
                );
                Err(error.into())
            }
        }
    }

    async fn acquire_connection(
        &self,
    ) -> Result<PostgresPooledConnection<'_>, PostgresStorageError> {
        let execution = AMBIENT_TASK_EXECUTION.try_with(Clone::clone).ok().flatten();
        if let Some(execution) = execution {
            execution
                .check()
                .map_err(PostgresStorageError::task_stopped)?;
            tokio::select! {
                result = self.acquire_connection_from(&self.pool) => result,
                reason = wait_for_task_stop(&execution) => Err(PostgresStorageError::task_stopped(reason)),
            }
        } else {
            self.acquire_connection_from(&self.pool).await
        }
    }

    pub async fn with_connection<F, R, E>(&self, operation: F) -> Result<R, PostgresStorageError>
    where
        F: for<'connection> AsyncFnOnce(&'connection mut PostgresConnection) -> Result<R, E>
            + for<'connection> SendAsyncFn<
                &'connection mut PostgresConnection,
                Result<R, E>,
                Fut: Send,
            > + Send,
        R: Send,
        E: Send,
        PostgresStorageError: From<E>,
    {
        self.with_connection_context(operation, TransactionLocalContext::ambient())
            .await
    }

    pub(crate) async fn with_control_connection<F, R, E>(
        &self,
        operation: F,
    ) -> Result<R, PostgresStorageError>
    where
        F: for<'connection> AsyncFnOnce(&'connection mut PostgresConnection) -> Result<R, E>
            + for<'connection> SendAsyncFn<
                &'connection mut PostgresConnection,
                Result<R, E>,
                Fut: Send,
            > + Send,
        R: Send,
        E: Send,
        PostgresStorageError: From<E>,
    {
        self.with_connection_context(operation, TransactionLocalContext::control())
            .await
    }

    /// Execute a read without installing mutation provenance. Query deadlines
    /// remain effective. Callers that can mutate must use `with_connection` or
    /// `with_transaction`, including read-repair and token activity updates.
    pub async fn with_read_connection<F, R, E>(
        &self,
        operation: F,
    ) -> Result<R, PostgresStorageError>
    where
        F: for<'connection> AsyncFnOnce(&'connection mut PostgresConnection) -> Result<R, E>
            + for<'connection> SendAsyncFn<
                &'connection mut PostgresConnection,
                Result<R, E>,
                Fut: Send,
            > + Send,
        R: Send,
        E: Send,
        PostgresStorageError: From<E>,
    {
        self.with_connection_context(operation, TransactionLocalContext::read_only())
            .await
    }

    async fn with_connection_context<F, R, E>(
        &self,
        operation: F,
        context: TransactionLocalContext,
    ) -> Result<R, PostgresStorageError>
    where
        F: for<'connection> AsyncFnOnce(&'connection mut PostgresConnection) -> Result<R, E>
            + for<'connection> SendAsyncFn<
                &'connection mut PostgresConnection,
                Result<R, E>,
                Fut: Send,
            > + Send,
        R: Send,
        E: Send,
        PostgresStorageError: From<E>,
    {
        let _request_slot = self.acquire_api_request_slot(&context).await?;
        let mut connection = if context.exempt {
            self.acquire_connection_from(&self.pool).await?
        } else {
            self.acquire_connection().await?
        };
        let started_at = Instant::now();
        let result = with_storage_callback(async {
            if context.is_empty() && (context.exempt || self.runtime_owner.is_none()) {
                operation(&mut connection)
                    .await
                    .map_err(PostgresStorageError::from)
            } else {
                connection
                    .transaction::<R, PostgresStorageError, _>(async move |connection| {
                        context.apply(connection).await?;
                        self.execute_controlled(connection, &context, operation)
                            .await
                    })
                    .await
            }
        })
        .await;
        self.record_completion("connection", started_at, &result);
        result
    }

    /// Run a lease heartbeat through the isolated task-lease pool.
    ///
    /// This keeps lease safety independent from connections held by task work
    /// while retaining the runtime's call-site attribution, logging, and
    /// telemetry implementation.
    pub async fn with_task_lease_connection<F, R, E>(
        &self,
        operation: F,
    ) -> Result<R, PostgresStorageError>
    where
        F: for<'connection> AsyncFnOnce(&'connection mut PostgresConnection) -> Result<R, E>
            + for<'connection> SendAsyncFn<
                &'connection mut PostgresConnection,
                Result<R, E>,
                Fut: Send,
            > + Send,
        R: Send,
        E: Send,
        PostgresStorageError: From<E>,
    {
        let context = TransactionLocalContext::control();
        let mut connection = self.acquire_connection_from(&self.task_lease_pool).await?;
        let started_at = Instant::now();
        let result = with_storage_callback(async {
            if context.is_empty() {
                operation(&mut connection)
                    .await
                    .map_err(PostgresStorageError::from)
            } else {
                connection
                    .transaction::<R, PostgresStorageError, _>(async move |connection| {
                        context.apply(connection).await?;
                        operation(connection)
                            .await
                            .map_err(PostgresStorageError::from)
                    })
                    .await
            }
        })
        .await;
        self.record_completion("task_lease_connection", started_at, &result);
        result
    }

    async fn execute_controlled<F, R, E>(
        &self,
        connection: &mut PostgresConnection,
        context: &TransactionLocalContext,
        operation: F,
    ) -> Result<R, PostgresStorageError>
    where
        F: for<'connection> AsyncFnOnce(&'connection mut PostgresConnection) -> Result<R, E>
            + for<'connection> SendAsyncFn<
                &'connection mut PostgresConnection,
                Result<R, E>,
                Fut: Send,
            > + Send,
        R: Send,
        E: Send,
        PostgresStorageError: From<E>,
    {
        let Some(execution) = context.task_execution.as_ref() else {
            self.require_application_execution(connection, context)
                .await?;
            return operation(connection)
                .await
                .map_err(PostgresStorageError::from);
        };
        execution
            .check()
            .map_err(PostgresStorageError::task_stopped)?;
        let pid = diesel::select(diesel::dsl::sql::<Integer>("pg_backend_pid()"))
            .get_result::<i32>(connection)
            .await?;
        // Authority lock waits belong to the same cancellation boundary as the
        // task's SQL. User cancellation must be able to cancel a blocked gate.
        let work = async {
            self.require_application_execution(connection, context)
                .await?;
            operation(connection)
                .await
                .map_err(PostgresStorageError::from)
        };
        tokio::pin!(work);
        let result = tokio::select! {
            result = &mut work => result,
            reason = wait_for_task_stop(execution) => {
                let cancel = async {
                    let mut cancel_connection = self.acquire_connection_from(&self.task_lease_pool).await?;
                    diesel::sql_query("SELECT pg_cancel_backend($1)")
                        .bind::<Integer,_>(pid).execute(&mut *cancel_connection).await?;
                    Ok::<_, PostgresStorageError>(())
                };
                // The reserved pool uses the same authenticated/TLS connection
                // setup as lease renewal. No driver/TLS types cross the contract.
                let _ = tokio::time::timeout(Duration::from_secs(2), cancel).await;
                let _ = work.await;
                return Err(PostgresStorageError::task_stopped(reason));
            }
        };
        execution
            .check()
            .map_err(PostgresStorageError::task_stopped)?;
        result
    }

    pub async fn with_transaction<F, R, E>(&self, operation: F) -> Result<R, PostgresStorageError>
    where
        F: for<'connection> AsyncFnOnce(&'connection mut PostgresConnection) -> Result<R, E>
            + for<'connection> SendAsyncFn<
                &'connection mut PostgresConnection,
                Result<R, E>,
                Fut: Send,
            > + Send,
        R: Send,
        E: Send,
        PostgresStorageError: From<E>,
    {
        self.with_transaction_context(operation, TransactionLocalContext::ambient())
            .await
    }

    pub(crate) async fn with_control_transaction<F, R, E>(
        &self,
        operation: F,
    ) -> Result<R, PostgresStorageError>
    where
        F: for<'connection> AsyncFnOnce(&'connection mut PostgresConnection) -> Result<R, E>
            + for<'connection> SendAsyncFn<
                &'connection mut PostgresConnection,
                Result<R, E>,
                Fut: Send,
            > + Send,
        R: Send,
        E: Send,
        PostgresStorageError: From<E>,
    {
        self.with_transaction_context(operation, TransactionLocalContext::control())
            .await
    }

    /// Same ambient transaction, optionally timing acquisition before BEGIN.
    pub(crate) fn with_transaction_setup<F, R, E>(
        &self,
        setup: Option<&mut TransactionSetup>,
        operation: F,
    ) -> impl Future<Output = Result<R, PostgresStorageError>> + Send
    where
        F: for<'connection> AsyncFnOnce(&'connection mut PostgresConnection) -> Result<R, E>
            + for<'connection> SendAsyncFn<
                &'connection mut PostgresConnection,
                Result<R, E>,
                Fut: Send,
            > + Send,
        R: Send,
        E: Send,
        PostgresStorageError: From<E>,
    {
        self.run_transaction(operation, TransactionLocalContext::ambient(), setup)
    }

    fn with_transaction_context<F, R, E>(
        &self,
        operation: F,
        context: TransactionLocalContext,
    ) -> impl Future<Output = Result<R, PostgresStorageError>> + Send
    where
        F: for<'connection> AsyncFnOnce(&'connection mut PostgresConnection) -> Result<R, E>
            + for<'connection> SendAsyncFn<
                &'connection mut PostgresConnection,
                Result<R, E>,
                Fut: Send,
            > + Send,
        R: Send,
        E: Send,
        PostgresStorageError: From<E>,
    {
        self.run_transaction(operation, context, None)
    }

    async fn run_transaction<F, R, E>(
        &self,
        operation: F,
        context: TransactionLocalContext,
        mut setup: Option<&mut TransactionSetup>,
    ) -> Result<R, PostgresStorageError>
    where
        F: for<'connection> AsyncFnOnce(&'connection mut PostgresConnection) -> Result<R, E>
            + for<'connection> SendAsyncFn<
                &'connection mut PostgresConnection,
                Result<R, E>,
                Fut: Send,
            > + Send,
        R: Send,
        E: Send,
        PostgresStorageError: From<E>,
    {
        let _request_slot = self.acquire_api_request_slot(&context).await?;
        if let Some(wait) = setup.as_deref_mut() {
            wait.slot_us = wait.elapsed_us(Instant::now());
        }
        let mut connection = if context.exempt {
            self.acquire_connection_from(&self.pool).await?
        } else {
            self.acquire_connection().await?
        };
        let started_at = Instant::now();
        if let Some(wait) = setup {
            wait.pool_us = wait.elapsed_us(started_at).saturating_sub(wait.slot_us);
        }
        let result = with_storage_callback(async {
            connection
                .transaction::<R, PostgresStorageError, _>(async move |connection| {
                    context.apply(connection).await?;
                    let value = self
                        .execute_controlled(&mut *connection, &context, operation)
                        .await?;
                    crate::reach_fault_point(
                        crate::PostgresFaultPoint::TransactionBeforeCommit,
                        Some(connection),
                    )
                    .await?;
                    if !context.exempt {
                        task_execution_checkpoint()?;
                    }
                    Ok(value)
                })
                .await
        })
        .await;
        self.record_completion("transaction", started_at, &result);
        result
    }

    /// Execute a repeatable-read, read-only snapshot transaction.
    ///
    /// PostgreSQL requires the isolation declaration to be the transaction's
    /// first statement, so ambient mutation and revision settings are
    /// intentionally not applied to this read-only operation.
    pub async fn with_read_only_snapshot<F, R, E>(
        &self,
        operation: F,
    ) -> Result<R, PostgresStorageError>
    where
        F: for<'connection> AsyncFnOnce(&'connection mut PostgresConnection) -> Result<R, E>
            + for<'connection> SendAsyncFn<
                &'connection mut PostgresConnection,
                Result<R, E>,
                Fut: Send,
            > + Send,
        R: Send,
        E: Send,
        PostgresStorageError: From<E>,
    {
        self.with_snapshot_context(operation, TransactionLocalContext::read_only())
            .await
    }

    pub(crate) async fn with_control_snapshot<F, R, E>(
        &self,
        operation: F,
    ) -> Result<R, PostgresStorageError>
    where
        F: for<'connection> AsyncFnOnce(&'connection mut PostgresConnection) -> Result<R, E>
            + for<'connection> SendAsyncFn<
                &'connection mut PostgresConnection,
                Result<R, E>,
                Fut: Send,
            > + Send,
        R: Send,
        E: Send,
        PostgresStorageError: From<E>,
    {
        self.with_snapshot_context(operation, TransactionLocalContext::control())
            .await
    }

    async fn with_snapshot_context<F, R, E>(
        &self,
        operation: F,
        context: TransactionLocalContext,
    ) -> Result<R, PostgresStorageError>
    where
        F: for<'connection> AsyncFnOnce(&'connection mut PostgresConnection) -> Result<R, E>
            + for<'connection> SendAsyncFn<
                &'connection mut PostgresConnection,
                Result<R, E>,
                Fut: Send,
            > + Send,
        R: Send,
        E: Send,
        PostgresStorageError: From<E>,
    {
        let _request_slot = self.acquire_api_request_slot(&context).await?;
        let mut connection = if context.exempt {
            self.acquire_connection_from(&self.pool).await?
        } else {
            self.acquire_connection().await?
        };
        let started_at = Instant::now();
        let result = with_storage_callback(async {
            connection
                .transaction::<R, PostgresStorageError, _>(async move |connection| {
                    diesel::sql_query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                        .execute(connection)
                        .await?;
                    context.apply(connection).await?;
                    self.execute_controlled(connection, &context, operation)
                        .await
                })
                .await
        })
        .await;
        self.record_completion("transaction", started_at, &result);
        result
    }

    async fn require_application_execution(
        &self,
        connection: &mut PostgresConnection,
        context: &TransactionLocalContext,
    ) -> Result<(), PostgresStorageError> {
        if context.exempt {
            return Ok(());
        }
        if let Some(owner) = &self.runtime_owner
            && context
                .application_access
                .as_ref()
                .and_then(StorageExecutionPermit::owner)
                != Some(owner)
        {
            return Err(PostgresStorageError::unavailable(
                "Bound runtime requires its captured application permit",
            ));
        }
        if let Some(permit) = &context.application_access {
            use diesel::sql_types::{Nullable, Uuid as SqlUuid};
            let allowed = diesel::select(
                diesel::dsl::sql::<Bool>("public.hubuum_application_execution_allowed(")
                    .bind::<Nullable<SqlUuid>, _>(permit.owner().map(RuntimeOwner::id))
                    .sql(",")
                    .bind::<Nullable<SqlUuid>, _>(permit.owner().map(RuntimeOwner::ownership_token))
                    .sql(",")
                    .bind::<SqlUuid, _>(permit.fence().incarnation())
                    .sql(",")
                    .bind::<BigInt, _>(permit.fence().revision())
                    .sql(")"),
            )
            .get_result::<bool>(connection)
            .await?;
            if !allowed {
                return Err(PostgresStorageError::unavailable(
                    "Application execution permit is stale, retired, or quarantined",
                ));
            }
        } else if context.task_execution.is_some() {
            require_deletion_execution(connection).await?;
        }
        let history = self.require_history_authority(connection, context).await?;
        self.require_api_request_execution(connection, context)
            .await?;
        self.require_history_publication(connection, context, history)
            .await
    }

    async fn require_api_request_execution(
        &self,
        connection: &mut PostgresConnection,
        context: &TransactionLocalContext,
    ) -> Result<(), PostgresStorageError> {
        if let Some(permit) = &context.api_request {
            use diesel::sql_types::Uuid as SqlUuid;
            let remaining = diesel::select(
                diesel::dsl::sql::<BigInt>("public.hubuum_api_request_execution(")
                    .bind::<SqlUuid, _>(permit.owner())
                    .sql(")"),
            )
            .get_result::<i64>(connection)
            .await?;
            let mut remaining = context.query_budget.map_or(remaining as u64, |budget| {
                (remaining as u64).min(budget.as_millis())
            });
            if let Some(execution) = &context.task_execution {
                remaining = remaining
                    .min(execution.remaining().as_millis().clamp(1, i32::MAX as u128) as u64);
            }
            diesel::sql_query("SELECT set_config('statement_timeout',$1,true)")
                .bind::<Text, _>(remaining.to_string())
                .execute(connection)
                .await?;
        }
        Ok(())
    }

    fn record_completion<R>(
        &self,
        operation: &'static str,
        started_at: Instant,
        result: &Result<R, PostgresStorageError>,
    ) {
        let duration = started_at.elapsed();
        let call_site = ambient_storage_call_site();
        self.observer.operation_finished(
            call_site,
            operation,
            duration,
            result.as_ref().err().map(|error| error.kind()),
        );
        log_completion(call_site, operation, duration, result);
    }

    pub(crate) fn record_computed_evaluation(
        &self,
        scope: &'static str,
        error_codes: &[&'static str],
    ) {
        self.observer.computed_evaluation(scope, error_codes);
    }

    pub(crate) fn record_computed_live_fallback(&self) {
        self.observer.computed_live_fallback();
    }

    pub(crate) fn record_computed_read_repair(&self, outcome: &'static str) {
        self.observer.computed_read_repair(outcome);
    }

    pub(crate) fn record_revision_condition(&self, outcome: &'static str) {
        self.observer.revision_condition(outcome);
    }

    pub(crate) fn record_task_completed(
        &self,
        kind: &'static str,
        status: &'static str,
        duration: Option<Duration>,
    ) {
        self.observer.task_completed(kind, status, duration);
    }

    pub(crate) fn record_computed_rebuild_finished(
        &self,
        outcome: &'static str,
        duration: Duration,
    ) {
        self.observer.computed_rebuild_finished(outcome, duration);
    }

    pub(crate) fn record_computed_rebuild_batch(&self, object_count: usize) {
        self.observer.computed_rebuild_batch(object_count);
    }
}

tokio::task_local! {
    static AMBIENT_APPLICATION_ACCESS: StorageExecutionPermit;
}

pub(crate) fn ambient_application_access() -> Option<StorageExecutionPermit> {
    AMBIENT_APPLICATION_ACCESS.try_with(Clone::clone).ok()
}

pub(crate) async fn with_application_access<F: Future>(
    permit: StorageExecutionPermit,
    future: F,
) -> F::Output {
    if ambient_application_access().is_some() {
        future.await
    } else {
        AMBIENT_APPLICATION_ACCESS.scope(permit, future).await
    }
}

pub(crate) fn current_execution_scope() -> StorageExecutionScope {
    let mut scope = StorageExecutionScope::default().with_call_site(ambient_storage_call_site());
    if AMBIENT_STORAGE_CALLBACK
        .try_with(|active| *active)
        .unwrap_or(false)
    {
        scope = scope.with_storage_callback();
    }
    if let Ok(Some(context)) = AMBIENT_HISTORY_READ.try_with(Clone::clone) {
        scope = scope.with_history_read(context);
    }
    if let Ok(Some(permit)) = AMBIENT_API_REQUEST.try_with(Clone::clone) {
        scope = scope.with_api_request(permit);
    }
    if let Some(permit) = ambient_application_access() {
        scope = scope.with_application_access(permit);
    }
    if let Ok(execution) = AMBIENT_TASK_EXECUTION.try_with(Clone::clone) {
        scope = scope.with_task_execution(execution);
    }
    if let Ok(lease) = AMBIENT_TASK_LEASE.try_with(Clone::clone) {
        scope = scope.with_task_lease(lease);
    }
    if let Ok(budget) = AMBIENT_QUERY_BUDGET.try_with(|value| *value) {
        scope = scope.with_query_budget(budget);
    }
    if let Ok(provenance) = AMBIENT_MUTATION_PROVENANCE.try_with(Clone::clone) {
        scope = scope.with_mutation_provenance(provenance);
    }
    if let Ok(precondition) = AMBIENT_REVISION_PRECONDITION.try_with(Clone::clone) {
        scope = scope.with_revision_precondition(precondition);
    }
    scope
}

pub(crate) fn run_in_scope_sync<F: FnOnce() -> R, R>(
    scope: StorageExecutionScope,
    operation: F,
) -> R {
    let scope = scope.nested_within(&current_execution_scope());
    // Preserve an inherited admission: nesting must not refresh old producers.
    let application =
        ambient_application_access().or_else(|| scope.application_access_override().cloned());
    let inner = || {
        AMBIENT_STORAGE_CALL_SITE.sync_scope(
            scope
                .call_site_override()
                .unwrap_or_else(ambient_storage_call_site),
            || {
                AMBIENT_TASK_EXECUTION.sync_scope(
                    scope.task_execution_override().cloned().unwrap_or_else(|| {
                        AMBIENT_TASK_EXECUTION
                            .try_with(Clone::clone)
                            .unwrap_or(None)
                    }),
                    || {
                        AMBIENT_QUERY_BUDGET.sync_scope(
                            scope.query_budget_override().unwrap_or_else(|| {
                                AMBIENT_QUERY_BUDGET.try_with(|v| *v).unwrap_or(None)
                            }),
                            || {
                                AMBIENT_MUTATION_PROVENANCE.sync_scope(
                                    scope
                                        .mutation_provenance_override()
                                        .cloned()
                                        .unwrap_or_else(|| {
                                            AMBIENT_MUTATION_PROVENANCE
                                                .try_with(Clone::clone)
                                                .unwrap_or(None)
                                        }),
                                    || {
                                        AMBIENT_REVISION_PRECONDITION.sync_scope(
                                            scope
                                                .revision_precondition_override()
                                                .cloned()
                                                .unwrap_or_else(|| {
                                                    AMBIENT_REVISION_PRECONDITION
                                                        .try_with(Clone::clone)
                                                        .unwrap_or(None)
                                                }),
                                            operation,
                                        )
                                    },
                                )
                            },
                        )
                    },
                )
            },
        )
    };
    let request = AMBIENT_API_REQUEST
        .try_with(Clone::clone)
        .unwrap_or(None)
        .or_else(|| scope.api_request_override().cloned());
    let history = scope.history_read_override().cloned();
    let callback = scope.storage_callback_active()
        || AMBIENT_STORAGE_CALLBACK
            .try_with(|active| *active)
            .unwrap_or(false);
    let run = || {
        AMBIENT_STORAGE_CALLBACK.sync_scope(callback, || {
            AMBIENT_HISTORY_READ.sync_scope(history, || {
                AMBIENT_API_REQUEST.sync_scope(request, || match application {
                    Some(permit) => AMBIENT_APPLICATION_ACCESS.sync_scope(permit, inner),
                    None => inner(),
                })
            })
        })
    };
    match scope.task_lease().cloned() {
        Some(lease) => AMBIENT_TASK_LEASE.sync_scope(lease, run),
        None => run(),
    }
}

tokio::task_local! {
    static AMBIENT_STORAGE_CALLBACK: bool;
}

pub(crate) fn with_storage_callback<F: Future>(future: F) -> impl Future<Output = F::Output> {
    // Transaction callbacks can contain large query futures. Keep that state
    // behind one pointer before adding task-local supervision, so callers do
    // not carry another inline copy through every enclosing async frame.
    AMBIENT_STORAGE_CALLBACK.scope(true, Box::pin(future))
}

pub(crate) fn ensure_no_storage_callback() -> Result<(), PostgresStorageError> {
    if AMBIENT_STORAGE_CALLBACK
        .try_with(|active| *active)
        .unwrap_or(false)
    {
        return Err(PostgresStorageError::unavailable(
            "History entry or settlement cannot nest inside a storage callback",
        ));
    }
    Ok(())
}

tokio::task_local! {
    static AMBIENT_HISTORY_READ: Option<HistoryReadContext>;
}

pub(crate) async fn with_history_read<F: Future>(
    context: HistoryReadContext,
    future: F,
) -> F::Output {
    if AMBIENT_HISTORY_READ
        .try_with(|current| {
            current
                .as_ref()
                .is_some_and(|parent| !context.is_restriction_of(parent))
        })
        .unwrap_or(false)
    {
        future.await
    } else {
        AMBIENT_HISTORY_READ.scope(Some(context), future).await
    }
}

tokio::task_local! {
    static AMBIENT_API_REQUEST: Option<StorageApiRequestPermit>;
}

pub(crate) async fn with_api_request<F: Future>(
    permit: StorageApiRequestPermit,
    future: F,
) -> F::Output {
    if AMBIENT_API_REQUEST
        .try_with(|current| current.is_some())
        .unwrap_or(false)
    {
        future.await
    } else {
        AMBIENT_API_REQUEST.scope(Some(permit), future).await
    }
}

tokio::task_local! {
    static AMBIENT_STORAGE_CALL_SITE: StorageCallSite;
}

tokio::task_local! {
    static AMBIENT_QUERY_BUDGET: Option<StorageQueryBudget>;
}

tokio::task_local! {
    static AMBIENT_TASK_EXECUTION: Option<TaskExecutionContext>;
    pub(crate) static AMBIENT_TASK_LEASE: StorageTaskLease;
}

pub(crate) async fn with_task_execution<F: Future>(
    execution: Option<TaskExecutionContext>,
    future: F,
) -> F::Output {
    AMBIENT_TASK_EXECUTION.scope(execution, future).await
}

pub(crate) fn task_execution_checkpoint() -> Result<(), PostgresStorageError> {
    AMBIENT_TASK_EXECUTION
        .try_with(|context| {
            context.as_ref().map_or(Ok(()), |execution| {
                execution
                    .check()
                    .map_err(PostgresStorageError::task_stopped)
            })
        })
        .unwrap_or(Ok(()))
}

async fn wait_for_task_stop(execution: &TaskExecutionContext) -> TaskStopReason {
    loop {
        if let Err(reason) = execution.check() {
            return reason;
        }
        tokio::time::sleep(execution.remaining().min(Duration::from_millis(50))).await;
    }
}

tokio::task_local! {
    static AMBIENT_MUTATION_PROVENANCE: Option<MutationProvenance>;
}

tokio::task_local! {
    static AMBIENT_REVISION_PRECONDITION: Option<StorageRevisionPrecondition>;
}

fn ambient_storage_call_site() -> StorageCallSite {
    AMBIENT_STORAGE_CALL_SITE
        .try_with(|call_site| *call_site)
        .unwrap_or_default()
}

/// Attribute adapter work performed while `future` is being polled.
pub async fn with_storage_call_site<F>(call_site: StorageCallSite, future: F) -> F::Output
where
    F: Future,
{
    AMBIENT_STORAGE_CALL_SITE.scope(call_site, future).await
}

/// Apply a backend-neutral query budget to adapter work in `future`.
pub async fn with_query_budget<F>(budget: Option<StorageQueryBudget>, future: F) -> F::Output
where
    F: Future,
{
    AMBIENT_QUERY_BUDGET.scope(budget, future).await
}

/// Attribute durable writes performed by adapter work in `future`.
pub async fn with_mutation_provenance<F>(
    provenance: Option<MutationProvenance>,
    future: F,
) -> F::Output
where
    F: Future,
{
    AMBIENT_MUTATION_PROVENANCE.scope(provenance, future).await
}

pub(crate) fn ambient_event_context() -> EventContext {
    AMBIENT_MUTATION_PROVENANCE
        .try_with(Clone::clone)
        .ok()
        .flatten()
        .map(EventContext::from_mutation)
        .unwrap_or_else(EventContext::system)
}

pub(crate) fn ambient_mutation_trace_link() -> Option<TraceLink> {
    AMBIENT_MUTATION_PROVENANCE
        .try_with(|provenance| {
            provenance
                .as_ref()
                .and_then(MutationProvenance::trace_link)
                .cloned()
        })
        .unwrap_or(None)
}

/// Apply an optimistic-concurrency assertion to adapter work in `future`.
pub async fn with_revision_precondition<F>(
    precondition: Option<StorageRevisionPrecondition>,
    future: F,
) -> F::Output
where
    F: Future,
{
    AMBIENT_REVISION_PRECONDITION
        .scope(precondition, future)
        .await
}

pub(crate) async fn assert_locked_revision_precondition(
    connection: &mut PostgresConnection,
    owner_key: &str,
    revision: crate::PostgresRevision,
) -> Result<(), PostgresStorageError> {
    let result = diesel::sql_query("SELECT hubuum_assert_revision_precondition($1, $2)")
        .bind::<Text, _>(owner_key)
        .bind::<BigInt, _>(revision.get())
        .execute(connection)
        .await;
    match result {
        Ok(_) => Ok(()),
        Err(DieselError::DatabaseError(DatabaseErrorKind::Unknown, ref info))
            if info.message() == "hubuum_stale_resource" =>
        {
            Err(PostgresStorageError::revision_conflict(
                "The resource changed since the supplied validator was issued",
                revision.into_domain(),
            ))
        }
        Err(error) => Err(PostgresStorageError::from(error)),
    }
}

/// Reject a conditional mutation when its authoritative row disappeared
/// before the adapter could lock it. Unconditional callers may continue with
/// their operation-specific missing-target behavior.
pub(crate) fn assert_revision_precondition_allows_missing_target(
    owner_key: &str,
) -> Result<(), PostgresStorageError> {
    let has_matching_precondition = AMBIENT_REVISION_PRECONDITION
        .try_with(|precondition| {
            precondition
                .as_ref()
                .is_some_and(|precondition| revision_owner_key(precondition.target()) == owner_key)
        })
        .unwrap_or(false);
    if has_matching_precondition {
        Err(PostgresStorageError::precondition_failed(
            "The resource changed since the supplied validator was issued",
            None,
        ))
    } else {
        Ok(())
    }
}

pub(crate) fn require_existing_revision_target<T>(
    target: Option<T>,
    owner_key: &str,
) -> Result<T, PostgresStorageError> {
    match target {
        Some(target) => Ok(target),
        None => {
            assert_revision_precondition_allows_missing_target(owner_key)?;
            Err(PostgresStorageError::not_found("Entity not found"))
        }
    }
}

/// Order productive task transactions against deletion intent commits. The
/// SECURITY DEFINER function holds the authority row FOR SHARE until transaction
/// completion, before application row and advisory locks are acquired.
pub(crate) async fn require_deletion_execution(
    connection: &mut PostgresConnection,
) -> Result<(), PostgresStorageError> {
    require_deletion_exposure(connection, "public.hubuum_deletion_execution_allowed()").await
}

async fn require_deletion_exposure(
    connection: &mut PostgresConnection,
    query: &'static str,
) -> Result<(), PostgresStorageError> {
    let allowed = diesel::select(diesel::dsl::sql::<Bool>(query))
        .get_result::<bool>(connection)
        .await?;
    if !allowed {
        return Err(PostgresStorageError::unavailable(
            "Deletion recovery quarantine prevents task execution and publication",
        ));
    }
    Ok(())
}

struct TransactionLocalContext {
    history_mode: HistoryEntryMode,
    archive_producer: Option<HistoryProducerContext>,
    history_read: Option<HistoryReadContext>,
    api_request: Option<StorageApiRequestPermit>,
    application_access: Option<StorageExecutionPermit>,
    exempt: bool,
    task_execution: Option<TaskExecutionContext>,
    query_budget: Option<StorageQueryBudget>,
    provenance: Option<MutationProvenance>,
    revision_precondition: Option<StorageRevisionPrecondition>,
}

impl TransactionLocalContext {
    fn control() -> Self {
        Self {
            history_mode: HistoryEntryMode::Read,
            archive_producer: None,
            history_read: None,
            api_request: None,
            application_access: None,
            exempt: true,
            task_execution: None,
            query_budget: AMBIENT_QUERY_BUDGET
                .try_with(|budget| *budget)
                .unwrap_or(None),
            provenance: None,
            revision_precondition: None,
        }
    }

    fn read_only() -> Self {
        Self {
            history_mode: HistoryEntryMode::Read,
            archive_producer: None,
            history_read: AMBIENT_HISTORY_READ.try_with(Clone::clone).unwrap_or(None),
            api_request: AMBIENT_API_REQUEST.try_with(Clone::clone).unwrap_or(None),
            application_access: ambient_application_access(),
            exempt: false,
            task_execution: AMBIENT_TASK_EXECUTION
                .try_with(Clone::clone)
                .unwrap_or(None),
            query_budget: AMBIENT_QUERY_BUDGET
                .try_with(|budget| *budget)
                .unwrap_or(None),
            provenance: None,
            revision_precondition: None,
        }
    }

    fn ambient() -> Self {
        Self {
            history_mode: HistoryEntryMode::Read,
            archive_producer: None,
            history_read: AMBIENT_HISTORY_READ.try_with(Clone::clone).unwrap_or(None),
            api_request: AMBIENT_API_REQUEST.try_with(Clone::clone).unwrap_or(None),
            application_access: ambient_application_access(),
            exempt: false,
            task_execution: AMBIENT_TASK_EXECUTION
                .try_with(Clone::clone)
                .unwrap_or(None),
            query_budget: AMBIENT_QUERY_BUDGET
                .try_with(|budget| *budget)
                .unwrap_or(None),
            provenance: AMBIENT_MUTATION_PROVENANCE
                .try_with(Clone::clone)
                .unwrap_or(None),
            revision_precondition: AMBIENT_REVISION_PRECONDITION
                .try_with(Clone::clone)
                .unwrap_or(None),
        }
    }

    fn is_empty(&self) -> bool {
        matches!(
            self.history_mode,
            HistoryEntryMode::Read
                | HistoryEntryMode::Authentication
                | HistoryEntryMode::ApiAdmission
        ) && self.history_read.is_none()
            && self.api_request.is_none()
            && self.application_access.is_none()
            && self.query_budget.is_none()
            && self.task_execution.is_none()
            && self.provenance.is_none()
            && self.revision_precondition.is_none()
    }

    async fn apply(&self, connection: &mut PostgresConnection) -> Result<(), PostgresStorageError> {
        let remaining = self
            .task_execution
            .as_ref()
            .map(|execution| {
                execution
                    .check()
                    .map_err(PostgresStorageError::task_stopped)?;
                // PostgreSQL statement_timeout is a signed 32-bit millisecond
                // setting, while a whole task may validly run for thirty days.
                Ok::<_, PostgresStorageError>(
                    execution.remaining().as_millis().clamp(1, i32::MAX as u128),
                )
            })
            .transpose()?;
        let query_limit = match (
            self.query_budget
                .map(|budget| u128::from(budget.as_millis())),
            remaining,
        ) {
            (Some(query), Some(execution)) => Some(query.min(execution)),
            (query, execution) => query.or(execution),
        };
        if let Some(milliseconds) = query_limit {
            diesel::sql_query("SELECT set_config('statement_timeout', $1, true)")
                .bind::<diesel::sql_types::Text, _>(milliseconds.to_string())
                .execute(connection)
                .await?;
        }
        if let Some(provenance) = &self.provenance {
            diesel::sql_query(
                "SELECT \
                 set_config('hubuum.actor_kind', $1, true), \
                 set_config('hubuum.actor_id', $2, true), \
                 set_config('hubuum.initiator_user_id', $3, true), \
                 set_config('hubuum.task_id', $4, true)",
            )
            .bind::<diesel::sql_types::Text, _>(provenance.actor_kind().as_str())
            .bind::<diesel::sql_types::Text, _>(
                provenance
                    .actor_user_id()
                    .map(|id| id.to_string())
                    .unwrap_or_default(),
            )
            .bind::<diesel::sql_types::Text, _>(
                provenance
                    .initiator_user_id()
                    .map(|id| id.to_string())
                    .unwrap_or_default(),
            )
            .bind::<diesel::sql_types::Text, _>(
                provenance
                    .task_id()
                    .map(|id| id.to_string())
                    .unwrap_or_default(),
            )
            .execute(connection)
            .await?;
        }
        if let Some(precondition) = &self.revision_precondition {
            let owner_key = revision_owner_key(precondition.target());
            diesel::sql_query(
                "SELECT \
                 set_config('hubuum.if_match_owner', $1, true), \
                 set_config('hubuum.if_match_revisions', $2, true), \
                 set_config('hubuum.if_match_checked', '', true)",
            )
            .bind::<diesel::sql_types::Text, _>(owner_key)
            .bind::<diesel::sql_types::Text, _>(
                precondition
                    .revisions()
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(","),
            )
            .execute(connection)
            .await?;
        }
        Ok(())
    }
}

#[derive(QueryableByName)]
struct DatabaseSchemaReadiness {
    #[diesel(sql_type = diesel::sql_types::Bool)]
    ready: bool,
}

pub(crate) async fn postgres_schema_is_ready(
    connection: &mut PostgresConnection,
) -> Result<bool, diesel::result::Error> {
    Ok(diesel::sql_query(
        "SELECT NOT EXISTS (\
            SELECT unnest($1::text[]) \
            EXCEPT SELECT version::text FROM __diesel_schema_migrations\
        ) AND NOT EXISTS (\
            SELECT version::text FROM __diesel_schema_migrations \
            EXCEPT SELECT unnest($2::text[])\
        ) AS ready",
    )
    .bind::<diesel::sql_types::Array<Text>, _>(REQUIRED_DATABASE_MIGRATION_VERSIONS)
    .bind::<diesel::sql_types::Array<Text>, _>(KNOWN_DATABASE_MIGRATION_VERSIONS)
    .get_result::<DatabaseSchemaReadiness>(connection)
    .await?
    .ready)
}

/// Verify that every required schema checkpoint is installed, including
/// migrations added out of order on parallel branches.
#[cfg(any(feature = "integration-test-support", feature = "benchmark-support"))]
pub async fn schema_is_ready(pool: &PostgresPool) -> Result<bool, PostgresStorageError> {
    with_connection(pool, postgres_schema_is_ready).await
}

/// Helper bound requiring futures returned by higher-ranked async closures to
/// remain sendable while borrowing a pooled connection.
#[doc(hidden)]
pub trait SendAsyncFn<T, R>:
    AsyncFnOnce(T) -> R + FnOnce(T) -> <Self as SendAsyncFn<T, R>>::Fut
{
    type Fut: Future<Output = R>;
}

impl<F, T, Fut, R> SendAsyncFn<T, R> for F
where
    F: AsyncFnOnce(T) -> R + FnOnce(T) -> Fut,
    Fut: Future<Output = R>,
{
    type Fut = Fut;
}

/// Execute one read, one write, or other non-atomic operation on a pooled
/// PostgreSQL connection.
#[cfg(any(feature = "integration-test-support", feature = "benchmark-support"))]
pub async fn with_connection<F, R, E>(
    pool: &PostgresPool,
    operation: F,
) -> Result<R, PostgresStorageError>
where
    F: for<'connection> AsyncFnOnce(&'connection mut PostgresConnection) -> Result<R, E>
        + for<'connection> SendAsyncFn<&'connection mut PostgresConnection, Result<R, E>, Fut: Send>
        + Send,
    R: Send,
    E: Send,
    PostgresStorageError: From<E>,
{
    PostgresRuntime::unobserved(pool.clone())
        .with_connection(operation)
        .await
}

/// Execute an atomic multi-step operation in a PostgreSQL transaction.
#[cfg(any(feature = "integration-test-support", feature = "benchmark-support"))]
pub async fn with_transaction<F, R, E>(
    pool: &PostgresPool,
    operation: F,
) -> Result<R, PostgresStorageError>
where
    F: for<'connection> AsyncFnOnce(&'connection mut PostgresConnection) -> Result<R, E>
        + for<'connection> SendAsyncFn<&'connection mut PostgresConnection, Result<R, E>, Fut: Send>
        + Send,
    R: Send,
    E: Send,
    PostgresStorageError: From<E>,
{
    PostgresRuntime::unobserved(pool.clone())
        .with_transaction(operation)
        .await
}

fn log_completion<R>(
    call_site: StorageCallSite,
    operation: &'static str,
    duration: Duration,
    result: &Result<R, PostgresStorageError>,
) {
    let elapsed_ms = duration.as_millis();
    match result {
        Ok(_) => debug!(
            message = "storage backend operation complete",
            backend = "postgresql",
            caller = call_site.as_str(),
            operation,
            elapsed_ms,
        ),
        Err(error) if error.kind().is_backend_failure() => warn!(
            message = "storage backend operation failed",
            backend = "postgresql",
            caller = call_site.as_str(),
            operation,
            error_class = error.kind().as_str(),
            elapsed_ms,
            error = %error,
        ),
        Err(error) => debug!(
            message = "storage backend operation rejected",
            backend = "postgresql",
            caller = call_site.as_str(),
            operation,
            error_class = error.kind().as_str(),
            elapsed_ms,
            error = %error,
        ),
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::PathBuf;

    use super::REQUIRED_DATABASE_MIGRATION_VERSION;

    #[cfg(feature = "integration-test-support")]
    #[rstest::rstest]
    #[case::complete(None)]
    #[case::trace_schema(Some("20260903000002"))]
    #[case::trace_validation(Some("20260903000003"))]
    #[case::runtime_settings(Some("20261106000001"))]
    #[case::runtime_policies(Some("20261110000001"))]
    #[case::external_authentication(Some("20261206000001"))]
    #[case::task_acknowledgements(Some("20261216000001"))]
    #[case::latest(Some(REQUIRED_DATABASE_MIGRATION_VERSION))]
    #[tokio::test]
    async fn readiness_requires_every_schema_checkpoint(#[case] missing: Option<&str>) {
        use diesel::sql_types::Text;
        use diesel_async::RunQueryDsl;

        use crate::test_support::{database_role_tests_enabled, integration_test_migration_pool};
        use crate::with_connection;

        if !database_role_tests_enabled() {
            return;
        }
        let pool = integration_test_migration_pool(1);
        let ready = with_connection(&pool, async |connection| {
            diesel::sql_query("BEGIN").execute(&mut *connection).await?;
            if let Some(version) = missing {
                diesel::sql_query("DELETE FROM __diesel_schema_migrations WHERE version = $1")
                    .bind::<Text, _>(version)
                    .execute(&mut *connection)
                    .await?;
            }
            let result = super::postgres_schema_is_ready(connection).await;
            diesel::sql_query("ROLLBACK")
                .execute(&mut *connection)
                .await?;
            result
        })
        .await
        .unwrap();

        assert_eq!(ready, missing.is_none());
    }

    #[cfg(feature = "integration-test-support")]
    #[rstest::rstest]
    #[case::historical_unknown("20000101000001")]
    #[case::project_waiting("20261101000001")]
    #[case::project_gap_acknowledgement("20261219000001")]
    #[case::future("20990101000001")]
    #[tokio::test]
    async fn readiness_rejects_unknown_schema_versions(#[case] version: &str) {
        use diesel::sql_types::Text;
        use diesel_async::RunQueryDsl;

        use crate::test_support::{database_role_tests_enabled, integration_test_migration_pool};
        use crate::with_connection;

        if !database_role_tests_enabled() {
            return;
        }
        let pool = integration_test_migration_pool(1);
        let ready = with_connection(&pool, async |connection| {
            diesel::sql_query("BEGIN").execute(&mut *connection).await?;
            diesel::sql_query("INSERT INTO __diesel_schema_migrations (version) VALUES ($1)")
                .bind::<Text, _>(version)
                .execute(&mut *connection)
                .await?;
            let result = super::postgres_schema_is_ready(connection).await;
            diesel::sql_query("ROLLBACK")
                .execute(&mut *connection)
                .await?;
            result
        })
        .await
        .unwrap();
        assert!(!ready);
    }

    #[test]
    fn required_database_migration_version_matches_latest_migration() {
        let migrations = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("migrations");
        let latest = fs::read_dir(migrations)
            .expect("migration directory must be readable")
            .filter_map(Result::ok)
            .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_dir()))
            .filter_map(|entry| entry.file_name().into_string().ok())
            .max()
            .expect("at least one migration must exist");
        let version = latest
            .split_once('_')
            .map_or(latest.as_str(), |(version, _)| version)
            .replace('-', "");

        assert_eq!(REQUIRED_DATABASE_MIGRATION_VERSION, version);
    }
}
