//! Cooperative application execution with a separately scheduled durable-control monitor.

use std::future::Future;
use std::sync::LazyLock;
use std::time::Duration;
use tokio::task::JoinHandle;

use hubuum_storage_core::{
    ExecutionStorage, StorageExecutionScope, StorageTaskExecutionAdmission, TaskExecutionStorage,
};
use hubuum_task_core::{TaskExecutionContext, TaskExecutionLimit, TaskStopReason};

use crate::errors::ApiError;
use crate::permissions::AppContext;
use crate::restores::track_application_completion;
use crate::services::tasks::ClaimedTask;
use crate::storage::{storage_handle, with_storage_execution_scope};

tokio::task_local! {
    static EXECUTION: TaskExecutionContext;
}

pub(crate) fn execution_context() -> Option<TaskExecutionContext> {
    EXECUTION.try_with(Clone::clone).ok()
}

pub(crate) fn checkpoint() -> Result<(), ApiError> {
    EXECUTION
        .try_with(TaskExecutionContext::check)
        .unwrap_or(Ok(()))
        .map_err(ApiError::from)
}

/// Use only around HTTP requests, which may have an explicitly recorded remote
/// effect. Database operations drain in their adapter and bounded render jobs
/// are awaited until their subprocess has been reaped.
pub(crate) async fn cancellable<F, T>(future: F) -> Result<T, ApiError>
where
    F: Future<Output = Result<T, ApiError>>,
{
    let execution = EXECUTION.try_with(Clone::clone).ok();
    let Some(execution) = execution else {
        return future.await;
    };
    execution.check()?;
    tokio::select! {
        result = track_application_completion(future) => result,
        reason = wait_for_stop(&execution) => Err(ApiError::TaskStopped(reason)),
    }
}

async fn wait_for_stop(execution: &TaskExecutionContext) -> TaskStopReason {
    loop {
        if let Err(reason) = execution.check() {
            return reason;
        }
        tokio::time::sleep(execution.remaining().min(Duration::from_millis(50))).await;
    }
}

/// Lease renewals and stop requests must keep running while the task runtime is busy.
static TASK_LEASE_RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .thread_name("task-lease-heartbeat")
        .enable_all()
        .build()
        .expect("task lease heartbeat runtime must start")
});

pub(super) fn spawn_lease_monitor(
    monitor: impl Future<Output = ()> + Send + 'static,
) -> JoinHandle<()> {
    TASK_LEASE_RUNTIME.spawn(monitor)
}

struct ControlMonitor(JoinHandle<()>);
impl Drop for ControlMonitor {
    fn drop(&mut self) {
        self.0.abort();
    }
}

pub(super) async fn execute<F, T, S>(
    context: &AppContext,
    task: &ClaimedTask,
    limit: TaskExecutionLimit,
    future: F,
    stopped: S,
) -> Result<T, ApiError>
where
    F: Future<Output = Result<T, ApiError>>,
    S: Future<Output = ()>,
{
    let storage = storage_handle(context);
    let control = super::history::retry_control(&storage, || async {
        Ok(storage
            .admit_task_execution(StorageTaskExecutionAdmission::new(
                task.lease().clone(),
                limit,
            ))
            .await?)
    })
    .await?;
    let remaining = control.remaining().ok_or_else(|| {
        ApiError::InternalServerError("Admitted execution has no deadline".into())
    })?;
    let (execution, stop) = TaskExecutionContext::new(remaining)
        .map_err(|error| ApiError::BadRequest(error.to_string()))?;
    if let Some(reason) = control.stop_reason() {
        stop.request_stop(reason);
    }
    let monitor_stop = stop.clone();
    let backend = context.backend().clone();
    let lease = task.lease().clone();
    let application_scope = backend.current_execution_scope();
    let _monitor = ControlMonitor(spawn_lease_monitor(async move {
        backend
            .run_in_scope_send(application_scope, async {
                loop {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                    if let Ok(control) = backend.poll_task_execution(lease.clone()).await
                        && let Some(reason) = control.stop_reason()
                    {
                        monitor_stop.request_stop(reason);
                        break;
                    }
                }
            })
            .await
    }));
    let scope = StorageExecutionScope::default()
        .with_task_execution(Some(execution.clone()))
        .with_task_lease(task.lease().clone());
    let original = execution.clone();
    let work = EXECUTION.scope(
        execution,
        with_storage_execution_scope(context, scope, async {
            checkpoint()?;
            track_application_completion(future).await
        }),
    );
    tokio::pin!(work, stopped);
    let result = tokio::select! {
        biased;
        _ = &mut stopped => {
            stop.request_stop(TaskStopReason::Cancelled);
            // Aborting this future cannot prove that its producer or native
            // driver stopped. Cooperative work retains its original scope.
            work.await
        }
        result = &mut work => result,
    };
    if result.is_err() {
        original.check()?;
    }
    result
}
