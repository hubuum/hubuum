pub(crate) mod control;
mod execution;
mod helpers;
pub(crate) mod history;
mod import_authorization;
mod planning;
mod preload;
mod remote_call;
mod resolution;
mod settings;
mod types;
mod worker;
#[cfg(feature = "integration-test-support")]
pub(crate) use worker::qualify_history_expiry_iteration;
#[cfg(all(test, feature = "integration-test-support"))]
pub(crate) use worker::run_standard_iteration_for_test;

#[cfg(all(test, unix))]
pub(crate) use worker::{cleanup_task_outputs_for_test, run_task_maintenance_for_test};

pub use helpers::{idempotency_key_from_headers, request_hash};
#[cfg(feature = "integration-test-support")]
pub(crate) use remote_call::{enter_local_remote_target_test, exit_local_remote_target_test};
pub(crate) use settings::TASK_HEARTBEAT_CONSTRAINT;
pub use settings::{TaskExecutionLimits, TaskWorkerSettings, TaskWorkerSettingsBuilder};
pub use worker::{
    ensure_task_worker_running, ensure_task_worker_running_with_settings,
    initialize_task_worker_settings, kick_task_worker,
};

#[cfg(test)]
mod tests;
