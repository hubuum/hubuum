use std::collections::HashMap;
use std::time::{Duration, Instant};

use opentelemetry::KeyValue;

use crate::storage::{
    MetricsStorage, StorageTaskGaugeSnapshot, StorageTaskKind, StorageTaskStatus,
};

use super::refresh::{RefreshOutcome, RefreshSource, record_refresh_attempt};
use super::{Metrics, current};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TaskOutputKind {
    SchemaProfiling,
    Export,
    Backup,
}

impl TaskOutputKind {
    const fn as_str(self) -> &'static str {
        match self {
            Self::SchemaProfiling => "schema_profiling",
            Self::Export => "export",
            Self::Backup => "backup",
        }
    }
}

#[derive(Clone, Copy)]
enum TaskAgeState {
    Queued,
    Active,
}

impl TaskAgeState {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Active => "active",
        }
    }
}

pub fn task_worker_iteration(outcome: &'static str) {
    if let Some(metrics) = current() {
        metrics
            .task_worker_iterations
            .add(1, &[KeyValue::new("outcome", outcome)]);
    }
}

pub fn task_claimed(kind: &str, queue_wait: Option<Duration>) {
    if let Some(metrics) = current() {
        let attrs = [KeyValue::new("kind", kind.to_string())];
        metrics.task_claims.add(1, &attrs);
        if let Some(queue_wait) = queue_wait {
            metrics
                .task_queue_wait_duration
                .record(queue_wait.as_secs_f64(), &attrs);
        }
    }
}

pub fn task_lease_recovered(kind: &str) {
    if let Some(metrics) = current() {
        metrics
            .task_lease_recoveries
            .add(1, &[KeyValue::new("kind", kind.to_string())]);
    }
}

pub fn task_completed(kind: &str, final_status: &str, execution: Option<Duration>) {
    if let Some(metrics) = current() {
        let attrs = [
            KeyValue::new("kind", kind.to_string()),
            KeyValue::new("final_status", final_status.to_string()),
        ];
        metrics.task_completions.add(1, &attrs);
        if let Some(execution) = execution {
            metrics
                .task_execution_duration
                .record(execution.as_secs_f64(), &attrs);
        }
    }
}

pub fn task_cancellation_requested(outcome: &hubuum_storage_core::StorageTaskCancellationOutcome) {
    use hubuum_storage_core::StorageTaskCancellationChange;
    let result = match outcome.change() {
        StorageTaskCancellationChange::CancelledQueued => "queued",
        StorageTaskCancellationChange::CancelledWaiting => "waiting",
        StorageTaskCancellationChange::Requested => "active",
        StorageTaskCancellationChange::Unchanged => "unchanged",
    };
    if let Some(metrics) = current() {
        metrics.task_cancellation_requests.add(
            1,
            &[
                KeyValue::new("kind", outcome.task().kind().as_str()),
                KeyValue::new("result", result),
            ],
        );
    }
    if matches!(
        outcome.change(),
        StorageTaskCancellationChange::CancelledQueued
            | StorageTaskCancellationChange::CancelledWaiting
    ) {
        task_stop_acknowledged(outcome.task());
    }
}

pub fn task_stop_acknowledged(task: &hubuum_storage_core::StorageTask) {
    use hubuum_storage_core::StorageTaskExecutionPhase;
    let Some(reason) = task.control().terminal_reason() else {
        return;
    };
    if let Some(metrics) = current() {
        let attrs = [
            KeyValue::new("kind", task.kind().as_str()),
            KeyValue::new("reason", reason.as_str()),
        ];
        metrics.task_stop_acknowledgements.add(1, &attrs);
        if let Some((request, end)) = task.control().cancellation().zip(task.finished_at()) {
            metrics.task_cancellation_acknowledgement_duration.record(
                (end - request.requested_at()).num_milliseconds().max(0) as f64 / 1000.0,
                &attrs,
            );
        }
        if matches!(
            task.control().phase(),
            StorageTaskExecutionPhase::RemoteDispatched { .. }
        ) {
            metrics
                .task_ambiguous_remote_stops
                .add(1, &[KeyValue::new("reason", reason.as_str())]);
        }
    }
}

pub fn task_worker_config(worker_count: usize, poll_interval: Duration) {
    if let Some(metrics) = current() {
        metrics.record_task_worker_config(worker_count, poll_interval);
    }
}

impl Metrics {
    pub(super) fn record_task_worker_config(&self, worker_count: usize, poll_interval: Duration) {
        self.task_workers_configured
            .record(u64::try_from(worker_count).unwrap_or(u64::MAX), &[]);
        self.task_poll_interval
            .record(poll_interval.as_secs_f64(), &[]);
    }
}

pub fn task_output_cleanup_run(kind: TaskOutputKind) {
    if let Some(metrics) = current() {
        metrics
            .task_output_cleanup_runs
            .add(1, &[KeyValue::new("kind", kind.as_str())]);
    }
}

pub fn task_output_cleanup_failed(kind: TaskOutputKind) {
    if let Some(metrics) = current() {
        metrics
            .task_output_cleanup_failures
            .add(1, &[KeyValue::new("kind", kind.as_str())]);
    }
}

pub fn task_output_cleanup_deleted(kind: TaskOutputKind, count: usize) {
    if let Some(metrics) = current() {
        metrics.task_output_cleanup_deleted.add(
            u64::try_from(count).unwrap_or(u64::MAX),
            &[KeyValue::new("kind", kind.as_str())],
        );
    }
}

pub(super) async fn refresh_task_gauges(
    metrics: &Metrics,
    backend: &(impl MetricsStorage + ?Sized),
) {
    if let Some(snapshot) = cached_task_snapshot(metrics) {
        record_task_snapshot(metrics, &snapshot);
        return;
    }

    let refresh_started_at = Instant::now();
    match backend.get_task_metrics_snapshot().await {
        Ok(snapshot) => {
            record_refresh_attempt(
                metrics,
                RefreshSource::Tasks,
                refresh_started_at,
                RefreshOutcome::Succeeded,
            );
            record_task_snapshot(metrics, &snapshot);
            store_task_snapshot(metrics, snapshot);
        }
        Err(_) => {
            record_refresh_attempt(
                metrics,
                RefreshSource::Tasks,
                refresh_started_at,
                RefreshOutcome::Failed,
            );
            if let Some(snapshot) = stale_task_snapshot(metrics) {
                record_task_snapshot(metrics, &snapshot);
            } else {
                record_empty_task_snapshot(metrics);
            }
        }
    }
}

fn cached_task_snapshot(metrics: &Metrics) -> Option<StorageTaskGaugeSnapshot> {
    let now = Instant::now();
    metrics
        .scrape_cache
        .lock()
        .ok()
        .and_then(|cache| cache.tasks.fresh_value(now))
}

fn stale_task_snapshot(metrics: &Metrics) -> Option<StorageTaskGaugeSnapshot> {
    metrics
        .scrape_cache
        .lock()
        .ok()
        .and_then(|cache| cache.tasks.cached_value())
}

fn store_task_snapshot(metrics: &Metrics, snapshot: StorageTaskGaugeSnapshot) {
    if let Ok(mut cache) = metrics.scrape_cache.lock() {
        cache.tasks.store(snapshot, Instant::now());
    }
}

fn record_task_snapshot(metrics: &Metrics, snapshot: &StorageTaskGaugeSnapshot) {
    let now = chrono::Utc::now().naive_utc();
    let mut counts = HashMap::new();
    let mut last_terminal = HashMap::new();

    for row in snapshot.counts() {
        counts.insert((row.kind(), row.status()), row.count());
    }
    for row in snapshot.last_terminal() {
        last_terminal.insert((row.kind(), row.status()), row.finished_at());
    }

    for kind in StorageTaskKind::ALL {
        for status in StorageTaskStatus::ALL {
            let count = counts.get(&(kind, status)).copied().unwrap_or(0);
            record_task_count(metrics, kind, status, count);
        }
        for status in StorageTaskStatus::ALL
            .into_iter()
            .filter(|status| status.is_terminal())
        {
            record_last_terminal_timestamp(
                metrics,
                kind,
                status,
                terminal_timestamp_seconds(
                    last_terminal
                        .get(&(kind, status))
                        .copied()
                        .map(|timestamp| timestamp.naive_utc()),
                ),
            );
        }
    }

    for age in snapshot.ages() {
        record_task_age(
            metrics,
            age.kind(),
            TaskAgeState::Queued,
            age_seconds(
                age.oldest_queued_at()
                    .map(|timestamp| timestamp.naive_utc()),
                now,
            )
            .unwrap_or(0.0),
        );
        record_task_age(
            metrics,
            age.kind(),
            TaskAgeState::Active,
            age_seconds(
                age.oldest_active_at()
                    .map(|timestamp| timestamp.naive_utc()),
                now,
            )
            .unwrap_or(0.0),
        );
    }
}

fn record_empty_task_snapshot(metrics: &Metrics) {
    for kind in StorageTaskKind::ALL {
        for status in StorageTaskStatus::ALL {
            record_task_count(metrics, kind, status, 0);
        }
        for status in StorageTaskStatus::ALL
            .into_iter()
            .filter(|status| status.is_terminal())
        {
            record_last_terminal_timestamp(metrics, kind, status, 0.0);
        }
        record_task_age(metrics, kind, TaskAgeState::Queued, 0.0);
        record_task_age(metrics, kind, TaskAgeState::Active, 0.0);
    }
}

fn record_task_count(
    metrics: &Metrics,
    kind: StorageTaskKind,
    status: StorageTaskStatus,
    count: i64,
) {
    metrics.task_counts.record(
        count,
        &[
            KeyValue::new("kind", kind.as_str()),
            KeyValue::new("status", status.as_str()),
        ],
    );
}

fn record_task_age(metrics: &Metrics, kind: StorageTaskKind, state: TaskAgeState, age: f64) {
    metrics.task_oldest_age.record(
        age,
        &[
            KeyValue::new("kind", kind.as_str()),
            KeyValue::new("state", state.as_str()),
        ],
    );
}

fn record_last_terminal_timestamp(
    metrics: &Metrics,
    kind: StorageTaskKind,
    status: StorageTaskStatus,
    timestamp: f64,
) {
    metrics.task_last_terminal_timestamp.record(
        timestamp,
        &[
            KeyValue::new("kind", kind.as_str()),
            KeyValue::new("status", status.as_str()),
        ],
    );
}

fn terminal_timestamp_seconds(timestamp: Option<chrono::NaiveDateTime>) -> f64 {
    timestamp
        .map(|timestamp| timestamp.and_utc().timestamp_millis() as f64 / 1000.0)
        .unwrap_or(0.0)
}

fn age_seconds(
    timestamp: Option<chrono::NaiveDateTime>,
    now: chrono::NaiveDateTime,
) -> Option<f64> {
    timestamp.map(|timestamp| (now - timestamp).num_milliseconds().max(0) as f64 / 1000.0)
}

#[cfg(test)]
mod tests {
    use chrono::NaiveDate;

    use super::{TaskAgeState, TaskOutputKind, terminal_timestamp_seconds};

    #[test]
    fn task_output_kinds_have_stable_bounded_labels() {
        assert_eq!(
            [
                TaskOutputKind::Export,
                TaskOutputKind::Backup,
                TaskOutputKind::SchemaProfiling
            ]
            .map(TaskOutputKind::as_str),
            ["export", "backup", "schema_profiling"]
        );
    }

    #[test]
    fn task_age_states_have_stable_bounded_labels() {
        assert_eq!(
            [TaskAgeState::Queued, TaskAgeState::Active].map(TaskAgeState::as_str),
            ["queued", "active"]
        );
    }

    #[test]
    fn terminal_timestamp_preserves_millisecond_precision_in_seconds() {
        let timestamp = NaiveDate::from_ymd_opt(2026, 7, 28)
            .unwrap()
            .and_hms_milli_opt(12, 34, 56, 789)
            .unwrap();

        assert!(
            (terminal_timestamp_seconds(Some(timestamp)) - 1_785_242_096.789).abs() < f64::EPSILON
        );
    }

    #[test]
    fn missing_terminal_timestamp_exports_zero() {
        assert_eq!(terminal_timestamp_seconds(None), 0.0);
    }
}
