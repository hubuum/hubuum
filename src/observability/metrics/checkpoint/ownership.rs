//! Logical waits may span several nonblocking lock attempts. Record acquired
//! waits, holds and phase aggregates after releasing the file descriptor.
use std::sync::LazyLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use opentelemetry::KeyValue;
use serde::Serialize;
use utoipa::ToSchema;

use super::{current, nanos};
use crate::observability::metrics::Metrics;

/// Local operation requesting exclusive use of the checkpoint repository.
#[derive(Clone, Copy, Debug, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum CheckpointOwner {
    Admission,
    Sweep,
    Status,
    Other,
}

impl CheckpointOwner {
    const ALL: [Self; 4] = [Self::Admission, Self::Sweep, Self::Status, Self::Other];

    fn label(self) -> KeyValue {
        KeyValue::new(
            "owner",
            match self {
                Self::Admission => "admission",
                Self::Sweep => "sweep",
                Self::Status => "status",
                Self::Other => "other",
            },
        )
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum CheckpointWaitOutcome {
    Acquired,
    Busy,
    Timeout,
}

impl CheckpointWaitOutcome {
    fn label(self) -> KeyValue {
        KeyValue::new(
            "outcome",
            match self {
                Self::Acquired => "acquired",
                Self::Busy => "busy",
                Self::Timeout => "timeout",
            },
        )
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum CheckpointPhase {
    Authenticate,
    Selection,
    Capture,
    Activation,
    Prepare,
    Expiry,
    Purge,
    Publish,
}

impl CheckpointPhase {
    fn label(self) -> KeyValue {
        KeyValue::new(
            "phase",
            match self {
                Self::Authenticate => "authenticate",
                Self::Selection => "selection",
                Self::Capture => "capture",
                Self::Activation => "activation",
                Self::Prepare => "prepare",
                Self::Expiry => "expiry",
                Self::Purge => "purge",
                Self::Publish => "publish",
            },
        )
    }
}

/// Checkpoint activity in the responding process since startup, even when
/// Prometheus export is off. Concurrent updates can cross the snapshot boundary.
#[derive(Clone, Debug, Serialize, ToSchema)]
pub(crate) struct CheckpointStatus {
    /// Admission waiters refused on timeout. One batch can refuse many waiters.
    admission_timeouts: u64,
    /// Cumulative observations for each operation, including inactive operations.
    owners: Vec<CheckpointOwnerStatus>,
}

/// Completed waits and lock holds for one local operation. Durations are
/// rounded down to whole milliseconds after accumulation.
#[derive(Clone, Debug, Serialize, ToSchema)]
struct CheckpointOwnerStatus {
    /// Operation requesting the lock.
    owner: CheckpointOwner,
    /// Successful acquisitions recorded when the lock was released.
    acquired: u64,
    /// Requests that returned busy without acquiring the lock.
    busy: u64,
    /// Logical waits that reached their deadline, counted once per batch.
    timeouts: u64,
    /// Total time spent waiting across all outcomes, including retry delays.
    wait_ms: u64,
    /// Longest completed wait in milliseconds.
    max_wait_ms: u64,
    /// Total time spent holding the lock through file release.
    hold_ms: u64,
    /// Longest completed hold in milliseconds.
    max_hold_ms: u64,
    /// Completed holds strictly longer than one second.
    holds_over_one_second: u64,
}

#[derive(Default)]
struct OwnerTotals {
    acquired: AtomicU64,
    busy: AtomicU64,
    timeouts: AtomicU64,
    wait_ns: AtomicU64,
    max_wait_ns: AtomicU64,
    hold_ns: AtomicU64,
    max_hold_ns: AtomicU64,
    holds_over_one_second: AtomicU64,
}

impl OwnerTotals {
    fn wait(&self, outcome: CheckpointWaitOutcome, duration: Duration) {
        let count = match outcome {
            CheckpointWaitOutcome::Acquired => &self.acquired,
            CheckpointWaitOutcome::Busy => &self.busy,
            CheckpointWaitOutcome::Timeout => &self.timeouts,
        };
        count.fetch_add(1, Ordering::Relaxed);
        self.wait_ns.fetch_add(nanos(duration), Ordering::Relaxed);
        self.max_wait_ns
            .fetch_max(nanos(duration), Ordering::Relaxed);
    }

    fn hold(&self, duration: Duration) {
        self.hold_ns.fetch_add(nanos(duration), Ordering::Relaxed);
        self.max_hold_ns
            .fetch_max(nanos(duration), Ordering::Relaxed);
        if duration > Duration::from_secs(1) {
            self.holds_over_one_second.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn snapshot(&self, owner: CheckpointOwner) -> CheckpointOwnerStatus {
        let read = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        let millis = |counter| read(counter) / 1_000_000;
        CheckpointOwnerStatus {
            owner,
            acquired: read(&self.acquired),
            busy: read(&self.busy),
            timeouts: read(&self.timeouts),
            wait_ms: millis(&self.wait_ns),
            max_wait_ms: millis(&self.max_wait_ns),
            hold_ms: millis(&self.hold_ns),
            max_hold_ms: millis(&self.max_hold_ns),
            holds_over_one_second: read(&self.holds_over_one_second),
        }
    }
}

static OWNERS: LazyLock<[OwnerTotals; CheckpointOwner::ALL.len()]> =
    LazyLock::new(Default::default);
static ADMISSION_TIMEOUTS: AtomicU64 = AtomicU64::new(0);

pub(crate) fn checkpoint_status() -> CheckpointStatus {
    CheckpointStatus {
        admission_timeouts: ADMISSION_TIMEOUTS.load(Ordering::Relaxed),
        owners: CheckpointOwner::ALL
            .into_iter()
            .map(|owner| OWNERS[owner as usize].snapshot(owner))
            .collect(),
    }
}

pub(crate) fn checkpoint_metrics_enabled() -> bool {
    current().is_some()
}

pub(crate) fn checkpoint_admission_timeouts(waiters: u64) {
    ADMISSION_TIMEOUTS.fetch_add(waiters, Ordering::Relaxed);
    if let Some(metrics) = current() {
        metrics.checkpoint_admission_timeouts.add(waiters, &[]);
    }
}

pub(crate) fn checkpoint_wait(
    owner: CheckpointOwner,
    outcome: CheckpointWaitOutcome,
    duration: Duration,
) {
    OWNERS[owner as usize].wait(outcome, duration);
    if let Some(metrics) = current() {
        metrics.record_checkpoint_wait(owner, outcome, duration);
    }
}

pub(crate) fn checkpoint_hold(owner: CheckpointOwner, duration: Duration) {
    OWNERS[owner as usize].hold(duration);
    if let Some(metrics) = current() {
        metrics.record_checkpoint_hold(owner, duration);
    }
}

/// One observation per nonzero phase per hold, including repeated executions.
pub(crate) fn checkpoint_phase(owner: CheckpointOwner, phase: CheckpointPhase, duration: Duration) {
    if let Some(metrics) = current() {
        metrics.record_checkpoint_phase(owner, phase, duration);
    }
}

impl Metrics {
    pub(in crate::observability::metrics) fn record_checkpoint_wait(
        &self,
        owner: CheckpointOwner,
        outcome: CheckpointWaitOutcome,
        duration: Duration,
    ) {
        self.checkpoint_wait_duration
            .record(duration.as_secs_f64(), &[owner.label(), outcome.label()]);
    }

    pub(in crate::observability::metrics) fn record_checkpoint_hold(
        &self,
        owner: CheckpointOwner,
        duration: Duration,
    ) {
        self.checkpoint_hold_duration
            .record(duration.as_secs_f64(), &[owner.label()]);
    }

    pub(in crate::observability::metrics) fn record_checkpoint_phase(
        &self,
        owner: CheckpointOwner,
        phase: CheckpointPhase,
        duration: Duration,
    ) {
        self.checkpoint_phase_duration
            .record(duration.as_secs_f64(), &[owner.label(), phase.label()]);
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use serde_json::json;

    use super::*;
    use crate::operational_contracts::metric_label_value_is_allowed;

    #[test]
    fn logical_waits_include_refusals_and_accumulate_before_rounding() {
        let totals = OwnerTotals::default();
        totals.wait(CheckpointWaitOutcome::Acquired, Duration::from_micros(750));
        totals.wait(CheckpointWaitOutcome::Busy, Duration::from_micros(750));
        totals.wait(CheckpointWaitOutcome::Timeout, Duration::from_secs(1));
        let state = totals.snapshot(CheckpointOwner::Admission);
        assert_eq!((state.acquired, state.busy, state.timeouts), (1, 1, 1));
        assert_eq!((state.wait_ms, state.max_wait_ms), (1001, 1000));
        assert_eq!(state.hold_ms, 0);
    }

    #[test]
    fn ownership_uses_the_unrounded_one_second_threshold() {
        let totals = OwnerTotals::default();
        totals.hold(Duration::from_secs(1) + Duration::from_nanos(1));
        totals.hold(Duration::from_secs(1));
        totals.hold(Duration::from_millis(300));
        let state = totals.snapshot(CheckpointOwner::Sweep);
        assert_eq!(state.holds_over_one_second, 1);
        assert_eq!((state.hold_ms, state.max_hold_ms), (2300, 1000));
        assert_eq!(state.wait_ms, 0);
    }

    #[test]
    fn status_and_metric_owners_share_the_same_bounded_domain() {
        let status = checkpoint_status();
        assert_eq!(status.owners.len(), 4);
        for row in status.owners {
            let label = row.owner.label();
            let name = label.value.as_str();
            assert_eq!(json!(row.owner), name.as_ref());
            for metric in [
                "hubuum_control_checkpoint_wait_duration_seconds",
                "hubuum_control_checkpoint_hold_duration_seconds",
                "hubuum_control_checkpoint_phase_duration_seconds",
            ] {
                assert!(metric_label_value_is_allowed(metric, "owner", &name));
                assert!(!metric_label_value_is_allowed(metric, "owner", "user-123"));
            }
        }
    }

    #[rstest]
    fn wait_outcomes_are_bounded(
        #[values(
            CheckpointWaitOutcome::Acquired,
            CheckpointWaitOutcome::Busy,
            CheckpointWaitOutcome::Timeout
        )]
        outcome: CheckpointWaitOutcome,
    ) {
        assert!(metric_label_value_is_allowed(
            "hubuum_control_checkpoint_wait_duration_seconds",
            "outcome",
            &outcome.label().value.as_str()
        ));
    }

    #[rstest]
    fn phases_are_bounded(
        #[values(
            CheckpointPhase::Authenticate,
            CheckpointPhase::Selection,
            CheckpointPhase::Capture,
            CheckpointPhase::Activation,
            CheckpointPhase::Prepare,
            CheckpointPhase::Expiry,
            CheckpointPhase::Purge,
            CheckpointPhase::Publish
        )]
        phase: CheckpointPhase,
    ) {
        assert!(metric_label_value_is_allowed(
            "hubuum_control_checkpoint_phase_duration_seconds",
            "phase",
            &phase.label().value.as_str()
        ));
    }
}
