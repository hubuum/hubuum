//! Track the publication descriptor through its final close, even if a
//! cancelled async caller leaves a blocking job running. Only the optional
//! diagnostic emits session details.

use std::fs::File;
use std::io::{self, Write};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use chrono::Utc;
use serde::Serialize;
use serde_json::{Value, json};

use super::{CheckpointOperation, CheckpointSession};
pub(in crate::services::deletion_recovery) use crate::observability::metrics::CheckpointOwner as Owner;
use crate::observability::metrics::{
    CheckpointPhase, CheckpointWaitOutcome, checkpoint_hold, checkpoint_metrics_enabled,
    checkpoint_operation_nanos, checkpoint_phase, checkpoint_timing_enabled, checkpoint_wait,
};

#[derive(Clone, Copy)]
pub(in crate::services::deletion_recovery) struct Attempt {
    owner: Owner,
    started: Instant,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
pub(in crate::services::deletion_recovery) enum Miss {
    Busy,
    Timeout,
}

impl Attempt {
    pub(in crate::services::deletion_recovery) fn start(owner: Owner) -> Self {
        Self {
            owner,
            started: Instant::now(),
        }
    }

    pub(in crate::services::deletion_recovery) fn missed(self, outcome: Miss) {
        let elapsed = self.started.elapsed();
        let result = match outcome {
            Miss::Busy => CheckpointWaitOutcome::Busy,
            Miss::Timeout => CheckpointWaitOutcome::Timeout,
        };
        if checkpoint_timing_enabled() {
            emit(json!({
                "owner": self.owner, "outcome": outcome,
                "at_us": Utc::now().timestamp_micros(),
                "wait_us": elapsed.as_micros(),
            }));
        }
        checkpoint_wait(self.owner, result, elapsed);
    }
}

// The native admin process reserves stdout for the verified status report.
// The diagnostic is one short line, with no identifiers or ambient span fields.
fn emit(sample: Value) {
    let mut line = json!({"checkpoint_timing": sample}).to_string();
    line.push('\n');
    let _ = io::stderr().lock().write_all(line.as_bytes());
}

#[derive(Default, Serialize)]
pub(in crate::services::deletion_recovery) struct Phases {
    pub capture_us: AtomicU64,
    pub activation_us: AtomicU64,
    pub selection_us: AtomicU64,
    pub prepare_us: AtomicU64,
    pub expiry_us: AtomicU64,
    pub purge_us: AtomicU64,
    tickets: AtomicU64,
    activated: AtomicU64,
    publications: AtomicU64,
    publish_us: AtomicU64,
    authenticate_us: AtomicU64,
}

impl Phases {
    fn published(&self, elapsed: Duration) {
        self.publications.fetch_add(1, Ordering::Relaxed);
        record(&self.publish_us, elapsed);
    }

    fn activation(&self, activated: bool) {
        self.tickets.fetch_add(1, Ordering::Relaxed);
        self.activated
            .fetch_add(u64::from(activated), Ordering::Relaxed);
    }

    fn durations(&self) -> impl Iterator<Item = (CheckpointPhase, Duration)> {
        use CheckpointPhase::*;
        [
            (Authenticate, &self.authenticate_us),
            (Selection, &self.selection_us),
            (Capture, &self.capture_us),
            (Activation, &self.activation_us),
            (Prepare, &self.prepare_us),
            (Expiry, &self.expiry_us),
            (Purge, &self.purge_us),
            (Publish, &self.publish_us),
        ]
        .into_iter()
        .filter_map(|(phase, value)| {
            let elapsed = Duration::from_micros(value.load(Ordering::Relaxed));
            (!elapsed.is_zero()).then_some((phase, elapsed))
        })
    }
}

// Only the opt-in diagnostic records wall-clock times and process-wide I/O
// deltas. These deltas assume the fixture's one repository per process.
struct Trace {
    at_us: i64,
    encode_ns: u64,
    file_ns: u64,
    directory_ns: u64,
}

impl Trace {
    fn start() -> Self {
        Self {
            at_us: Utc::now().timestamp_micros(),
            encode_ns: checkpoint_operation_nanos(CheckpointOperation::EncodeSign),
            file_ns: checkpoint_operation_nanos(CheckpointOperation::FsyncFile),
            directory_ns: checkpoint_operation_nanos(CheckpointOperation::FsyncDirectory),
        }
    }

    fn finish(&self) -> Self {
        let delta = |op, start| checkpoint_operation_nanos(op).wrapping_sub(start);
        Self {
            at_us: self.at_us,
            encode_ns: delta(CheckpointOperation::EncodeSign, self.encode_ns),
            file_ns: delta(CheckpointOperation::FsyncFile, self.file_ns),
            directory_ns: delta(CheckpointOperation::FsyncDirectory, self.directory_ns),
        }
    }
}

struct Timing {
    attempt: Attempt,
    acquired: Instant,
    trace: Option<Trace>,
    phases: Option<Box<Phases>>,
}

impl Timing {
    fn new(attempt: Attempt, acquired: Instant, trace: bool) -> Self {
        Self {
            attempt,
            acquired,
            trace: trace.then(Trace::start),
            phases: (trace || checkpoint_metrics_enabled()).then(Box::default),
        }
    }

    fn finish(&self, release: impl FnOnce()) -> Option<Value> {
        let trace = self.trace.as_ref().map(Trace::finish);
        // Freeze both intervals before recording or exporting observations. In
        // particular, histogram label registration must never delay a waiter.
        release();
        let owner = self.attempt.owner;
        let hold = self.acquired.elapsed();
        let wait = self.acquired.duration_since(self.attempt.started);
        checkpoint_wait(owner, CheckpointWaitOutcome::Acquired, wait);
        checkpoint_hold(owner, hold);
        if let Some(phases) = &self.phases {
            for (phase, elapsed) in phases.durations() {
                checkpoint_phase(owner, phase, elapsed);
            }
        }
        let trace = trace?;
        Some(json!({
            "owner": owner, "outcome": "acquired", "at_us": trace.at_us,
            "wait_us": wait.as_micros(), "hold_us": hold.as_micros(), "phases": self.phases,
            "encode_us": trace.encode_ns/1_000, "fsync_file_us": trace.file_ns/1_000,
            "fsync_directory_us": trace.directory_ns/1_000,
        }))
    }
}

pub(super) struct PublicationLock {
    file: Option<File>,
    timing: Timing,
}

impl PublicationLock {
    pub(super) fn new(file: File, attempt: Attempt, acquired: Instant) -> Self {
        Self {
            file: Some(file),
            timing: Timing::new(attempt, acquired, checkpoint_timing_enabled()),
        }
    }

    pub(super) fn authentication_finished(&self) {
        if let Some(phases) = &self.timing.phases {
            record(&phases.authenticate_us, self.timing.acquired.elapsed());
        }
    }

    pub(super) fn measure_publication<T>(&self, publish: impl FnOnce() -> T) -> T {
        let Some(phases) = &self.timing.phases else {
            return publish();
        };
        let started = Instant::now();
        let result = publish();
        phases.published(started.elapsed());
        result
    }
}

impl Drop for PublicationLock {
    fn drop(&mut self) {
        if let Some(sample) = self.timing.finish(|| drop(self.file.take())) {
            emit(sample);
        }
    }
}

fn record(counter: &AtomicU64, elapsed: Duration) {
    counter.fetch_add(elapsed.as_micros() as u64, Ordering::Relaxed);
}

// A future can be dropped before it returns. Account for time spent in
// that phase up to cancellation while its session is still alive.
struct PhaseTimer<'a> {
    counter: &'a AtomicU64,
    started: Instant,
}

impl Drop for PhaseTimer<'_> {
    fn drop(&mut self) {
        record(self.counter, self.started.elapsed());
    }
}

impl CheckpointSession {
    pub(in crate::services::deletion_recovery) fn record_activation(&self, activated: bool) {
        // Ticket counts only appear in the opt-in trace.
        let timing = &self.lock.timing;
        if timing.trace.is_some()
            && let Some(phases) = &timing.phases
        {
            phases.activation(activated);
        }
    }

    // Measure the wall interval for a whole group of concurrent activations,
    // never the sum of the overlapping individual transactions.
    pub(in crate::services::deletion_recovery) async fn measure<T>(
        &self,
        phase: fn(&Phases) -> &AtomicU64,
        work: impl Future<Output = T>,
    ) -> T {
        let _timer = self.lock.timing.phases.as_ref().map(|phases| PhaseTimer {
            counter: phase(phases),
            started: Instant::now(),
        });
        work.await
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::services::deletion_recovery::repository::tests::Fixture;
    use crate::services::deletion_recovery::tests::after_lock_release;

    #[test]
    fn phase_observations_aggregate_repeated_work_and_skip_absent_stages() {
        let phases = Phases::default();
        phases.published(Duration::from_millis(80));
        phases.published(Duration::from_millis(35));
        let mut observed = phases.durations();
        let (phase, elapsed) = observed.next().unwrap();
        assert!(matches!(phase, CheckpointPhase::Publish));
        assert_eq!(elapsed, Duration::from_millis(115));
        assert!(observed.next().is_none());
    }

    #[test]
    fn releasing_without_a_trace_still_closes_the_descriptor() {
        let fixture = Fixture::new();
        fixture.repository.publish(&fixture.initial, true).unwrap();
        let mut session = fixture.session();
        session.lock.timing.trace = None;
        drop(session);
        after_lock_release(|| fixture.repository.latest());
    }

    #[test]
    fn a_cancelled_phase_records_time_up_to_drop() {
        let phases = Phases::default();
        let timer = PhaseTimer {
            counter: &phases.capture_us,
            started: Instant::now() - Duration::from_millis(10),
        };
        drop(timer);
        assert!(phases.capture_us.load(Ordering::Relaxed) >= 10_000);
    }

    #[test]
    fn retry_wait_excludes_ownership() {
        let timing = Timing::new(
            Attempt {
                owner: Owner::Admission,
                started: Instant::now() - Duration::from_secs(2),
            },
            Instant::now(),
            true,
        );
        let expected_hold_start = timing.acquired;
        let sample = timing.finish(|| {}).unwrap();
        assert_eq!(sample["owner"], "admission");
        assert!(sample["wait_us"].as_u64().unwrap() >= 2_000_000);
        assert!(
            u128::from(sample["hold_us"].as_u64().unwrap())
                <= expected_hold_start.elapsed().as_micros()
        );
    }

    #[test]
    fn mixed_admission_counts_distinguish_new_activations_from_existing_tickets() {
        let timing = Timing::new(Attempt::start(Owner::Admission), Instant::now(), true);
        let phases = timing.phases.as_ref().unwrap();
        phases.activation(true);
        phases.activation(false);
        phases.published(Duration::from_micros(17));
        let sample = timing.finish(|| {}).unwrap();
        assert_eq!(sample["phases"]["tickets"], 2);
        assert_eq!(sample["phases"]["activated"], 1);
        assert_eq!(sample["phases"]["publish_us"], 17);
    }

    #[actix_web::test]
    async fn returning_a_checkpoint_releases_the_timed_lock_after_a_failed_phase() {
        let fixture = Fixture::new();
        fixture.repository.publish(&fixture.initial, true).unwrap();
        let mut session = fixture.session();
        session.lock.timing = Timing::new(Attempt::start(Owner::Sweep), Instant::now(), true);
        let failure: Result<(), _> = session
            .measure(|p| &p.capture_us, async {
                assert!(
                    fixture
                        .repository
                        .try_lock(Attempt::start(Owner::Other))
                        .unwrap()
                        .is_none()
                );
                Err("failed capture")
            })
            .await;
        assert_eq!(failure, Err("failed capture"));
        let checkpoint = session.into_checkpoint();
        assert_eq!(
            after_lock_release(|| fixture.repository.latest()).identity(),
            checkpoint.identity()
        );
    }
}
