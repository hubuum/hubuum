//! One bounded producer can run while the observer records real expiry clocks.

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::PathBuf;
use std::process::{Command, Output};
use std::thread::{self, JoinHandle};
use std::time::Instant;

use hubuum_domain::TaskIdentity;
use hubuum_scale_core::LifecycleStageResources;
use serde::Serialize;
use serde_json::{Value, json};
use tokio::sync::oneshot;
use tokio::time::{sleep_until, timeout_at};

use super::{Lifetime, ObservationTimes, ObserveArgs, refill_size, register_refill};
use crate::lifecycle_process::{self, ProcessLimits};
use crate::{Result, now_ms, write_json};

type ProcessResult = (io::Result<Output>, LifecycleStageResources);

pub(super) struct PendingRefill {
    pass: usize,
    expected: usize,
    output: PathBuf,
    resources: PathBuf,
    worker: Option<JoinHandle<(ProcessResult, Instant)>>,
    completion: oneshot::Receiver<()>,
}

#[derive(Serialize)]
pub(super) struct RefillTiming {
    pass: usize,
    process_ms: u64,
    completion_to_join_ms: u128,
    registration_ms: u128,
    registered_at_ms: i64,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Wake {
    Scan,
    Producer,
}

/// A completion can wake the scheduling path without bringing the next scan
/// forward. The producer is joined even if a panic closed the channel.
async fn wait_for_scan_or_producer(
    scan: Instant,
    completion: Option<&mut oneshot::Receiver<()>>,
) -> Wake {
    if Instant::now() >= scan {
        return Wake::Scan;
    }
    if let Some(completion) = completion {
        if timeout_at(scan.into(), completion).await.is_ok() {
            return Wake::Producer;
        }
    } else {
        sleep_until(scan.into()).await;
    }
    Wake::Scan
}

pub(super) struct ScanCounts {
    pub(super) tasks: usize,
    pub(super) receipts: usize,
}

pub(super) struct Refills<Count, Start> {
    target: usize,
    max_batch: usize,
    steady_until: Instant,
    count: Count,
    start: Start,
    pending: Option<PendingRefill>,
    pub(super) occupancy: Vec<Value>,
    pub(super) decisions: Vec<Value>,
    pub(super) timings: Vec<RefillTiming>,
}

impl<Count, Start> Refills<Count, Start>
where
    Count: AsyncFn() -> Result<usize>,
    Start: Fn(usize, usize) -> Result<PendingRefill>,
{
    pub(super) fn new(
        target: usize,
        max_batch: usize,
        steady_until: Instant,
        count: Count,
        start: Start,
    ) -> Self {
        Self {
            target,
            max_batch,
            steady_until,
            count,
            start,
            pending: None,
            occupancy: Vec::new(),
            decisions: Vec::new(),
            timings: Vec::new(),
        }
    }

    pub(super) fn steady(&self) -> bool {
        Instant::now() < self.steady_until
    }

    pub(super) fn pending(&self) -> bool {
        self.pending.is_some()
    }

    pub(super) async fn wait_until(
        &mut self,
        scan: Instant,
        pass: usize,
        identities: &mut Vec<TaskIdentity>,
        samples: &mut BTreeMap<TaskIdentity, Lifetime>,
    ) -> Result<Wake> {
        let wake =
            wait_for_scan_or_producer(scan, self.pending.as_mut().map(|p| &mut p.completion)).await;
        if wake == Wake::Producer {
            self.finish(identities, samples)?;
            // A scan that came due during registration will sample for itself.
            if Instant::now() < scan {
                self.sample(pass, identities.len(), None).await?;
            }
        }
        Ok(wake)
    }

    pub(super) fn collect_ready(
        &mut self,
        identities: &mut Vec<TaskIdentity>,
        samples: &mut BTreeMap<TaskIdentity, Lifetime>,
    ) -> Result<()> {
        if self
            .pending
            .as_ref()
            .is_some_and(PendingRefill::is_finished)
        {
            self.finish(identities, samples)?;
        }
        Ok(())
    }

    pub(super) fn finish(
        &mut self,
        identities: &mut Vec<TaskIdentity>,
        samples: &mut BTreeMap<TaskIdentity, Lifetime>,
    ) -> Result<()> {
        if let Some(producer) = self.pending.take() {
            self.timings.push(producer.finish(identities, samples)?);
        }
        Ok(())
    }

    pub(super) async fn sample(
        &mut self,
        pass: usize,
        registered: usize,
        scan: Option<ScanCounts>,
    ) -> Result<()> {
        if !self.steady() {
            return Ok(());
        }
        // Never reuse a count taken while the completed producer could still
        // add receipts. A new batch always uses a fresh snapshot after join.
        let before = now_ms()?;
        let population = (self.count)().await?;
        let times = ObservationTimes::new(before, now_ms()?)?;
        self.occupancy
            .push(json!({"pass":pass, "started_ms":times.started_ms,
            "completed_ms":times.completed_ms,"receipts":population,"target":self.target,
            "producer_pending":self.pending(),"registered_tasks":registered,
            "trigger":if scan.is_some() { "scan" } else { "producer_completion" },
            "registered_scan_tasks":scan.as_ref().map(|s|s.tasks),
            "registered_scan_receipts":scan.map(|s|s.receipts)}));
        let count = refill_size(self.target, population, self.max_batch);
        if count > 0 && !self.pending() && self.steady() {
            if registered + count > 60000 {
                return Err("Steady workload exhausted its declared 60k admission bound".into());
            }
            self.decisions.push(json!({"pass":pass,"at_ms":now_ms()?,
                "registered_tasks":registered,"observed_receipts":population,
                "requested":count,"target":self.target}));
            self.pending = Some((self.start)(pass, count)?);
        }
        Ok(())
    }
}

impl PendingRefill {
    pub(super) fn start(options: &ObserveArgs, pass: usize, count: usize) -> Result<Self> {
        let mut recipe: Value = serde_json::from_slice(&fs::read(
            options
                .refill_workload
                .as_ref()
                .ok_or("Missing refill recipe")?,
        )?)?;
        recipe["count"] = json!(count);
        let recipe_path = options
            .artifact_directory
            .join(format!("refill-{pass}-recipe.json"));
        let output = options
            .artifact_directory
            .join(format!("refill-{pass}.json"));
        write_json(&recipe_path, &recipe)?;
        let metric_directory = options
            .artifact_directory
            .join(format!("refill-{pass}-metrics"));
        fs::create_dir(&metric_directory)?;
        let mut command = Command::new(std::env::current_exe()?);
        command
            .args(["task-retention", "--origins"])
            .args(&options.refill_origins)
            .arg("--database-url")
            .arg(&options.database_url)
            .arg("--token-file")
            .arg(
                options
                    .refill_token_file
                    .as_ref()
                    .ok_or("Missing refill credentials")?,
            )
            .arg("--workload-spec")
            .arg(&recipe_path)
            .arg("--cohort")
            .arg(format!("refill-{}-{pass}", std::process::id()))
            .arg("--output")
            .arg(&output)
            .arg("--metric-directory")
            .arg(metric_directory);
        let process_directory = options
            .artifact_directory
            .join(format!("refill-{pass}-process"));
        let limits = ProcessLimits::new(512 * 1024 * 1024, 120)?;
        let (notify, completion) = oneshot::channel();
        let worker = thread::Builder::new()
            .name("retention-refill".into())
            .spawn(move || {
                let result = lifecycle_process::run(&mut command, &process_directory, &limits);
                let completed = Instant::now();
                let _ = notify.send(());
                (result, completed)
            })?;
        Ok(Self {
            pass,
            expected: count,
            output,
            resources: options
                .artifact_directory
                .join(format!("refill-{pass}-resources.json")),
            worker: Some(worker),
            completion,
        })
    }

    fn is_finished(&self) -> bool {
        self.worker.as_ref().is_some_and(JoinHandle::is_finished)
    }

    fn finish(
        mut self,
        identities: &mut Vec<TaskIdentity>,
        samples: &mut BTreeMap<TaskIdentity, Lifetime>,
    ) -> Result<RefillTiming> {
        let ((result, resources), completed) = self
            .worker
            .take()
            .ok_or("Refill was already joined")?
            .join()
            .map_err(|_| "Refill process monitor panicked")?;
        let joined = Instant::now();
        write_json(
            &self.resources,
            &json!({"process":resources,
            "result":result.as_ref().map(|output|json!({
                "status":output.status.to_string(),
                "stderr":String::from_utf8_lossy(&output.stderr),
            })).map_err(ToString::to_string)}),
        )?;
        if !result?.status.success() {
            return Err("Production steady refill failed; inspect refill artifacts".into());
        }
        let admitted = admitted_identities(
            &serde_json::from_slice(&fs::read(&self.output)?)?,
            self.expected,
        )?;
        register_refill(admitted, identities, samples)?;
        Ok(RefillTiming {
            pass: self.pass,
            process_ms: resources.elapsed_ms,
            completion_to_join_ms: joined.duration_since(completed).as_millis(),
            registration_ms: joined.elapsed().as_millis(),
            registered_at_ms: now_ms()?,
        })
    }
}

impl Drop for PendingRefill {
    fn drop(&mut self) {
        // The existing process monitor enforces its 120-second deadline and
        // reaps the complete child group. Even an observer error must finish
        // that cleanup before the fixture can disappear.
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

fn admitted_identities(report: &Value, expected: usize) -> Result<Vec<TaskIdentity>> {
    let rows = report
        .get("admissions")
        .and_then(Value::as_array)
        .ok_or("Missing refill admissions")?;
    if rows.len() != expected {
        return Err("Refill admission count differs from requested bounded work".into());
    }
    rows.iter()
        .map(|row| {
            serde_json::from_value(
                row.get("task_identity")
                    .cloned()
                    .ok_or("Missing refill task UUID")?,
            )
            .map_err(Into::into)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::env;
    use std::pin::pin;
    use std::task::Poll;
    use std::time::Duration;

    use futures_util::poll;
    use rstest::rstest;

    use super::*;

    #[tokio::test]
    async fn completions_recount_and_refill_within_one_scan_pause() -> Result<()> {
        let directory = env::temp_dir().join(format!("hubuum-refill-{}", TaskIdentity::generate()));
        let population = Cell::new(9);
        let completion = Cell::new(None);
        let launch = |pass, expected| {
            let (notify, receiver) = oneshot::channel();
            assert!(completion.replace(Some(notify)).is_none());
            let output = directory.join(format!("{pass}.json"));
            let admissions = (0..expected)
                .map(|_| json!({"task_identity":TaskIdentity::generate()}))
                .collect::<Vec<_>>();
            write_json(&output, &json!({"admissions":admissions}))?;
            let worker = thread::spawn(|| {
                let success = Output {
                    status: Default::default(),
                    stdout: vec![],
                    stderr: vec![],
                };
                (
                    (Ok(success), LifecycleStageResources::default()),
                    Instant::now(),
                )
            });
            Ok(PendingRefill {
                pass,
                expected,
                output,
                resources: directory.join(format!("{pass}-resources.json")),
                worker: Some(worker),
                completion: receiver,
            })
        };
        let next_scan = Instant::now() + Duration::from_secs(60);
        let mut refills = Refills::new(10, 2, next_scan, async || Ok(population.get()), launch);
        let mut identities = (0..10)
            .map(|_| TaskIdentity::generate())
            .collect::<Vec<_>>();
        let mut samples = BTreeMap::new();
        refills
            .sample(
                0,
                identities.len(),
                Some(ScanCounts {
                    tasks: 10,
                    receipts: 9,
                }),
            )
            .await?;

        // The second deficit exceeds the batch cap. Once full, stop producing.
        for (pass, receipts) in [(1, 7), (2, 10)] {
            let mut wait = pin!(refills.wait_until(next_scan, pass, &mut identities, &mut samples));
            assert!(poll!(&mut wait).is_pending());
            population.set(receipts);
            completion.take().unwrap().send(()).unwrap();
            assert!(matches!(poll!(&mut wait), Poll::Ready(Ok(Wake::Producer))));
        }
        fs::remove_dir_all(&directory)?;
        assert!(!refills.pending());
        assert_eq!(refills.decisions.len(), 2);
        assert_eq!(refills.decisions[1]["observed_receipts"], 7);
        assert_eq!(refills.decisions[1]["requested"], 2);
        assert_eq!(refills.decisions[1]["registered_tasks"], 11);
        assert_eq!(refills.occupancy[2]["registered_tasks"], 13);
        assert_eq!(refills.occupancy[2]["trigger"], "producer_completion");
        assert!(refills.occupancy[2]["registered_scan_tasks"].is_null());
        Ok(())
    }

    #[rstest]
    #[case::completed(true)]
    #[case::monitor_panicked(false)]
    #[tokio::test]
    async fn producer_wakes_the_observer_before_the_next_scan(#[case] completed: bool) {
        let (notify, mut completion) = oneshot::channel();
        let scan = Instant::now() + Duration::from_secs(60);
        let mut wait = pin!(wait_for_scan_or_producer(scan, Some(&mut completion)));
        assert!(poll!(&mut wait).is_pending());
        if completed {
            notify.send(()).unwrap();
        } else {
            drop(notify);
        }
        assert_eq!(poll!(&mut wait), Poll::Ready(Wake::Producer));
    }

    #[tokio::test]
    async fn a_due_scan_takes_priority_over_even_a_completed_producer() {
        let (notify, mut completion) = oneshot::channel();
        notify.send(()).unwrap();
        let due = Instant::now();
        assert_eq!(
            wait_for_scan_or_producer(due, Some(&mut completion)).await,
            Wake::Scan
        );
    }

    #[tokio::test]
    async fn a_scan_timeout_preserves_the_producer_notification_for_the_next_wait() {
        let (notify, mut completion) = oneshot::channel();
        let scan = Instant::now() + Duration::from_millis(10);
        assert_eq!(
            wait_for_scan_or_producer(scan, Some(&mut completion)).await,
            Wake::Scan
        );
        notify.send(()).unwrap();
        let next = Instant::now() + Duration::from_secs(60);
        let mut wait = pin!(wait_for_scan_or_producer(next, Some(&mut completion)));
        assert_eq!(poll!(&mut wait), Poll::Ready(Wake::Producer));
    }

    #[rstest]
    #[case::complete(1, true, true)]
    #[case::wrong_count(2, true, false)]
    #[case::invalid_identity(1, false, false)]
    fn a_refill_report_must_account_for_every_requested_identity(
        #[case] expected: usize,
        #[case] valid_identity: bool,
        #[case] accepted: bool,
    ) {
        let identity = if valid_identity {
            json!(TaskIdentity::generate())
        } else {
            json!("invalid")
        };
        let report = json!({"admissions":[{"task_identity":identity}]});
        assert_eq!(admitted_identities(&report, expected).is_ok(), accepted);
    }
}
