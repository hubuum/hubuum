//! Sample only this runtime, never the fixture builder, HTTP client or database.
use std::{
    fs,
    mem::MaybeUninit,
    path::PathBuf,
    sync::mpsc,
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use serde_json::{Value, json};
use sysinfo::{ProcessRefreshKind, ProcessesToUpdate, System, get_current_pid};

const INTERVAL: Duration = Duration::from_millis(20);

fn high_water(who: libc::c_int) -> u64 {
    let mut usage = MaybeUninit::<libc::rusage>::uninit();
    // SAFETY: getrusage writes the entire structure on success.
    assert_eq!(unsafe { libc::getrusage(who, usage.as_mut_ptr()) }, 0);
    // SAFETY: the call above succeeded. Darwin reports bytes, Linux KiB.
    let peak = u64::try_from(unsafe { usage.assume_init() }.ru_maxrss).unwrap();
    if cfg!(target_os = "macos") {
        peak
    } else {
        peak * 1024
    }
}

pub(in super::super) struct Monitor {
    path: PathBuf,
    stop: mpsc::Sender<()>,
    samples: JoinHandle<Value>,
}

impl Monitor {
    pub(in super::super) fn start(path: PathBuf) -> Self {
        let (stop, receiver) = mpsc::channel();
        let samples = thread::spawn(move || {
            let mut system = System::new();
            let pid = get_current_pid().unwrap();
            let mut first = None;
            let mut last = Instant::now();
            let mut gap = Duration::ZERO;
            let mut peak = 0;
            let mut count = 0;
            loop {
                let start = Instant::now();
                system.refresh_processes_specifics(
                    ProcessesToUpdate::Some(&[pid]),
                    true,
                    ProcessRefreshKind::nothing().with_memory().without_tasks(),
                );
                let rss = system.process(pid).unwrap().memory();
                assert!(rss > 0);
                peak = peak.max(rss);
                count += 1;
                let now = Instant::now();
                if first.is_some() {
                    gap = gap.max(now.duration_since(last));
                }
                first.get_or_insert(rss);
                last = now;
                // The sender also disconnects if the measured future unwinds.
                if !matches!(
                    receiver.recv_timeout(INTERVAL.saturating_sub(start.elapsed())),
                    Err(mpsc::RecvTimeoutError::Timeout)
                ) {
                    break;
                }
            }
            assert!(count > 1);
            json!({"samples":count,"first_rss_bytes":first,"sampled_peak_bytes":peak,
                   "period_ms":INTERVAL.as_millis(),"longest_gap_us":gap.as_micros()})
        });
        Self {
            path,
            stop,
            samples,
        }
    }

    pub(in super::super) fn finish(self) {
        self.stop.send(()).unwrap();
        let mut data = self.samples.join().unwrap();
        let peak = high_water(libc::RUSAGE_SELF);
        assert!(peak > 0);
        data["native_peak_bytes"] = json!(peak);
        data["child_native_peak_bytes"] = json!(high_water(libc::RUSAGE_CHILDREN));
        fs::write(self.path, serde_json::to_vec(&data).unwrap()).unwrap();
    }
}
