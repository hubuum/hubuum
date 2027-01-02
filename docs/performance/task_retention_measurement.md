# Task retention measurement

**Project 3 accepts the task retention implementation. Sustained operation at
10,000 protected receipts remains unqualified.** The maintainer
[closed #561 by scope](https://github.com/hubuum/hubuum/issues/561#issuecomment-8194706578)
on 29 December 2026. [#785](https://github.com/hubuum/hubuum/issues/785) tracks
further work on admission contention, refill throughput and worker scaling.

On 2026-11-01, the maintainer approved completing the functional implementation
in [#544](https://github.com/hubuum/hubuum/pull/544) with P6 explicitly deferred,
after reviewing the final diagnostic's failed timing bounds and complete drain.
The 60-second expiry target, 300-second recovery target, resource ceilings and
repeated-run criteria remain unchanged. The performance sign-offs for
[#513](https://github.com/hubuum/hubuum/issues/513) and [#515](https://github.com/hubuum/hubuum/issues/515)
still require qualifying evidence. The decision leaves all safety and
rollout restrictions in place, including those on live delivery, history
retirement and production expiry.

The task retention driver exercises production HTTP admission, authenticated
checkpoint publication, real worker completion and maintenance, and read-only
administrator status. It uses database timestamps without modifying them. The checked-in
driver supports an initial protected cohort, bounded steady refill, and cleanup,
with a separate remote-effect recovery probe. Running it does not by itself
establish that the P6 target in [lifecycle budgets](lifecycle_budgets.md) passed;
the raw denominators, occupancy, resource ceilings and recovery results matter.

See the [29 December diagnostics](#29-december-2026-scope-decision) and the
[19 December qualification series](#19-december-2026-qualification-review).

## Run the qualification series

Use the **Task retention qualification** workflow on a selected revision, or
apply `ci:retention-qualification` once to a same-repository pull request.
Remove the label after collecting the reports. This explicit run builds the
production image and native probes once. Separate Linux runners measure five
local and five shared cohorts and run the one-hour output and recovery probes.
The probe cohort uses 100 tasks and contributes no timing samples. A runtime
failure in a repeated series leaves the failed reports in place, runs the
remaining cohorts and fails the job.

Download the three `retention-*` evidence artifacts within 90 days. Compare
the source, checksums, host details and measured resource enforcement before
combining samples. Check occupancy throughout refill, eligible and missing
observations, both p95 bounds and actual drain. Verify isolation separately.
A green job alone cannot establish P6 acceptance. The workflow excludes
credentials, private checkpoints, recovery keys and raw application logs.

## Reproduce the diagnostic

Use Python 3.11 or newer, Docker, Linux `/proc`, and binaries built from the same
revision as the application image. The output directory must not exist. The
driver creates a fresh disposable database and destroys its containers and
network on completion or failure. It retains an owner-only checkpoint directory
and synthetic measurement artifacts. Never point this driver at production.
Fixture containers use the inspected address of their own PostgreSQL container
instead of depending on rootless bridge DNS. Owned control/key mounts receive
shared SELinux labels so multiple replicas can access the same protected files;
their 0700/0600 modes remain enforced.

When the driver runs inside the container engine's Linux host (for example, a
Linux helper on Docker Desktop), use `--direct-container-network` if published
loopback ports are reachable only from the desktop host. This explicitly selects
the inspected addresses on the disposable fixture's own network for API and
native database connections, including after a recovery restart. It does not
select an existing database. Remote-effect probes reach the helper through that
same network's inspected gateway. Reports record the connection mode; database RTT
must still satisfy the selected profile. The default uses published ports for
ordinary Linux and rootless deployments.

```bash
source .env
cargo build --locked --release -p hubuum-scale-benchmark
cargo build --locked --release --features embedded-migrations --bin hubuum-admin
docker build \
  --build-arg 'CARGO_BUILD_FLAGS=-F tls-rustls -F tls-openssl --locked --release' \
  --tag hubuum-server:retention-measure .
python3 -I -S tests/python/run.py integration task-retention \
  --image hubuum-server:retention-measure \
  --scale-binary target/release/hubuum-scale-benchmark \
  --admin-binary target/release/hubuum-admin \
  --output-directory /tmp/hubuum-retention-diagnostic \
  --runs 1
```

Use `--count 100` for a smoke run, or `--admission-only` to isolate the initial
protected admission phase. These options are recorded through the exact workload
JSON and its SHA-256 digest. The default
[versioned workload](../../scale-benchmarks/lifecycle/task-retention-v1.json)
admits 10,000 distinct keyed dry-run import tasks at concurrency 32, with identical
and conflicting retries every 100 submissions. These requests exercise real
task creation and import results without persistent graph changes.

The fixture explicitly configures a 120-second terminal-anchored receipt window,
30-second task detail age, and capacity for 20,000 outstanding tasks. It starts
the API before the worker so that the initial receipt cohort exists before
terminal clocks begin. Both application containers receive 2 CPUs and a 512 MiB
memory limit, with pool size 8; PostgreSQL receives 2 CPUs and 2 GiB. PostgreSQL
uses the pinned image shared with the corpus driver and quiet disposable-fixture
logging. This topology is named `task-retention-diagnostic-v1`; it is not the
local or shared acceptance profile.

For the declared local or shared topology, select `--profile local` or
`--profile shared`. Both provision 32 distinct authenticated principals and use
80% traffic skew toward the first principal. Local replaces its admission-only
API gracefully with one API/worker process and one execution slot. Shared uses
two API processes, two workers with two slots each, and a 4 CPU/4 GiB database.
`--steady-seconds 360` refills up to the initial receipt occupancy for three
120-second windows, in batches of at most 256 actual submissions by default, then drains.

One refill producer runs alongside expiry observations. Each process retains
its 120-second timeout and 512 MiB resident limit. The observer joins it
before removing the fixture, even on failure. Every admitted UUID must appear
in the final evidence.

During steady load the observer counts physical receipts in a single PostgreSQL
snapshot after each UUID scan. When a producer finishes between scans, it wakes
the observer to register the returned UUIDs and count receipts again. The next
batch fills at most the deficit in a fresh snapshot taken after that registration.
If a scan is already due, it takes priority. A scan or synchronous administrator
command in progress can still delay registration.

Each `physical_occupancy` entry identifies its `trigger`. A `scan` entry records
`registered_scan_receipts` across `registered_scan_tasks` UUIDs. The latter can
be smaller than `registered_tasks` if a producer finished during the scan.
Both scan fields are null for a `producer_completion` entry. Retain all samples
when reporting minima and use elapsed time to weight occupancy estimates.
Completion wakes can add several samples between scans. They do not perform
extra status checks. Only a verified checkpoint and matching primary evidence
can prove cleanup.

Workers alone perform cleanup. Read-only administrator `status` acquires one
authenticated publication session for runtime isolation and the database
coverage check. It retries only publication lock contention for up to one
second. The observer waits at least five seconds after a successful checkpoint
read during steady load, with a one-second pause between UUID scans.
Refusals and the final drain keep the one-second retry cadence. All elapsed
time, including contention, verification and polling, counts toward the same
60-second latency limit.
Standalone observer use therefore requires active production workers as well.
Use `--refill-max-batch 1000` when the smaller batch cannot replenish the target
between cleanup observations. This bounds the number of arrivals per refill;
the recipe's concurrency 32 and all application resource limits stay unchanged.
Reports retain the selected bound. Refill and observation take real time, so
neither setting establishes sustained occupancy without reviewing the raw samples.
Every occupancy observation and eligible deadline remains in the report.
Occupancy separates executable, terminal and recovery-unknown receipt outcomes,
unexpired terminal receipts and eligible receipts. An executable receipt can
still await terminal settlement; it does not identify queued versus running
work. Required refill follows observed receipt retirement, since the reuse
window starts at completion and does not age queued work.

```bash
python3 -I -S tests/python/run.py integration task-retention \
  --image hubuum-server:retention-measure \
  --scale-binary target/release/hubuum-scale-benchmark \
  --admin-binary target/release/hubuum-admin \
  --output-directory /tmp/hubuum-retention-local-five \
  --profile local --steady-seconds 360 --refill-max-batch 1000 --runs 5
```

Repeat with `--profile shared` and a fresh output directory. These commands still
need actual execution and acceptance review. The fixture records its readiness
and authentication warm-up; it does not fabricate completed warm-up tasks.
The admission client keeps no idle HTTP connections. Initial and refill
reports record `http_max_idle_per_host` as zero. Connection setup counts
toward the original request timeout. A transport error still fails the cohort.
Only HTTP 503 receives a bounded same-key retry. Actual unavailable attempts and
total elapsed time remain visible, including repository lock contention.

### Separating refill delays

Join each `refill_decisions` entry to `refill_timings` and the corresponding
`refill-<pass>.json` by pass number. All times below are milliseconds except
the per-request retry durations and the server's cumulative seconds.

| Interval | Measurement |
| --- | --- |
| Decision to producer entry | Subtract the decision's `at_ms` from the producer's `producer_entered_ms`. This includes scheduling and process startup on the same host. |
| Producer setup and workload | `setup_ms` includes the first metrics scrape. `workload_ms` covers database connection, real admissions, identity resolution and retry probes. |
| Whole child process | `process_ms` includes the workload, final scrape, report and process supervision. These intervals overlap. |
| Observer delay | `completion_to_join_ms` measures time after the monitored producer finished. `registration_ms` then covers reading, validating and registering all identities, ending at `registered_at_ms`. |
| Execution after steady load | Compare each original `terminal_at_ms` with `steady_until_ms`. Report unknown terminal clocks separately. Receipt expiry starts at the actual terminal time. |

Each admission separates fresh, duplicate and conflict HTTP 503 attempts,
time spent receiving those responses (`response_us`) and actual retry sleep
(`backoff_us`). A null probe was skipped. Duplicate and conflict probes use
the next origin. Compare `api_before` and `api_after` by origin index only
when process start time is unchanged. The arrays are empty without metric
scraping. A missing admission timeout counter is null. Subtract its previous
reading to count refused checkpoint waiters. Compare against the API error
classes and the lock, verification and publication totals. Counters include
concurrent process work, so they cannot attribute individual HTTP responses.
The archived reports omit raw response bodies and metric labels.

To check which process held the publication lock during a gap, align
`resources.json` → `publication_lock_samples_by_unix_second` with the
observer timestamps in `cleanup.json` (milliseconds since the Unix epoch).
Each resource sample checks Linux `/proc/locks` for a granted exclusive
flock on the fixture's `LOCK` device and inode. Each second counts samples by
container role and index, `admin` for a process named `hubuum-admin`, and `other` for
an unidentified owner. `not_observed` means no matching entry was visible.
`unavailable` means the sampler could not read the lock information.
Compare counts within the same window. Sampling can miss short acquisitions,
and repeated observations of one process cannot establish a continuous hold.
Only the independent checkpoint and primary observations prove expiry.

### Measuring checkpoint contention

For a diagnostic run, add `--checkpoint-timing` to the same driver command.
Use the same build for the application and the native administrator. The flag
sets `HUBUUM_CONTROL_CHECKPOINT_TIMING=true` on the measured processes and
enables `track_wal_io_timing` on the disposable PostgreSQL 18.7 instance.
Leave the flag off during qualification. Timing records and the additional
observer connection have a cost.

`checkpoint-timing.json` contains individual session events, nearest-rank
p50/p95/p99 by replica, operation and outcome for the steady window, and
the same summary for its final 240 seconds. `at_us` is the Unix time in
microseconds at acquisition or refusal. Durations use a monotonic clock.
A window includes whole events with `at_us` in its half-open interval.

- `wait_us` includes dispatch, repository setup and all attempts to obtain
  the session. Admission starts after the local queue and batching delay.
  A worker can return `busy` on one attempt. Each admission `timeout` counts
  one failed batch wait. Use the existing timeout counter to count refused
  HTTP requests. The event's `overlaps` list clips observed lock holds to
  that wait. Gaps can include status coordination, retry sleep, scheduling
  or missing records. Overlap alone cannot establish causation.
- `hold_us` runs from obtaining the exclusive lock through descriptor release.
  The process emits a record on stderr after release. Compare authentication,
  capture, activation, selection, preparation, expiry, purge and publication
  wall times. Storage intervals include pool waits and scheduling. In-lock
  `activation_us` includes fence and proof preparation and any activations
  completed in the session. `tickets` counts completed activation attempts
  and `activated` counts newly activated tasks.
- Encoding and sync times are nested in the hold and can overlap the reported
  phases. They use process counter differences under the fixture's single
  repository lock. Do not add them to phase durations. Publication counts
  include attempts. A lock acquisition alone gives no evidence of success.

`postgres-timing.jsonl` samples active database sessions, wait events, blocking
backend IDs and cumulative WAL writes, syncs and times once per second
through the main workload. The database sampler stops before subsequent
output, safety and recovery drills. `postgres-clients.json` maps each
replica role to its fixture address. A replacement process can reuse an
address. Check process lifetimes before attributing a sample to one role.

Compare WAL counter differences over matching windows. PostgreSQL can delay
statistics updates and short waits can fall between samples. Keep the raw
logs, database samples and address map private. Share only reviewed timing
summaries and aggregate database results. Check trace coverage against the
workload and resource reports before interpreting missing events. None of
these diagnostics prove verified expiry.

### Retry and resource checks

Administrator setup retries only the exact repository-lock refusal for a bounded
30-second retry budget, retaining attempt counts and total elapsed time. Native
cleanup observers retain every refused process attempt and retry within their
original overall timeout/pass limit. Contention delays remain part of observed
expiry lag; no source deadline or measurement window is renewed. Key mismatches,
recovery-required outcomes and other failures still stop the run.

Every database scan records the first time it sees each admitted task's detail
rows or receipt absent, including scans followed by a busy administrator status
check. The raw lifetimes retain those query-completion upper bounds alongside the
first independently verified observations. For details and receipts separately,
`physical_absence` reports the distribution of these lags in the steady window,
the number of eligible identities whose absence was never observed, and the time
between the two observations for each matched identity. A long gap can include
checkpoint publication, lock contention, and sampling intervals. The 60-second
acceptance check still uses the independently verified observations.

Application startup also retries only an exited process whose exact fatal
diagnostic identifies repository-lock contention, for at most 30 seconds from
the original startup attempt. Every restart and total elapsed time is retained
in `startup-*.json`. APIs must answer readiness and workers must serve their
metrics listener before their process resource limits are verified. Other
startup failures remain fatal; these retries never bypass the recovery gate or
renew task deadlines.

Some rootless engines expose a memory controller but no CPU quota controller.
The driver refuses to treat requested `--cpus` flags as enforcement on those
engines. Build a measurement-only image with `taskset`, then add `--cpu-affinity`
to the driver command:

```bash
docker build -f scale-benchmarks/lifecycle/affinity.Dockerfile \
  --build-arg HUBUUM_IMAGE=hubuum-server:retention-measure \
  --tag hubuum-server:retention-affinity .
```

Use that derivative as `--image`. Production binaries and the production
entrypoint are unchanged. Affinity assigns disjoint fixed logical CPU sets to
the database, each application process, and native administrator/load-generator
children. Two fixed logical CPUs impose a maximum concurrency of two; unlike a
two-CPU quota, they do not permit short bursts across more CPUs. Record this
stricter concurrency limit as the profile equivalence, together with actual
hardware and storage. The driver verifies all observed threads and descendants,
reads actual cgroup `memory.max`, and records `memory.peak`; native bounded child
runners verify inherited affinity too. No affinity result is accepted solely
because the launch command requested a mask. Formal runs require other builds
and measurements to be stopped.

For a separately identified recovery run, `--recovery-probes` provisions a
verified HTTPS counter and invokes it through
the real remote task worker. Rust checks concurrent duplicate recognition,
changed-body conflicts, and exactly one effect before and after detail purge.
The fixture holds that task while taking a real history-enabled backup, releases
the hold through a protected checkpoint, and later stops runtimes, restores the
older backup, and restarts a worker. The restored retry must report the same
expired task identity with the effect count unchanged. Its receipt uses a
separate prospective 7,200-second window so the recovery assertion remains
within the original protection period.

`--physical-recovery-probes` additionally captures and restores a real PostgreSQL
physical base backup of the disposable primary, including protected database
tables, while preserving the independent checkpoint directory and HTTPS effect
counter. It restores only the fixture's validated managed PostgreSQL volume
while PostgreSQL is stopped, preserving its data ownership and system identity.
The helper restarts PostgreSQL after restoring the stopped data directory,
recovers the latest independent authority under the repository lifetime lock,
interrupts actual protected reapplication under a controlled row
lock, and retries cleanup before restarting a runtime. The separate report must
identify the interruption and observed physical state; the remote effect count
and expired receipt identity are checked again afterward.

Add `--output-probe` to one separately identified run to create a real export
whose task detail retention is disabled and whose output expires after one hour.
The observer retains the database's original output deadline, waits for actual
expiry, then requires both physical output absence and the protected
`ExpiredOutputs` removal decision while the task row survives. This additional
probe can age while the steady workload runs; it need not be repeated in each
of the five receipt/detail timing runs. Its wall-clock delay is intentional.

`--safety-probes` adds a separate retention and interrupted-effect drill. It
creates two real dry-run imports with 1,201 results each, protects their holds,
and creates a retained schema repair report through the API. A gated HTTPS
response keeps an unrelated remote task running after the fixture has counted
its effect. Rust then observes bounded cleanup of the released import while the
held import and report dependency survive past their original deadlines. The
fixture kills its producing runtimes, performs protected recovery and
reapplication, and requires the interrupted task's retry to preserve one effect.
The drill explicitly raises remote transport and task timeouts to 900 seconds;
fixture shutdown releases all response gates. It does not modify stored clocks.
Source support alone is not evidence that this drill passed.

## Evidence and interpretation

| Artifact | Meaning |
| --- | --- |
| `workload.json`, `capacity-policy.json`, `activation.json` | Exact recipe, admission limits, and protected activation result. |
| `admission.json` | Every HTTP timing and original task UUID; duplicate responses must identify the same task and changed requests must conflict. |
| `metrics/*.prom` | Production publisher counters before and after admission. |
| `resources.json` | Sampled RSS, Linux process high-water marks, sampled repository occupancy, effective limits, and measurement errors. |
| `cleanup.json` | Original anchors, raw lifetimes, censored work, lag distributions, checkpoint occupancy and physical population samples during refill. |
| `cleanup-processes/pass-*.json` | Actual administrator exit status, bounded output, process resource measurements, and publisher counters. |
| `cleanup-processes/latest-lifetimes.json` | Most recent original anchors and observations, retained even if a later cleanup invocation fails. |
| `cleanup-processes/refill-*.json` | Actual bounded refill admissions and their child-process resource reports. |
| `probe-*.json`, `logical-recovery.json` | Rust-verified external effect counts, retry results, and actual logical restore duration. |
| `safety-*.json` | Held and dependent detail observations, large-child cleanup, and interrupted-effect retry evidence from the separate safety drill. |

For steady runs, `physical_occupancy` gives the start and completion bounds of
each database count. `producer_pending` means the observer has not joined the
producer. `registered_scan_receipts` only covers UUIDs already reported and can
span multiple queries. Use the single-snapshot `receipts` for population review.
A shortfall remains visible even when both expiry percentiles pass. Neither
checkpoint counts nor an interpolation between samples proves continuous load.

Application RSS and repository occupancy are sampled every 20 ms. Kernel
`VmHWM` is reported separately from sampled RSS. The administrator process tree
uses the existing bounded process runner, now with 20 ms sampling and Linux
`wait4` RSS high-water accounting. Kernel and sampled values are separate;
neither is an allocator-specific measurement. A failed sampler makes the
resource report invalid; a failed workload remains a failed run even when
diagnostic artifacts were retained.

The database resource report retains database allocation and WAL observations.
Its generic host-wide PostgreSQL CPU/RSS fields are unset; container process and
cgroup measurements identify the disposable database being measured. The
separate relation inventory includes TOAST and protected control allocation.
The observer also records the actual PostgreSQL version/settings and ten
`SELECT 1` round trips on one acquired connection after an excluded warm-up.
Those timings include transport and server execution; they exclude pool
acquisition and are not a claim of network-only latency.

Publisher `read_bytes` and `write_bytes` count successful file read/write return
values, including reads served from the page cache. They do not measure block
device traffic. Operation counters include encoding/signing, verification,
file and directory fsync, publication, garbage collection, and asynchronous
coalescing wait. File lock durations measure nonblocking `flock` attempts;
contention counts do not represent mutex wait. End-to-end HTTP and administrator
timings include publication waits. Sampled directory size measures resident
occupancy, not cumulative I/O. Runtime-isolation nonce-file I/O is outside the
publisher counters.

Cleanup requires both exact-UUID physical absence and the independently verified
checkpoint's matching removal decision. Receipt retirement requires primary and
checkpoint absence plus a protected expiry floor covering the original deadline.
The observation interval and administrator publication delay remain in the
reported lag; samples are conservative upper bounds. A timeout retains eligible
unfinished items instead of dropping them from the denominator.
Database deadlines round down to milliseconds, and removal observations use the
query completion time with an upper rounding margin. Nonterminal evidence uses
the query start time and an explicit active status, so a read crossing the steady
window boundary cannot extend that evidence to its later completion. Lags end
at the first verified removal observation.
The report distinguishes freshly observed nonterminal work from missing deadline
evidence. Censored samples contribute lower bounds and an explicit incomplete
or breached percentile status. Full cohort drain has its own outcome: a drain
timeout does not by itself establish an eligible-expiry percentile breach.

## Encoding proofs and remaining acceptance work

The Rust tests
`ten_thousand_receipts_and_157_manifests_fit_the_declared_encoding_budgets` and
`production_composite_publisher_round_trips_ten_thousand_receipts_and_bounds_live_files`
construct validated bounded records, serialize them, and exercise the actual
signed publisher. They test 10,000 receipts, 157 task manifests, receipt and
retention byte caps, authenticated readback, and retained repository files.
Their synthetic timestamps are suitable for encoding tests only. Run with
`--nocapture` to retain actual byte counts; successful test results are distinct
from runtime throughput or expiry measurements.

The first constrained local attempt on 2026-10-29 did not complete admission.
It used production revision `95afd176`, measurement client `1ec1cb80`, the local
CPU-affinity profile, and a 10,000-task target. The 1,200-second admission timeout
left 8,741 receipts in the independently protected checkpoint. This count does
not prove that every receipt's task activated. Workers and expiry observation
had not started, so the attempt provides no expiry or recovery timing result.

| Observation | Recorded value |
| --- | --- |
| Resource samples / monitor errors | 52,028 / 0 |
| API sampled RSS and kernel high-water | 229,249,024 bytes (218.63 MiB) |
| Sampled repository peak | 18,043,280 bytes / 7 files |
| Diagnostic checkpoint reads / writes | 26,539,271,742 / 738,003,752 bytes |
| Diagnostic verification / publication time | 760.467 / 104.942 seconds |
| Diagnostic publication count | 260 |

The diagnostic counters are deltas from the initial metrics snapshot to one
separately identified scrape before the timeout; they are not final totals.
Verification includes typed decoding, validation and canonical reserialization.
Publication includes nested operations, so these times must not be added.
Writes already coalesced roughly 32 protected records per publication, while
each admission reread and verified the growing checkpoint. This evidence motivates
bounded reuse of authenticated immutable contents with fresh independent file,
digest, reference, key and durability checks. It does not establish acceptance.
The host exposes a MegaRAID controller with rotational-device metadata. The
operator confirmed on 2026-10-30 that its backing drives are SSDs; this is
operator evidence rather than direct media identification by the operating
system. Resource enforcement and the remaining profile equivalence still need
to be recorded with each acceptance run.

P6 acceptance still requires five fresh runs with declared warm-up, demonstrated steady occupancy
near 10,000 receipts and continuous capacity release/refill for at least three windows.
The acceptance topology and workload must include the declared principal skew,
concurrent replicas, output expiry, held and dependent tasks, large child sets,
maximum chunk budgets, and an unrelated long-running task. The logical restore
and whole-primary rollback helpers require successful real executions; adding
their source does not establish recovery performance. Report outages, holds, recovery drain,
oldest remaining obligations, database allocation/WAL, and repository storage
properties separately. Production output retention currently has a minimum of
one hour; an honest output-expiry run must allow that real deadline to elapse.
Neither a diagnostic cohort drain nor unexecuted sustained-run support
establishes the 60-second expiry p95 or 300-second recovery cleanup target.

The SDK 0.16 integration adds receipt eligibility to the durable scheduler's
candidate selection. The retained SDK 0.15 scheduler qualification predates those
checks. Rerun the opt-in P3/P4 scheduler matrix on the final retention source as
well as the P6 profiles before accepting its performance; passing correctness
regressions does not establish the added checks' latency or utilization cost.

### Shared integration diagnostic on 2026-11-01

Source `f4a00fd18645245412ddad6a2aba24e8d53786c6` completed a fresh shared-profile
run with 10,000 initial receipts and the unchanged 360-second refill window.
The production image and measurement binaries came from that same source. CPU
and memory enforcement passed, with no monitor errors and database RTT below
2 ms. Other builds and correctness tests were stopped during the measurement.

| Observation | Recorded value |
| --- | --- |
| Initial admission | 10,000 tasks in 153,629 ms |
| Total admitted and fully drained | 18,493 tasks |
| Eligible detail expirations / p95 lag | 17,341 / 56,365 ms |
| Eligible receipt expirations / p95 lag | 13,944 / 84,693 ms |
| Unknown deadlines / censored eligible observations | 0 / 0 |
| Steady pre-refill receipt observations | Minimum 5,235; median 10,000 |

This run does **not** qualify: receipt expiry exceeds 60 seconds and the receipt
population is not sustained near 10,000. Left-held interpolation of the pre-refill
observations averages 8,106.52 receipts; this is an interpolation, not a proven
lower bound or an acceptance tolerance. Recorded 1,000-task refills took
21.7–27.4 seconds and required 118–139 complete checkpoint publications. These
counters motivate a bounded coalescing window before publication, while retaining
the per-ticket activation checks. That subsequent change requires fresh runs.
Raw reports and their source/image metadata are retained under
`target/retention-544-20261031/shared-json-capture-1`.

## Bounded admission coalescing diagnostic

Source `e8147393d1f84b5d23f486547904c338678910fd` completed a fresh shared
profile with the same initial 10,000 receipts, concurrency 32, resource limits,
and 360-second refill window. The production runtime and administrator came
from that source; the native load generator's 661 build inputs were byte-identical
to its recorded `f4a00fd1` source. No other builds or tests ran concurrently.

| Observation | Recorded value |
| --- | --- |
| Initial admission | 10,000 tasks in 89,757 ms |
| Total admitted and fully drained | 22,750 tasks |
| Eligible detail expirations / p95 lag | 20,592 / 35,920 ms |
| Eligible receipt expirations / p95 lag | 15,937 / 23,759 ms |
| Unknown deadlines / censored eligible observations | 0 / 0 |
| Steady pre-refill receipt observations | Minimum 5,797; median 10,000 |

Expiry timing and enforced resources pass, but this run does **not** qualify:
receipt occupancy is not sustained near 10,000. Left-held interpolation of the
pre-refill observations averages 8,026.98 receipts; this is an interpolation,
not a proven lower bound or an acceptance tolerance. The first full refills take
about 15–16 seconds and approximately 60 checkpoint publications per 1,000 tasks.
Snapshot collection accounts for about three seconds of those refills. The next
candidate reuses a bounded history of authenticated decodings for collection,
with fresh file and key checks. That candidate requires fresh measurements.
Raw reports and source/image metadata are retained under
`target/retention-544-20261031/shared-coalescing-window-1`.

## Authenticated collection reuse diagnostic

Source `9878195356775b1a1fdcd58eb74a90b09731791e` completed another fresh shared
profile with unchanged limits and workload. The production image and administrator
match this source, and the native load generator retains its verified, unchanged
661-input build tree. Full correctness verification passed before the run; no
other builds or tests ran during measurement.

| Observation | Recorded value |
| --- | --- |
| Initial admission | 10,000 tasks in 80,803 ms |
| Total admitted and fully drained | 23,824 tasks |
| Eligible detail expirations / p95 lag | 20,315 / 43,746 ms |
| Eligible receipt expirations / p95 lag | 16,029 / 18,267 ms |
| Unknown deadlines / censored eligible observations | 0 / 0 |
| Steady pre-refill receipt observations | Minimum 6,270; median 10,000 |
| Largest application high-water RSS | 278,196,224 bytes |

Expiry timing and resource enforcement pass, but occupancy again does **not**
qualify. Left-held pre-refill interpolation averages 8,373.45 receipts, without
establishing a lower bound or acceptance tolerance. The first 1,000-task refill
takes 12,989 ms with 57 publications and 651 ms of collection work. The last takes
14,406 ms with 64 publications and 771 ms of collection work. These nested metric
durations must not be summed. Reusing authenticated collection decodings reduces
that cost, but frequent full publication still limits replenishment. A subsequent
candidate finishes an already captured queue prefix before publishing for newer
uncaptured requests, preserving queue order and exact-ticket activation checks.
That change requires fresh qualification. Raw reports and source/image metadata
are retained under `target/retention-544-20261031/shared-collection-cache-1`.

## Captured queue-prefix diagnostic

Source `861cb8cc03c562733810eb0c2fbe5a7017dba75b` passed the full correctness
suite and production build, then completed a fresh shared run with the unchanged
10,000-receipt target, concurrency, resource limits and 360-second steady phase.
The load generator's unchanged build inputs remain pinned to `f4a00fd1`.

| Observation | Recorded value |
| --- | --- |
| Initial admission | 10,000 tasks in 75,887 ms |
| Total admitted and fully drained | 24,813 tasks |
| Eligible detail expirations / p95 lag | 20,212 / 24,075 ms |
| Eligible receipt expirations / p95 lag | 15,928 / 19,583 ms |
| Unknown deadlines / censored eligible observations | 0 / 0 |
| Steady pre-refill receipt observations | Minimum 6,567; median 10,000 |

Resources and expiry timing pass, but occupancy remains underfilled. Left-held
pre-refill interpolation averages 8,581.56 receipts; it is neither a proven lower
bound nor an acceptance tolerance. The first full refill takes 12,408 ms and
48 publications; the last takes 13,694 ms and 47 publications. Initial admission
records 10,000 `create_task` calls with 347.44 cumulative operation seconds, a
34.74 ms mean including waits. Concurrent operation durations overlap and cannot
be summed as elapsed runtime. This motivates gathering for another short interval
only while reservations keep joining, with a fixed overall bound. It does not
establish that the subsequent gathering change passes qualification.
Raw reports and source/image metadata remain under
`target/retention-544-20261031/shared-captured-prefix-1`.

## Growing-batch experiment

Source `01a6e6b83c64de3525f9cb5b892b7dca9f1fdbde` tested extending the
admission gathering interval while arrivals continued, with a fixed 50 ms bound.
It passed 7,247 correctness tests and the production build. Its fresh shared run
retained the same resource limits, 10,000-receipt target and 360-second steady phase.

| Observation | Recorded value |
| --- | --- |
| Initial admission | 10,000 tasks in 75,922 ms |
| Total admitted and fully drained | 24,188 tasks |
| Eligible detail expirations / p95 lag | 18,977 / 35,686 ms |
| Eligible receipt expirations / p95 lag | 14,842 / 20,188 ms |
| Unknown deadlines / censored eligible observations | 0 / 0 |
| Steady pre-refill receipt observations | Minimum 6,372; median 10,000 |

Resources and expiry timing pass, but occupancy remains underfilled. Left-held
pre-refill interpolation averages 8,568.94 receipts; it is neither a proven lower
bound nor an acceptance tolerance. The extension showed no clear throughput
benefit and was removed, restoring the fixed 10 ms gathering interval.
Raw reports and source/image metadata remain under
`target/retention-544-20261031/shared-growing-batches-1`.

These diagnostics serialized each refill with the full cleanup observation pass.
The subsequent concurrent producer removes that serialization without raising
submission concurrency or changing expiry, population, or resource targets.
Fresh measurements are required; the driver change alone establishes no P6 result.

## Concurrent-refill diagnostic

Measurement source `b68e16829762b711f322d9b07b23504832616822` used the
byte-identical, verified `861cb8cc` production runtime with concurrent refill and
the earlier administrator-driven cleanup observations. The full suite passed
7,249 tests before the isolated shared run. Resource limits, principal skew,
concurrency, the 10,000-receipt target and 360-second steady phase were unchanged.

| Observation | Recorded value |
| --- | --- |
| Initial admission | 10,000 tasks in 74,874 ms |
| Total admitted and fully drained | 23,993 tasks |
| Eligible detail expirations / p95 lag | 20,554 / 11,426 ms |
| Eligible receipt expirations / p95 lag | 15,847 / 11,609 ms |
| Unknown deadlines / censored eligible observations | 0 / 0 |
| Steady receipt observations | Minimum 6,040; median 10,000 |
| Administrator attempts / repository-busy refusals | 577 / 429 |

Resources and expiry timing pass, but occupancy remains underfilled. Left-held
interpolation of the receipt observations averages 8,246.32; it is neither a
proven lower bound nor an acceptance tolerance. Concurrent observations improve
the recorded removal time bounds, but extra cleanup invocations compete with
admission for publication ownership. The subsequent observer reads status at
its normal cadence and leaves cleanup to production workers. It must still
prove physical removal and independently protected retirement under the same
deadlines; passing this diagnostic does not qualify that change or establish P6.
Raw reports and source/image metadata remain under
`target/retention-544-20261031/shared-concurrent-refill-1`.

## Worker-only cleanup diagnostic

Measurement source `f2f26876f10547af40d4d16a12d8770eae30d3f8` used the
verified `861cb8cc` production runtime with concurrent refill and read-only
status observations. All 7,249 correctness tests passed. The isolated shared run
kept the same workload, resource ceilings and 360-second steady phase.

| Observation | Recorded value |
| --- | --- |
| Initial admission | 10,000 tasks in 75,218 ms |
| Total admitted and fully drained | 23,698 tasks |
| Eligible detail expirations / p95 lag | 20,164 / 91,531 ms; fails P6 |
| Eligible receipt expirations / p95 lag | 15,723 / 58,227 ms |
| Unknown deadlines / censored eligible observations | 0 / 0 |
| Steady receipt observations | Minimum 6,928; median 10,000 |

Resource monitoring was valid and reported no errors. The real worker detail
cleanup failed the 60-second p95 target; the earlier administrator-driven
diagnostics had supplemented that maintenance. Occupancy also remained
underfilled. Left-held interpolation averages 8,943.46 receipts and is neither
a proven lower bound nor an acceptance tolerance.

The maintenance loop discarded its productive-work result and always slept for
the full poll interval. A repository-busy refusal also became an idle result.
The subsequent scheduling change retries both after a bounded publisher pause,
retaining normal cadence for idle, blocked-only and failed passes. Row, byte,
manifest and resource bounds stay unchanged. Fresh worker-only measurements
must establish whether that fix meets P6.
Raw reports and source/image metadata remain under
`target/retention-544-20261031/shared-worker-observation-1`.

## Prompt-maintenance diagnostic

Source `b470c94411f6dae6c98bc36d3646b73d33e28067` retains the same bounded
passes and retries productive or repository-busy maintenance after at most
100 ms. All 7,251 correctness tests and the real both-TLS production build passed
before the isolated shared run.

| Observation | Recorded value |
| --- | --- |
| Initial admission | 10,000 tasks in 76,572 ms |
| Total admitted and fully drained | 18,602 tasks |
| Eligible detail expirations / p95 lag | 17,401 / 35,216 ms |
| Eligible receipt expirations / p95 lag | 13,602 / 39,854 ms |
| Unknown deadlines / censored eligible observations | 0 / 0 |
| Steady receipt observations | Minimum 3,639; median 10,000 |

Resource monitoring was valid and reported no errors. Expiry timing passes,
but population is substantially underfilled, so this run does not qualify P6.
Left-held interpolation averages 7,103.08 receipts and is neither a proven lower
bound nor an acceptance tolerance. New refill batches still waited for a
successful administrator status acquisition, coupling load generation to the
same publication lock under measurement. The subsequent driver schedules
refills from physical receipt observations before attempting status; protected
cleanup proof and all workload/resource bounds remain mandatory. The production
runtime is unchanged by that driver correction. Fresh measurements are required.
Raw reports and source/image metadata remain under
`target/retention-544-20261031/shared-maintenance-retry-1`.

## Independent-refill diagnostic

Measurement source `143609fc51744feced7dde33bdf8d2b25139a1cd` uses the
unchanged, verified `b470c944` production image. All 7,251 correctness tests,
strict Clippy, formatting, OpenAPI consistency and Markdown lint passed before
the isolated shared run. The native measurement executable was rebuilt, with
all production inputs checked byte-for-byte against the verified image source.

| Observation | Recorded value |
| --- | --- |
| Initial admission | 10,000 tasks in 75,752 ms |
| Total admitted and fully drained | 21,603 tasks |
| Eligible detail expirations / verified p95 upper bound | 19,505 / 142,130 ms; fails P6 |
| Eligible receipt expirations / verified p95 upper bound | 15,333 / 110,452 ms; fails P6 |
| Unknown deadlines / censored eligible observations | 0 / 0 |
| Steady receipt observations | Minimum 5,706; median 10,000 |
| Refill producers started during a busy status pass | 13 of 13 |
| Total idle time between refill producers | 8,279 ms; largest gap 1,408 ms |
| Administrator attempts / repository-busy refusals | 370 / 299 |
| Largest application kernel RSS high-water mark | 241,528,832 bytes, below 512 MiB |
| Maximum measured database RTT | 326,625 ns, below the shared 2 ms limit |

The driver fully drained every admitted identity and retained complete eligible
evidence, but correctly exited nonzero for the P6 timing failures. Resource
monitoring was valid with no errors, and actual CPU/memory limits were verified.
The population remained underfilled. Left-held interpolation averages 8,550.83
receipts and is neither a proven lower bound nor an acceptance tolerance.

Refills now proceed independently of status access. Repository-lock contention
still delays independently verified completion observations. One separately
recorded, read-only database spot check late in the drain found 18 eligible task
rows with oldest lag 438.674 ms and five eligible receipts with oldest lag
91.221 ms. That spot check is not a percentile, does not establish earlier
physical cleanup latency and cannot replace the failing verified timing result.
Future measurement must distinguish observation-lock delay from physical backlog
while preserving the independent proof required for every cleanup success.

Raw reports and source/image metadata remain under
`target/retention-544-20261031/shared-refill-scheduling-1`; the additional spot
check is recorded in `shared-refill-scheduling-1-physical-spotchecks.jsonl` beside
that directory. This diagnostic establishes neither P6 acceptance nor the
remaining repeated local/shared, real-hour output, or recovery qualification.

## 17 December 2026 qualification review

**P6 failed in all ten runs.** At
[`c07eed8c`](https://github.com/hubuum/hubuum/commit/c07eed8c7933e4f3cb68d2bf18f7ff2b8693cac3),
the [qualification workflow](https://github.com/hubuum/hubuum/actions/runs/49924932133)
drained 67,378 tasks locally and 71,207 on the shared profile. Every verified
p95 exceeded 60 seconds. Every run fell below 10,000 receipts before refill.
The deferral and performance targets in
[#561](https://github.com/hubuum/hubuum/issues/561) remained in effect after this series.

The [retained report](task_retention_lifecycle.json) records the source, image,
binary and report digests, per-run counts, distributions, resource peaks,
refill decisions and recovery results. Download the
[local reports](https://github.com/hubuum/hubuum/actions/runs/49924932133/artifacts/17071706948),
[shared reports](https://github.com/hubuum/hubuum/actions/runs/49924932133/artifacts/17068977321)
and [long probes](https://github.com/hubuum/hubuum/actions/runs/49924932133/artifacts/17068119993)
within the 90-day artifact retention window for every task lifetime.

### Timing and occupancy

Each cohort used the checked-in workload, readiness and authentication warm-up,
30-second detail window, 120-second terminal-anchored receipt window,
360 seconds of refill and at most 1,000 submissions per refill. The minimum
column uses physical receipt counts just before a refill decision. Status
observations alone missed dips. All eligible counts below had zero unknown
deadlines, zero censored completions and zero remaining overdue age at drain.
The timing columns are verified nearest-rank p95 upper bounds in milliseconds.

| Profile and run | Admitted | Minimum | Eligible details | Detail p95 | Eligible receipts | Receipt p95 | Busy status attempts |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Local 1 | 13,190 | 9,392 | 4,391 | 146,429 | 3,465 | 145,441 | 212/239 |
| Local 2 | 13,269 | 9,072 | 5,013 | 271,575 | 3,966 | 245,828 | 221/240 |
| Local 3 | 13,566 | 9,160 | 4,934 | 282,185 | 3,878 | 280,184 | 211/236 |
| Local 4 | 13,547 | 9,215 | 4,899 | 287,787 | 3,834 | 290,872 | 224/244 |
| Local 5 | 13,806 | 9,068 | 5,054 | 320,606 | 3,995 | 307,820 | 226/242 |
| Shared 1 | 14,515 | 5,674 | 10,483 | 164,097 | 8,429 | 122,446 | 255/267 |
| Shared 2 | 13,580 | 5,679 | 11,032 | 217,365 | 8,704 | 226,957 | 246/261 |
| Shared 3 | 14,568 | 5,505 | 10,664 | 312,347 | 8,620 | 284,035 | 253/264 |
| Shared 4 | 14,756 | 5,159 | 11,021 | 188,176 | 8,679 | 191,580 | 255/266 |
| Shared 5 | 13,788 | 6,031 | 10,661 | 323,536 | 8,445 | 251,303 | 253/264 |

Pooling individual eligible lifetimes within each profile gives the following
distributions in milliseconds. The review independently recomputed each
per-run distribution from the recorded deadlines and verified observations.

| Profile and expiry | Eligible | p50 | p95 | p99 | Maximum |
| --- | ---: | ---: | ---: | ---: | ---: |
| Local details | 24,291 | 96,999 | 288,803 | 321,066 | 333,180 |
| Local receipts | 19,138 | 168,448 | 287,784 | 308,193 | 316,347 |
| Shared details | 53,861 | 94,792 | 298,470 | 324,171 | 334,246 |
| Shared receipts | 42,877 | 115,296 | 254,032 | 284,088 | 293,976 |

The largest per-run p95 for physical absence was 13,709 ms. During refill,
2,356 of 2,523 status attempts found the control repository busy. This delays
independent verification. The oldest eligible receipt seen by successful
status observations reached 2,274 ms locally and 7,551 ms on shared. Missed
observations prevent treating either as a bound on backlog. Investigate
contention during checkpoint verification and the time between refills.
Preserve both physical absence and authenticated checkpoint evidence.

### Resources and independent recovery probes

The release image and probes came from one build. Each profile ran alone on
a separate four-vCPU Ubuntu 24.04 hosted VM. Host exclusivity beyond the VM
is unverified. PostgreSQL 18.7 supersedes the 18.6 profile reference for this
diagnostic. The driver verified CPU and memory cgroups and configured eight
pool connections per process. Local PostgreSQL used two CPUs and 2 GiB,
shared PostgreSQL four CPUs and 4 GiB. Each API or worker had two CPUs and
512 MiB. The shared quotas exceed the VM's simultaneous CPU capacity.
All resource samples were valid. Peak application RSS and kernel high-water
marks were 295,575,552 and 295,575,552 bytes locally and 267,591,680 and
268,128,256 bytes on shared. Maximum measured shared database RTT was
1,312,090 ns, below 2 ms. These checks cannot establish host equivalence.

The timing cohorts had no deliberate outages or holds. The separate 100-task
probe exercised held and dependent details, 1,201-child imports and an
interrupted external effect. Its real one-hour output disappeared 2,662 ms
after expiry. The safety drill completed in 108.060 seconds. Logical restore
preserved the external counter in 3.816 seconds. Physical rollback retained
independent authority and quarantine across an interrupted reapplication,
then passed the native replay check in 4.796 seconds overall. These drill
durations are below 300 seconds. General orphan cleanup after other failures
and sustained-load acceptance remain open.

## 18 December 2026 qualification review

**P6 remained open after this series.** Every measured p95 on
[`129f8782`](https://github.com/hubuum/hubuum/commit/129f87823284e8306ce2cbac921b4a5950aee9bf)
met the 60-second limit. The five local reruns and five shared runs drained
127,952 tasks. All ten dropped below 10,000 receipts. Four earlier local
cohorts timed out. The [workflow](https://github.com/hubuum/hubuum/actions/runs/50253891660)
passed on retry, but sustained load and host suitability still require review.

The [evidence summary](task_retention_observer.json) includes all four revisions,
their build identities, checksums, resource peaks, refill decisions, failed
attempts and per-run distributions. The raw reports have 90-day retention.
Download the [first local attempt](https://github.com/hubuum/hubuum/actions/runs/50253891660/artifacts/17219813151),
[local retry](https://github.com/hubuum/hubuum/actions/runs/50253891660/artifacts/17230602285),
[shared series](https://github.com/hubuum/hubuum/actions/runs/50253891660/artifacts/17218344270)
and [separate probes](https://github.com/hubuum/hubuum/actions/runs/50253891660/artifacts/17216242012)
for individual lifetimes. Image and binary hashes matched across these artifacts.
Only the local job was repeated on this revision.

### Changes and earlier attempts

- [One authenticated session for status](https://github.com/hubuum/hubuum/actions/runs/50126490588)
  reduced observation delay. All five local cohorts reached the 1,024-manifest
  ceiling and retained 280–857 task rows. Shared run five lost a refill response.
- [Grouping partial detail batches](https://github.com/hubuum/hubuum/actions/runs/50181116494)
  allowed all local cohorts to drain using 326–333 manifests. Shared runs one
  and two exceeded the 2 ms database RTT limit. Run three stopped on HTTP 410.
  A deterministic test reproduced an inconsistent read when a task settled
  between reading its receipt and its details. The hosted trace cannot establish
  whether this race caused the 410.
- [Using a single snapshot for retries](https://github.com/hubuum/hubuum/actions/runs/50213010748)
  passed that regression. No further 410 occurred. Both shared attempts had one
  failed HTTP send and four complete cohorts. Neither attempt established five
  consecutive complete runs.
- The final client kept no idle connections. It had no send failures. This
  observation alone cannot establish what caused the previous errors.
  Concurrency, submission deadlines and HTTP 503 retries stayed unchanged.

### Steady expiry and complete drain

Each row covers 360 seconds of refill after the initial 10,000 tasks. Minimum
occupancy includes physical counts taken while a refill was running. The two
p95 columns give verified upper bounds in milliseconds. Recomputing nearest
ranks from original task deadlines and observations reproduced every result.
Each eligible denominator had zero unknown deadlines, zero censored observations
and zero remaining overdue age. The drain column also covers tasks outside the
steady window. No deliberate holds or outages occurred during timing runs.

| Profile and run | Admitted | Minimum | Eligible details | Detail p95 | Eligible receipts | Receipt p95 | Busy status | Drained |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Local first 1 | 12,273 | 9,847 | 3,057 | 11,368 | 2,285 | 11,400 | 23/70 | No |
| Local first 2 | 12,381 | 9,869 | 2,858 | 14,156 | 2,420 | 15,393 | 35/78 | No |
| Local first 3 | 12,277 | 9,700 | 2,993 | 25,277 | 2,290 | 32,897 | 43/82 | Yes |
| Local first 4 | 12,226 | 9,815 | 2,730 | 15,211 | 2,231 | 17,228 | 36/79 | No |
| Local first 5 | 12,081 | 9,845 | 2,887 | 17,266 | 2,162 | 20,144 | 34/78 | No |
| Local retry 1 | 12,557 | 9,698 | 3,282 | 14,574 | 2,568 | 15,937 | 33/75 | Yes |
| Local retry 2 | 12,624 | 9,771 | 3,457 | 14,585 | 2,649 | 15,484 | 39/78 | Yes |
| Local retry 3 | 12,442 | 9,846 | 3,258 | 14,241 | 2,479 | 15,516 | 37/77 | Yes |
| Local retry 4 | 12,533 | 9,797 | 3,322 | 18,843 | 2,554 | 18,925 | 33/74 | Yes |
| Local retry 5 | 12,533 | 9,749 | 3,307 | 14,705 | 2,561 | 15,205 | 32/74 | Yes |
| Shared 1 | 12,542 | 8,381 | 4,615 | 26,907 | 3,714 | 26,822 | 52/88 | Yes |
| Shared 2 | 12,896 | 8,352 | 5,489 | 21,133 | 4,507 | 22,306 | 49/85 | Yes |
| Shared 3 | 13,016 | 8,130 | 5,277 | 17,514 | 4,471 | 15,959 | 31/73 | Yes |
| Shared 4 | 13,066 | 8,599 | 5,450 | 21,444 | 4,360 | 22,658 | 44/82 | Yes |
| Shared 5 | 13,743 | 8,376 | 5,504 | 22,552 | 4,485 | 23,528 | 42/82 | Yes |

Pooled distributions use individual eligible lifetimes within each attempt.
All latency values are milliseconds. The first local attempt stays separate
to preserve its drain failures.

| Profile and expiry | Eligible | p50 | p95 | p99 | Maximum |
| --- | ---: | ---: | ---: | ---: | ---: |
| Local first details | 14,525 | 6,435 | 15,325 | 27,606 | 44,206 |
| Local first receipts | 11,388 | 6,879 | 20,640 | 32,990 | 42,591 |
| Local retry details | 16,626 | 6,944 | 14,895 | 20,134 | 29,029 |
| Local retry receipts | 12,811 | 7,444 | 16,191 | 20,412 | 27,611 |
| Shared details | 26,335 | 7,790 | 22,552 | 49,621 | 75,076 |
| Shared receipts | 21,537 | 10,526 | 23,295 | 27,835 | 38,646 |

The 1,200-second observer limit expired in first local runs 1, 2, 4 and 5.
They still had 1,025, 1,415, 2,144 and 1,163 physical receipts respectively.
The latest known receipt deadlines fell beyond the observation limit in all
four. Runs 2 and 4 also lacked terminal timestamps for 174 and 960 tasks at
shutdown. No run on this build consumed more than 330 manifests. The repeat
used the same 1,200-second limit and completed in 1,157–1,182 seconds per cohort.

### Why the population fell

During the local retry and shared runs, 392 of 788 status attempts met a busy
repository, compared with 2,356 of 2,523 on the previous measurement method.
The sampling cadence changed. Those figures describe observation opportunities
and cannot measure lock utilization. The highest physical-absence p95 was
5,781 ms locally and 20,845 ms on shared. The largest overdue receipt ages
seen at successful status reads were 3,430 and 24,889 ms respectively.

- **Local retry.** 530 of 860 snapshots were below target, 379 during an active
  refill. Across 151 batches there were 28 HTTP 503 retries. Summing the
  intervals between launch decisions minus the preceding reported admission
  durations gives 237.878 seconds across five runs. This includes process
  startup, registration and observation overhead.
- **Shared.** 600 of 915 snapshots were below target, 570 during an active
  refill. Across 30 batches there were 15,330 HTTP 503 retries. The same
  between-batch estimate totals 37.925 seconds. Batches of 1,000 took
  56.565–100.799 seconds. The lowest pre-launch count was 8,171, above the
  physical minimum of 8,130.

Measure where shared admission spends time during publication contention and
why requests receive 503. A faster observer alone cannot refill capacity while
the only producer is busy. For local runs, measure producer startup and the
tail of task execution separately. Keep the 10,000 target, original clocks,
bounded producer, verification requirements and failure evidence.

### Follow-up on the December 18 reports

Across the five shared refill series, 6,972 admissions without duplicate
or conflict probes encountered 15,148 HTTP 503 responses. For 42 admissions
the entire request took less than `1,000 × unavailable_attempts` milliseconds.
The old publisher selected its batch after the one-second lock wait, even on
timeout. Late arrivals could therefore receive the group's refusal after
waiting only part of that second. The old reports cannot establish how many
failures came from this path. The server now leaves later arrivals queued
on timeout. A successful publisher can still serve them immediately.

In the four incomplete local runs, the last known terminal timestamps were
1,178–1,202 seconds after observation started, with 174 and 960 unknown
terminal timestamps in runs two and four. Even the known 120-second receipt
windows extended past the 1,200-second observation limit. On the successful
retry, the last terminal timestamps were 1,034–1,059 seconds after start.
All five retries completed with 19–43 seconds to spare. This isolates a long
execution tail from the earlier gaps between refill batches.

The observer launches a refill only after recording a deficit. Any such
launch therefore proves that at least one sample fell below target. Keep
those samples in the evidence. A fresh series must still demonstrate the
required sustained workload and satisfy the original P6 review.

### Resource and recovery checks

The workflow used separate four-vCPU Ubuntu 24.04 VMs and PostgreSQL 18.7.
Readiness and authentication were warmed without executing tasks. CPU and
memory limits were verified and process monitoring was valid. Each application
process had two CPUs, 512 MiB and a pool configured for eight connections.
Local PostgreSQL had two CPUs and 2 GiB, shared PostgreSQL four CPUs and 4 GiB.
The shared quotas exceed available simultaneous CPUs. Physical host exclusivity
and equivalence to the reference profile remain unverified.

Local retry peak sampled RSS and kernel high-water mark were both 302,632,960
bytes. Shared peaks were 265,699,328 and 266,018,816 bytes. The maximum shared
database RTT was 1,586,851 ns, below 2 ms.

The separate probe drained 100 tasks and observed output removal 3,205 ms
after the one-hour deadline. The safety drill covered holds, dependencies,
1,201-child imports and an interrupted external effect in 107.761 seconds.
Logical recovery preserved the external counter in 3.809 seconds. Physical
rollback preserved independent authority and quarantine during interrupted
reapplication and verified replay in 4.706 seconds overall. These drills were
within 300 seconds. General orphan cleanup and full P6 acceptance remain open.

## 19 December 2026 qualification review

**P6 remains unqualified.** [Run 50532686833](https://github.com/hubuum/hubuum/actions/runs/50532686833)
tested [1e9c2b6b](https://github.com/hubuum/hubuum/commit/1e9c2b6b5b9a02f4741503f16f95de2edb82ec13)
with the new admission timeout counters and producer timings. All 15 cohorts
drained, accounting for 207,553 tasks. Every verified expiry p95 met the
60-second target. Every cohort fell below 10,000 physical receipts.

The first shared series exceeded the 2 ms database round-trip limit in run
four. The full shared repeat stayed within that limit and reached the lowest
occupancy of any series. Keep both attempts. The minimum and mean occupancy
below are diagnostics. No tolerance has been adopted.

### Occupancy and expiry by run

![Five local, five shared and five repeated shared receipt traces over 360 seconds](task_retention_refill.svg)

The chart holds each physical count until the next query completes, starting
at 10,000 and stopping at 360 seconds. The estimated mean is the area under
that step curve divided by 3,600,000 receipt-seconds. Minimum counts include
samples taken while a producer was active. The true minimum can occur between
samples. The three estimated series means were **98.61%, 92.40% and 87.21%**.

The p95 columns give verified expiry lag in milliseconds. For each task whose
original deadline fell in the steady window, subtract that deadline from the
verified observation time, clamp to zero and take the nearest rank separately
for details and receipts. All 30 recalculated distributions matched the raw
reports. Each eligible denominator had zero unknown deadlines, zero censored
observations and zero outstanding overdue age. The 503 column counts refill
retries. RTT is the maximum database round-trip time in milliseconds.

| Run | Admitted | Minimum | Mean | Eligible details | Detail p95 | Eligible receipts | Receipt p95 | 503 | RTT |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Local 1 | 14,639 | 9,569 | 98.58% | 5,966 | 10,777 | 4,664 | 10,801 | 0 | 0.514 |
| Local 2 | 14,644 | 9,582 | 98.59% | 6,015 | 10,775 | 4,662 | 11,858 | 0 | 0.789 |
| Local 3 | 14,703 | 9,570 | 98.46% | 6,067 | 10,525 | 4,726 | 11,074 | 0 | 0.215 |
| Local 4 | 14,588 | 9,583 | 98.62% | 5,912 | 13,123 | 4,600 | 14,029 | 0 | 0.412 |
| Local 5 | 14,564 | 9,630 | 98.83% | 5,938 | 9,445 | 4,595 | 9,953 | 0 | 0.712 |
| Shared 1 | 13,504 | 8,383 | 92.82% | 5,029 | 47,384 | 4,120 | 30,477 | 1,837 | 0.795 |
| Shared 2 | 12,988 | 8,354 | 92.35% | 5,327 | 29,645 | 4,336 | 24,389 | 1,726 | 0.636 |
| Shared 3 | 13,563 | 8,220 | 91.70% | 5,409 | 47,590 | 4,372 | 26,891 | 2,384 | 0.983 |
| Shared 4 | 13,549 | 8,309 | 92.07% | 5,341 | 28,235 | 4,300 | 27,563 | 2,000 | 2.793 |
| Shared 5 | 12,780 | 8,468 | 93.06% | 5,112 | 55,429 | 4,155 | 25,773 | 1,608 | 0.791 |
| Repeat 1 | 13,957 | 7,129 | 87.97% | 7,955 | 21,913 | 6,279 | 24,863 | 1,754 | 0.934 |
| Repeat 2 | 13,142 | 6,965 | 87.27% | 7,896 | 19,303 | 6,235 | 21,264 | 1,673 | 0.919 |
| Repeat 3 | 13,157 | 6,781 | 86.13% | 8,021 | 32,901 | 6,375 | 32,895 | 1,686 | 0.704 |
| Repeat 4 | 14,071 | 6,987 | 87.54% | 7,675 | 18,342 | 6,153 | 19,487 | 2,095 | 0.240 |
| Repeat 5 | 13,704 | 6,874 | 87.12% | 7,748 | 16,199 | 6,124 | 17,410 | 2,228 | 0.241 |

### Where the refill time went

**Local.** All 170 refill batches completed without an HTTP 503. Across the
165 intervals between successive batches, 160.943 of 223.527 seconds (72%)
elapsed between producer completion and collection. To reproduce the interval,
subtract the previous launch timestamp and that producer's `elapsed_ms` from
the next launch timestamp. Pair each interval with the earlier producer's
`completion_to_join_ms`. Exclude the final producer of each run. A completion
notification can avoid idle polling, although synchronous work in the observer
can still delay collection.

**Shared.** Across the two series all 18,991 refill retries came from fresh
requests. The totals in each run matched the increases in both
`admission_lock_timeouts` and `service_unavailable` across the two API
processes. Process start times stayed stable within each before/after pair.
Compared with 15,330 retries in the previous five shared runs, the two new
five-run totals fell by 37.7% and 38.4%. Cohort sizes and execution rates
varied. These counts cannot identify the process holding the lock.

On shared, 5,570 refill tasks needed a retry. On the repeat, 5,779 did,
including 2,903 with multiple retries. For every retried task the cumulative
failed response time in `fresh_retries.response_us` was at least one second
per attempt on average. The short aggregate waits seen on 18 December did
not recur. These totals cannot resolve individual attempts within a request.

The shared repeat admitted 18,031 refill tasks in 1,325.373 seconds of
producer workload time (13.60/s). The fastest 1,000-task batch reached 15.96/s using
its reported `elapsed_ms`. First observations of physical receipt absence
averaged 25.53/s across the final 240 seconds of each repeated run. That
comparison uses different windows and indicates a refill bottleneck. Physical
absence alone cannot prove verified retirement. Reducing producer collection
time would recover only 18.811 seconds between batches across this repeat.
Investigate exclusive checkpoint work as well as refill scheduling.

### Resources, recovery and retained evidence

All timing reports recorded valid sampling and the configured CPU and memory
limits. Peak application kernel high-water marks were 300,965,888 bytes
locally, 277,221,376 on shared and 271,306,752 on the repeat. Equivalence
to the reference hosts remains unverified.

The separate one-hour output expired 2,599 ms past its deadline. Safety
checks included 1,201-child imports and an interrupted external effect.
Logical restore preserved the external counter. Physical rollback preserved
the independent head and quarantine during interrupted reapplication and
verified native replay. The drills took 107.740, 4.000 and 6.042 seconds
respectively. General orphan cleanup within 300 seconds still needs evidence.

The [machine-readable summary](task_retention_refill.json) retains build
identities, archive and report hashes, pooled percentiles, per-run counts,
resource peaks and timing totals. GitHub retains the raw
[local](https://github.com/hubuum/hubuum/actions/runs/50532686833/artifacts/17333790637),
[shared](https://github.com/hubuum/hubuum/actions/runs/50532686833/artifacts/17334175763),
[shared repeat](https://github.com/hubuum/hubuum/actions/runs/50532686833/artifacts/17336951266)
and [probe](https://github.com/hubuum/hubuum/actions/runs/50532686833/artifacts/17333120082)
archives for 90 days. All four archive digests matched GitHub. The source,
container and binary identities agreed across the archives.

## 29 December 2026 scope decision

The [maintainer decision](https://github.com/hubuum/hubuum/issues/561#issuecomment-8194706578)
ends P6 qualification work for Project 3. Three production diagnostics on
[`9f5b7f5f`](https://github.com/hubuum/hubuum/commit/9f5b7f5f186fb3aabbf1669d1906f16a90f830e7)
used the same application binaries, 10,000 initial receipts, 32 callers and a
1,000-request refill cap. All 42,669 tasks drained. Across the 360-second
steady windows, 21,024 detail deadlines and 16,838 receipt deadlines fell due.
The observer verified all of them, with zero unknown or censored observations.

| Profile | Drained | Refill occupancy | Detail p95 | Receipt p95 |
| --- | ---: | ---: | ---: | ---: |
| Local, rotating storage | 13,149 | 97.09% | 15.763 s | 16.321 s |
| Shared, rotating storage | 14,559 | 80.93% | 48.313 s | 36.724 s |
| Shared, NVMe | 14,961 | 81.40% | 26.150 s | 33.369 s |

Refill occupancy measures the time-weighted physical count relative to 10,000
during seconds 120–360. Both shared runs fell substantially below target.
All six verified expiry p95s met the 60-second limit, although 359 individual
details on shared rotating storage took longer than 60 seconds to verify.
The [proposed occupancy thresholds](https://github.com/hubuum/hubuum/issues/561#issuecomment-8191148514)
remain diagnostic only.

Separate drills verified cleanup of a sealed unpublished export within
11.450 seconds of recovery and a protected export within 13.458 seconds of
hold release. General orphan cleanup within 300 seconds remains unproven.
Future qualification requires sustained refill, reference environment
equivalence, five fresh runs per profile and the full safety and recovery
probes on the final build.
