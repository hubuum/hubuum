# Task admission and worker scaling

[Issue #785](https://github.com/hubuum/hubuum/issues/785) measures how quickly workers
can finish tasks while clients make replacements ready and cleanup retires old
receipts. Base changes on `project/workload-lifecycle`. These experiments add no
Project 3 release gate. The [P6 workload](task_retention_measurement.md) and
[scheduler acceptance runs](../task_scheduling.md#measurement) have their own
targets and fixtures.

- [Scheduler plans after refill](task_scheduler_refill.md) follows plans
  cached on a nearly empty queue through the next wave of submissions.
- [Capacity at the start of a claim](task_claim_capacity.md) separates
  the first capacity call from the scheduler's later counter. It compares
  shorter claim transactions at one to eight Hubuum worker processes.
- [Worker wakeups during refill](task_poll_wakeups.md) counts how many
  worker slots try to claim newly ready tasks and measures the cost of
  empty polls at one to eight Hubuum processes.
- [Coordinating worker sweeps](task_sweep_coordination.md) measures how
  sharing the pause between cleanup passes affects throughput, queue
  time and expiry lag at one to eight Hubuum processes.
- [Decoding task checkpoints](task_checkpoint_decode.md) separates how
  often APIs publish checkpoints from the time spent reading, capturing
  and publishing each one.
- [Admission during receipt expiry](task_admission_contention.md) measures
  how often admission and completion lock requests overlap work by other
  writers during the first wave of replacements.
- [Queueing receipt writers](task_receipt_writers.md) compares worker
  throughput, claim latency and how often a later completion finishes first.
- [Finishing imports](task_import_completion.md) measures how fewer
  database calls affect completion latency at one to eight processes.
- [Concurrent claims and completions](task_claim_overlap.md) measures
  how often the two operations overlap and how that affects throughput.
- [Scaling worker processes](task_worker_processes.md) measures how fast
  one, two, four and eight worker processes drain an existing queue.
- [Inserting protected tasks](task_admission_insert.md) separates the key
  lookup, task insert and receipt preparation under the retention lock.
- [Selecting tasks during refill](task_queue_selection.md) measures how many
  task and index entries PostgreSQL visits during worker polls.
- [Exclusive retention lock time](task_retention_locks.md) compares
  worker claims, terminal settlement, admission and cleanup across expiry waves.
- [Where admission time goes](task_admission_phases.md) separates
  checkpoint capture and publication from individual submission transactions.
- [Preparing task purges under load](task_purge_preparation.md) compares
  grouped commits and ordered candidate checks during expiry and refill.
- [Worker cleanup batch limits](task_cleanup_batches.md) compares three
  and eight pending batches per worker pass under the same expiry workload.
- [Worker cleanup and receipt comparison](task_worker_sweeps.md) measures
  the phases of a cleanup pass and tests a faster comparison of protected receipts.
- [Checkpoint session costs](task_checkpoint_sessions.md) compares the
  time APIs and workers hold the lock and tests a cheaper way to encode
  protected receipts.
- [Protected admission under load](task_admission_batching.md) compares a
  shorter gathering window with the original publisher at low and high load.
- [Shared service](#isolated-shared-baseline) measures the replacement
  shortfall when the first receipts expire.
- [Mixed imports and exports](#mixed-service-runs-on-december-29) compare
  the PostgreSQL activation change with the original service.
- [C83 results](#local-results-and-decision) isolate the effect of two
  submitters using the same capacity grant and ordered activator.

## Start with the shared expiry wave

The [handoff](https://github.com/hubuum/hubuum/issues/785#issuecomment-8195937561)
points to seconds 120–240 of the shared workload. An occupancy improvement
can come from removing fewer expired receipts. Check new reservations, physical
retirements and completions of **original** tasks in the same interval.

Build the baseline image as shown below. Use the existing shared profile
on that revision. Keep the original 10,000 protected dry runs, 32 callers,
two APIs, two worker processes with two slots each and 30/120-second detail
and receipt lifetimes. The shared run uses the unchanged observer with no
SQL timing probes. Each producer may request up to 1,000 replacements.
The shorter experiment below varies concurrent requests to one HTTP API.

```bash
cargo build --release --locked -p hubuum-scale-benchmark
cargo build --release --locked --features embedded-migrations --bin hubuum-admin
python3 -I -S tests/python/run.py integration task-retention \
  --image hubuum-server:baseline --profile shared --steady-seconds 360 \
  --refill-max-batch 1000 --timeout 3600 \
  --scale-binary target/release/hubuum-scale-benchmark \
  --admin-binary target/release/hubuum-admin \
  --output-directory target/shared-base
python3 -I -S tests/python/run.py integration task-scaling \
  --retention-run target/shared-base/run-1 --output-directory target/shared-waves
```

On a separate Docker VM, add `--container-snapshots` to the shared command.
Omit `--admin-binary` in this mode. The observer invokes the image's
`hubuum-admin` inside a dedicated container with two CPUs and 512 MiB.
This places status in the same kernel as the APIs and workers. On the Mac
used here a host process and a Linux container could each take exclusive
ownership of the same bind-mounted file. Two containers correctly excluded
each other. The observer still reads back the reported checkpoint on the host.

This diagnostic reads each container's CPU quota, memory limit, peak memory
and CPU usage at registration and before shutdown. Use `observer-admin` for
the status container's resource use. Per-pass host process costs cover the
Docker client. This mode lacks the Linux host's process tree, repository
high-water mark and publication lock samples. It leaves `measurement_valid`
false for qualification.
Keep the entire run directory private. Only share the aggregate `waves.json`.

To vary the number of Hubuum worker containers during refill, pass
`--worker-processes` with **one** of `1`, `2`, `4` or `8` per shared
snapshot run. The default is two. Keep two slots per process, two APIs
and the four-CPU database constant. One slot across all workers stays
reserved for internal work. The driver records the counts in
`resources.json` and labels deployments with a different number of
workers `task-retention-scaling-v1`. At eight processes the fixture
sets PostgreSQL `max_connections` to 160 and records it as
`postgres_max_connections`. The [application budget](../distributed_deployment.md#capacity-planning)
alone can exceed the image's 100 connections before counting the
observer, refill clients and status command. The option requires
`--container-snapshots` and a run that starts workers. The qualification
topology stays fixed.

To compare checkpoint ownership, also pass `--sample-checkpoint-sessions`
on **both** snapshot runs. The driver spreads a three-second pause across
all metrics endpoints in each round, 750 ms per endpoint by default.
Each request can refresh database gauges. The offline report includes
counters for complete scrape intervals in seconds 120–240 and 120–360.
Check the coverage bounds for each replica.
The [timers](../../observability/runbooks/task-queue.md) record a whole
operation at completion, including work begun before the first scrape.
Missing data from older runs remain unavailable.

Add `--trace-retention-locks` to both 360-second snapshot runs to see which
transactions hold the retention control row. This option enables
PostgreSQL commit timestamps and installs the [short workload's
probe](../../crates/hubuum-storage-postgres/src/scale_benchmark/task_scaling.sql)
in the disposable database before seeding. It adds writes and can change
timings. Keep `marks.json` private and check that the runs share the same
`task_probe_sha256` in `resources.json`. The default shared run omits the probe.

The offline reader includes `retention_lock` for each traced window. It joins
marks by transaction, counts only the first writer or claim lock call, and excludes
shared activation locks. The call includes waiting and reading the authority.
The measured hold runs from the function's return to PostgreSQL's commit
timestamp. It excludes work inside the function and the final commit flush.
Occupancy clips holds to the window. Distributions include whole transactions
that committed within it. Claims include selection, lease and fence marks.
Completions split at the trigger that observes the terminal task update.
Transactions without a matching transition or scheduler mark appear under
`other`. Rollbacks leave no marks. If the database clock moves backwards
during a lock call, intersecting windows report `retention_lock.unavailable`.
Other windows and independent cleanup observations remain usable.

After a full drain with one successful execution per task, each traced
window with readiness marks includes `worker_queue`. Its backlog covers
every ready task still awaiting a lease, including tasks carried in from
earlier windows. The three latency distributions follow tasks that became
ready in this window through the first lease and completion, even when
they finished after the cutoff. These distributions use PostgreSQL
commit times in microseconds. An empty cohort has no latency estimate.
Older runs without readiness marks and runs with repeated leases or
mixed outcomes omit the queue breakdown.

With a complete queue trace and valid lock clocks, newer captures also
report `worker_polls`. The probe assigns each execution slot a number
within the capture. These numbers distinguish slots in the same process.
They cannot identify a process or track a slot across deployments.

- `ready_bursts` groups consecutive ready commits up to 10 ms apart.
  Count each attempt by the start of its first claim lock call, from the
  first ready commit until just before 10 ms after the last. Only groups
  entirely inside the window count. Divide `distinct_slots_total` by
  `bursts` for the average number of slots that tried to claim work per
  group. A slot can contribute once per group, even if it polls twice.
- `empty_by_queue` counts empty attempts by commit. The queue was empty
  at both lock request and scheduler entry (`already_empty`), emptied
  between the two (`drained_before_selection`), or still had unleased
  work at scheduler entry (`ready_at_selection`). A task counts as ready
  from its ready commit up to its lease commit. A competing claim may
  already be in progress. These counts cannot establish whether the
  scheduler had eligible work or which event woke a slot.
- `hold_us` sums each empty poll from lock acquisition to commit.
  `pre_selection_us` covers the part before the scheduler call. These
  durations can overlap across slots and include time outside the
  window for attempts already in progress at its start.

The top-level `observed_hold_us` and `hold_fraction` count serialized
writers, including older builds' exclusive claims. A compatible claim
can hold the row while it waits for capacity. Per-operation hold times
add the time of each transaction. Occupancy fractions count overlapping
time once. Use `concurrency.union_hold_fraction` for the share of the
window with any writer or claim lock held.

`concurrency.claim_completion_overlap_fraction` measures the share of
the window when a successful claim and a completion were both underway.
The claim interval starts at scheduler entry, after the initial capacity
wait. The completion interval starts when its lock call returns. Both
end at commit. This excludes empty polls and workers waiting to take
their turn at the scheduler.

For admissions with two exclusive calls, the probe times the task insert
from the statement timestamp through the after-row triggers. The reader
reports time before the insert (`pre_insert`), the statement through that
point (`task_insert`), and the interval until the receipt function requests
the same lock (`pre_receipt`). The surrounding intervals include client
work and round trips. Older traces group all three under `pre_relock`.
`relock` and `post_relock` cover the second call and the rest of the hold.

Newer probes record the first capacity call in the transaction before
the worker enters the scheduler. In `retention_lock.by_operation`, both
`claim` and `empty_poll` include `initial_capacity` when that group has
samples. Each distribution counts whole attempts by commit in microseconds.

- `before_call` starts at the return of the retention lock function and
  ends at entry to the first capacity call.
- `call` ends when the capacity function returns. It includes time waiting
  for the policy row and work inside the function.
- `after_call_to_selection` runs from that return to scheduler entry.
- `held_through_commit` starts at the same return and ends at the commit
  timestamp. It includes `after_call_to_selection`. The row can remain
  locked until PostgreSQL finishes committing.

The first three durations add up to the time before selection.
The scheduler's `capacity_wait_us` counter times a later call on a lock
the transaction already holds. Older traces omit `initial_capacity`.
Compare the same probe revision on both images.

Each `claim` and `empty_poll` group with counter data includes `scheduler_work`.
It covers complete scheduler calls in transactions that committed in the window.
`task_entries` adds sequentially returned task rows and entries returned by
all task indexes. `task_blocks` counts requests for their blocks, including
cache hits. The distributions include totals, p50, p95 and maxima. The
`over_1024_entries` count uses the same threshold as the queue regression test.
The two counter reads fall outside selection time and inside the retention
hold. Older traces omit these counters. Match probe hashes when comparing runs.

The offline reader takes one or more existing run directories. It matches
original task UUIDs to terminal clocks and joins each producer to its decision
and registration. Keep database, producer and observer clocks aligned. For each
half-open window, it reports bounds on physical arrivals and retirements.
Producer entry and registration bracket arrivals. The original expiry deadline
and first observed absence bracket a retirement. Each physical snapshot
constrains both counts because the initial population plus arrivals minus
retirements equals the number still present. HTTP retries add no arrivals.
The time-weighted occupancy estimate carries each observed count forward to
the next sample. Inspect the largest gap, unknown clocks, censored deadlines,
expiry p95 and drain outcome before comparing runs.

The replay separates `original_completed` and `refill_completed` by
terminal time. `refill_unknown` counts replacements with a producer
already started and no evidence to settle their terminal state by the
end of the window. A terminal state can include failure or cancellation.

At seconds 120, 240 and 360, `expiry_backlog_at_s` includes every known
deadline before the cut, even if it fell in an earlier window.
`awaiting_absence` counts records without observed physical removal.
`awaiting_verification` also includes removals still awaiting independent
confirmation. `oldest_unverified_ms` gives the age of the earliest such
deadline. The two `peak_awaiting_*` counts are independent maxima over the
preceding 120 whole seconds, including the cut. They can miss shorter
spikes. These counts include observation delays. A legacy report with
no first absence time uses verification as its evidence of absence.
Check `unknown_deadlines` separately before comparing the counts.

`refill_503_responses` counts import refusals by server completion time,
including responses from producers that straddle a boundary. It is available
only if the API logs reconcile with the client's total refill retries.
`admission_stages` counts only producers entirely inside each window.

### Replaying the archived shared runs

[Run 50532686833](https://github.com/hubuum/hubuum/actions/runs/50532686833)
used `1e9c2b6b` on December 19. Each row sums the first wave over five runs.
See [per-run counts, expiry lags and drain status](task_scaling.json).

| Series | Original completions | At most this many fresh admissions | At least this many retirements |
| --- | ---: | ---: | ---: |
| [Shared](https://github.com/hubuum/hubuum/actions/runs/50532686833/artifacts/17334175763) | 5,843 | 6,641 | 13,462 |
| [Shared repeat](https://github.com/hubuum/hubuum/actions/runs/50532686833/artifacts/17336951266) | 10,133 | 7,960 | 17,692 |

All ten runs drained. In every first wave, even the upper bound on new
receipts fell short of the lower bound on retirements. The repeat finished
more original work during that window while its population fell faster.
The first series exceeded the database round-trip budget in run four. See the
[original review](task_retention_measurement.md#19-december-2026-qualification-review)
for the machine and sampling limitations. The
[December 29 diagnostics](https://github.com/hubuum/hubuum/issues/561#issuecomment-8194706578)
on `9f5b7f5f` used different hardware and a newer revision.

### Local environment on December 29

The host was an Apple M4 Pro with 14 cores and 48 GiB of memory running
macOS 27.2.1. Docker Desktop ran Linux 7.0.14 on ARM64 with engine 29.9.2,
14 virtual CPUs, 23.4 GiB of memory and cgroup v2. The service measurements
used PostgreSQL 18.7, a host bind mount for the checkpoint repository and a
native HTTP client on loopback. Each of the four shared application containers
had two CPUs and 512 MiB. The database had four CPUs and 4 GiB. Use the
[aggregate results](task_scaling.json) for image and workload digests.

### First local attempt

The first local shared run on `9f5b7f5f` admitted all 10,000 initial tasks in
113.6 seconds without an HTTP 503 retry. It registered 7,838 replacements in
33 complete batches. In the last batch, 76 of 77 requests succeeded and one
exceeded the 15-second API allowance, returning HTTP 422 after 16.468 seconds.
The client failed the batch. The observer exited without a final physical
occupancy report or a verified drain. One API also reported unsettled HTTP
work at shutdown. Exclude this attempt from timing comparisons. Other
compilation and tests were running on this host.

### Isolated shared baseline

The repeat used the same image and limits after the other work finished.
The initial 10,000 requests took 83.4 seconds without a 503 response.
Workers finished 117 originals before the observer started its clock.
The 16 replacement batches admitted 11,918 new tasks with 555 HTTP 503
retries. The bounds account for a final batch that straddled the cutoff.

| Seconds | Mean occupancy | Minimum receipts | Fresh admissions | Retirements | Original completions |
| --- | ---: | ---: | ---: | ---: | ---: |
| 0–120 | 100.00% | 9,976 | 0–24 | 24–78 | 8,865 |
| 120–240 | 83.52% | 7,144 | 5,779–5,918 | 8,564–8,618 | 1,018 |
| 240–360 | 73.75% | 6,823 | 5,751–6,115 | 5,112–5,131 | 0 |
| 120–360 | 78.63% | 6,823 | 11,645–11,918 | 13,676–13,749 | 1,018 |
| 0–360 | 85.76% | 6,823 | 11,669–11,918 | 13,754–13,773 | 9,883 |

At most 69.1% of first-wave retirements were replaced, leaving a deficit
of at least 2,646 receipts. The last 120 seconds recovered some ground,
but the refill period as a whole replaced at most 87.2% of retirements.
Each range bounds its own window, so adjacent upper bounds need not sum
to the combined upper bound. The largest gap between samples was 2.397 s.

All 21,918 tasks completed and both kinds of cleanup drained after 529.8 s
on the observer clock. No application reported unsettled work at shutdown.
Among deadlines in the steady interval, verification lag p95 was 11.481 s
for 17,489 detail removals and 11.200 s for 13,773 receipt retirements.
All eligible deadlines were observed. The local result reproduces the
first-wave shortfall. Sustained 10,000-task operation remains unqualified.

## Scale worker processes with a backlog

To isolate execution from producer speed, submit all tasks to a single API
before starting workers. The driver launches the worker containers in
parallel and waits for every process to pass its startup checks. For each
deployment, `registration.json` records the observed registration time
and the startup attempts in process order. Older runs started workers
sequentially. Check `worker_start` before comparing whole-drain rates.
Hold `--slots` fixed to vary process count. Each
process runs in its own container with its own pool and maintenance loop.
Use `--worker-processes 1 --slots 1 2 4 8` to vary concurrency inside one
process. The [worker measurements](task_worker_processes.md) distinguish
those two experiments.

```bash
python3 -I -S tests/python/run.py integration task-scaling \
  --image hubuum-server:baseline --worker-processes 1 2 4 8 \
  --slots 2 --seed 4000 --runs 2 --output-directory target/worker-drain
```

This mode uses protected dry-run imports. The default workload queues
4,000 tasks with one collection each. Pass `--workload large` and omit
`--seed` to queue 400 tasks with 128 collections each. Each repetition
starts with fresh databases and reverses the previous order. The rate covers commits
from the 40th percentile of completion times up to the 90th percentile.
The driver rejects a run if registration overlaps this interval, the
queue runs dry or any process contributes no completions. If startup consumes
too much of the queue, increase the seed equally on both builds up to
the 5,000-task limit. `whole_drain_per_s` includes
the first scheduler call through the last completion.

Keep the raw directories private. In `report.json`, compare `by_process`,
`leases` and `retention_lock` alongside `completed_per_s`. Lease time includes
waiting to record completion. The fixed execution ceiling is 64. The
[internal reservation](../task_scheduling.md#worker-availability-and-reservations)
still applies. Use the shared expiry workload to check concurrent refill.

## Compare shorter workloads

Use a Docker engine with CPU quotas, cgroup v2 and a writable bind mount for
the checkpoint repository. Run the native client with Python 3.11 or later.
Build the two production images from the revisions under test, giving them
different local tags. Build the measurement client once from this checkout
and use that same binary for both images.

```bash
docker build --build-arg 'CARGO_BUILD_FLAGS=-F tls-rustls -F tls-openssl --locked --release' \
  --tag hubuum-server:baseline .
cargo build --locked --release -p hubuum-scale-benchmark
python3 -I -S tests/python/run.py integration task-scaling \
  --image hubuum-server:baseline --workload mixed --runs 3 \
  --output-directory target/scaling-base
```

After building the candidate as `hubuum-server:candidate`, repeat the matrix.

```bash
python3 -I -S tests/python/run.py integration task-scaling \
  --image hubuum-server:candidate --workload mixed --runs 3 \
  --baseline target/scaling-base/report.json --output-directory target/scaling-next
```

Each repetition compares one and two concurrent submissions to the same API
at 1, 2, 4 and 8 configured worker slots. Even repetitions reverse the client
order. The first two slot counts both support one ordinary task at a time.
A single worker shares capacity with internal tasks. Larger pools reserve one
worker for internal work, leaving 1, 3 and 7 ordinary slots. The report includes
the actual scheduling mode and registered capacity. See
[worker reservations](../task_scheduling.md#worker-availability-and-reservations).

For a shorter iteration, use `--slots 1 4` and one run. Keep the one-slot
case to detect regressions. Use `--seed` to change the initial backlog and
`--count` to extend the stream. A run without both physical detail removal
and receipt retirement during overlap fails and retains its observations.
Increase the count on both sides if the stream finished too soon.

## Workload examples

| Workload | Requests | What to look for |
| --- | --- | --- |
| `small` | One dry-run collection per import | Admission delay and time workers spend without a ready task |
| `mixed` | Every third task exports classes. Other tasks create a unique collection each. | Real effects, class rotation and principal wait times |
| `large` | Each dry run plans 128 collections with 512-byte descriptions | Request size, validation time and the worker drain after admission stops |
| `replay` | Repeat every small import and change the body for every second key | Duplicate recognition and conflict response cost under load |

```bash
for workload in small mixed large replay
do
  python3 -I -S tests/python/run.py integration task-scaling \
    --image hubuum-server:baseline --workload "$workload" --slots 1 4 \
    --output-directory "target/scaling-$workload"
done
```

The default seed has 60 protected tasks submitted at concurrency eight before
worker startup. Refill sends 180 fresh requests as fast as the selected number
of clients permits. Each client waits for the original HTTP response, resolves
the stable identity and completes any replay probes before taking another
request. Refill is independent of the rate of receipt retirement. The seed
and refill use the same recipe with disjoint keys. The first sequence number
is zero. Every ten requests assign eight to one principal and one each to two
others. Except in `replay`, every tenth request also checks an exact duplicate
and a changed body. The Rust client checks the original ID and UUID and requires
the specific HTTP 409 conflict reason. Those retries follow the original response.
Concurrent same-key admission is exercised separately in the PostgreSQL tests.

Each case creates fresh PostgreSQL, API and worker containers. PostgreSQL gets
two CPUs and 2 GiB. Each application gets two CPUs, 512 MiB and an eight-connection
main pool. The driver checks kernel limits and reads CPU usage and memory peaks.
Keep the host, Docker configuration, storage and client placement fixed across
images. Avoid competing builds during measurements. The client runs outside
the application quotas. CPU and WAL deltas bracket worker startup through the
terminal drain and include observation overhead. Memory peaks include setup.

The driver enables real protected publication and sets detail and receipt
lifetimes to one and two seconds respectively. Worker polling uses 250 ms.
After starting the container, the driver retries its readiness check every
10 ms by default. The first refill transaction may lag the first worker
selection. Compare the measured offset and unfinished seed count across
runs. Export outputs have a one-hour lifetime, so the short run exercises detail
cleanup through imports. The benchmark never advances the database clock.
It samples authorized task discovery and administrator capacity during refill.

## Reading the evidence

The driver writes the generated recipes, HTTP client results, database marks
and read latencies into a new directory per case. If a task fails,
`worker-failures.json` retains the worker's reported error and task kind
when available. Keep these files local.
Share the aggregate `report.json`, which uses synthetic principal ordinals
and contains no task UUIDs, bearer tokens, request bodies or protected keys.
`comparison.json` gives each case's median before, after and percentage change.
For publisher stages, `*_success_mean_us` compares the median of the
individual runs' means per successful call. A stage is omitted when any
run lacks a measured success. Inspect failures separately in `report.json`.
The comparison rejects failed or incomplete matrices, different workload and probe inputs,
different client binaries and mismatched resource ceilings. Read the individual
runs for variability. A positive change in latency or resource use is a cost.

| Field | Interpretation |
| --- | --- |
| `completion_per_s` | All successful tasks including the seed, from the first successful scheduler call's start to the last terminal commit |
| `ready_per_s` | Fresh replacements divided by the time from the first replacement's admission transaction start through the last activation commit |
| `paired_per_s` | Replacements divided by the union of the two overlapping windows, charging both worker startup work and the final drain |
| `overlap` | Completions and replacement activations committed in the intersection, divided by that same interval. Includes separate physical purge and receipt retirement counts. |
| `overlap.queue` | Time-weighted mean, peak, empty fraction and maximum age of ready, unclaimed tasks. Work already ready at the start keeps its original age. |
| `overlap.retention_lock` | Committed writer and claim holds during producer and worker overlap, split by operation using the shared run's clock definitions |
| `refill_offset_us`, `seed_unfinished_at_refill` | Delay from the first successful selection's start to the first refill transaction and the remaining seed backlog then |
| `pending_protection` | Fresh reservations waiting for activation during refill. The concurrent fraction measures time with at least two pending reservations. |
| `p95_us.ready` | Replacement reservation commit to protected activation commit. Includes checkpoint publication and any contention. |
| `p95_us.pre_activation` | Reservation commit to the start of the activation transaction for the same task. Compute each interval before taking the percentile. |
| `p95_us.activation` | Only the final activation transaction, from transaction start to commit |
| `api_checkpoint` | Changes in API counters between client scrapes bracketing refill. Verification, publication and coalescing durations are cumulative and can overlap. |
| `admission_stages` | Calls and cumulative seconds by stage and outcome for each API, including the number of complete and crossing batches |
| `fresh_http_p95_ms` | Client-observed fresh response, including retries and backoff |
| `refill_fairness` | Replacement starts during overlap, total starts and ready-to-claim p95 and maximum wait by kind and synthetic principal. Seed startup delays are excluded. |
| `p95_us.discovery`, `p95_us.capacity` | Client latency for the first queued-task page and administrator status |

The [SQL probe](../../crates/hubuum-storage-postgres/src/scale_benchmark/task_scaling.sql)
runs only in the disposable database. It calls the original functions, records
unlogged marks inside their transactions and resolves the commit timestamp
from each mark's inserting transaction. Rolled-back marks disappear. The driver
requires one preparation, activation, selection, lease, execution fence and success
per fresh task. It checks that the claim stages commit together and rejects
observed removals before their deadlines. PostgreSQL timestamps precede any
remaining commit flush and client response time.

The service's [publication code](../../src/services/deletion_recovery/task_receipts.rs)
allows up to 10 ms for other requests to join a batch of at most 32 tickets.
The admission coalescing timer spans the wait for the result, including time
spent on checkpoint work and activation. Use the [four publisher timers](../../observability/runbooks/task-queue.md)
to distinguish this delay from time spent in the database. A session can
activate tickets that another publisher has already protected. It can also
publish once and activate the remaining tickets as a second group. Divide
each duration by its own call count. Never add these times to the verification,
publication or coalescing totals.

The offline reader uses the client's existing before and after scrapes.
Shared reports separate `initial_stages` from the replacement batches.
The `summary` under `admission_stages` includes the last producer even when
it finishes after the 360-second cutoff. Each window includes only producers
that both started and registered their results inside it. A batch that crosses
a boundary contributes to the physical bounds but its timings are excluded
from that window. The reader rejects incomplete scrape pairs, process
restarts between refill samples and counter resets. Older JSON snapshots
preserve only selected totals. Missing stages and call counts are unknown.

Lock call time includes the authority read. Capacity wait includes scheduler
input checks. Selection includes the capacity lock call. Lease update time runs
from scheduler return to the task row's after-trigger, including probe overhead.
Execution fence time covers the separate durable claim function. The reported
claim hold fraction sums the time from return of the outer retention lock call
to commit, clipped to the window. It includes empty polls. This undercounts
time before the function returns and the interval between the commit timestamp
and lock release. Probe writes, worker registration and HTTP observations add
work. Compare like-for-like runs and avoid treating these values as exact
kernel wait time or a proof of scheduler fairness.

## PostgreSQL activation change

An ordinary fresh import previously required four task reads during activation.
The adapter loaded the visible task, checked its legacy flag, retrieved its
identity evidence and looked for a pending invocation. It also read and locked
the same principal twice when the submitter initiated the task.

The candidate projects the legacy flag, identity evidence and presence of an
invocation alongside the visible task. For an import with one principal and
no invocation this reduces six reads to two. A query budget test covers that
case. A single `FOR SHARE` lock covers both references only when their integer
IDs and captured UUIDs agree. A different initiator still requires a separate
lock. If an invocation exists, the adapter reads and consumes it only after a
successful transition. The transaction still checks the receipt generation,
checkpoint lineage and execution fence and appends the original provenance.

No schema, migration, client or configuration change is required. The previous
binary can use the same records. The in-memory adapter and shared storage
contract are unchanged.

### Mixed service runs on December 29

The first baseline matrix completed seven cases. With eight slots and
two clients, one of 80 exports failed, leaving 239 successful tasks.
The failure committed 535 ms after the first selection started. The first
detail purge committed at 1,197 ms. The original probe did not retain the
worker error, so the cause is unknown. Exclude the entire matrix. The
driver now saves the worker's reported reason on unsuccessful runs.

The repeat starts with eight slots, followed by four, two and one. It uses
the same workload, quotas and success checks. To reproduce its original
readiness polling interval, set `--startup-poll-ms 500` on each image.

```bash
python3 -I -S tests/python/run.py integration task-scaling \
  --image hubuum-server:baseline --workload mixed --slots 8 4 2 1 --startup-poll-ms 500 \
  --output-directory target/mixed-base
python3 -I -S tests/python/run.py integration task-scaling \
  --image hubuum-server:candidate --workload mixed --slots 8 4 2 1 --startup-poll-ms 500 \
  --baseline target/mixed-base/report.json --output-directory target/mixed-next
```

The arrows show the original image followed by the activation change.
Each case ran once per image. All 3,840 tasks succeeded. The clients
checked 384 duplicates and 384 changed requests. Every case overlapped
physical purge and retirement, though only two purges occurred with two
slots and two clients on each image. The [individual results](task_scaling.json)
include all resource and wait measurements.

| Slots | Clients | Finished/s | Ready/s | Pairs/s | Ready p95 ms | Activation p95 ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 27.97 → 29.94 | 22.56 → 22.63 | 20.98 → 22.45 | 26.26 → 27.15 | 6.97 → 7.70 |
| 1 | 2 | 31.36 → 31.85 | 41.16 → 43.01 | 23.52 → 23.88 | 33.40 → 31.61 | 9.47 → 9.02 |
| 2 | 1 | 27.37 → 29.48 | 22.06 → 22.31 | 20.53 → 22.11 | 27.99 → 27.94 | 8.19 → 6.90 |
| 2 | 2 | 32.82 → 30.98 | 40.68 → 42.23 | 24.62 → 23.23 | 32.70 → 32.37 | 8.62 → 8.09 |
| 4 | 1 | 29.72 → 30.13 | 22.51 → 22.82 | 22.29 → 22.60 | 27.05 → 29.47 | 9.71 → 8.46 |
| 4 | 2 | 46.44 → 46.17 | 35.34 → 39.31 | 34.83 → 34.62 | 38.98 → 36.45 | 14.45 → 11.44 |
| 8 | 1 | 28.90 → 29.52 | 22.04 → 24.00 | 21.68 → 22.14 | 27.14 → 25.54 | 9.56 → 8.58 |
| 8 | 2 | 44.09 → 44.37 | 37.49 → 33.99 | 33.07 → 33.28 | 43.06 → 64.11 | 11.57 → 11.88 |

Activation p95 fell in six cases. It rose by 0.73 ms with one slot and one
client and by 0.31 ms with eight slots and two clients. One-slot paired
throughput increased under both client counts. At four and eight slots with
two clients it changed by less than 1% in either direction.

With eight slots and two clients the candidate finished 45.13 tasks/s
during overlap and made 33.99 replacements/s ready. The queue was empty
63.6% of the time. The claim lock was held for an estimated 23.25% of
overlap. Successful claim calls to the outer lock took 41.84 ms at p95,
selection took 2.40 ms, lease recording 0.71 ms and the execution fence
0.08 ms. Total container CPU time went from 13.93 to 14.04 seconds and WAL
from 11.05 to 12.02 MiB. The client sampled discovery and administrator
status 226 times each across the candidate runs.

All three principals started every replacement. With two slots and two
clients, the busy principal waited 4.98 s at p95 for an import to start
on the candidate. The two lighter principals waited 0.82 and 0.68 s.
Their samples contain just 12 imports and six exports each. Inspect the
maximum waits and starts within overlap alongside those percentiles.

### Controlling the start of refill

The harness originally retried the worker readiness probe every 500 ms.
Workers could process much of the seed during one retry. For eight slots
and two clients, refill began 611 ms after the first selection on the
baseline and 92 ms after it on the candidate. They had 20 and 60 tasks
left respectively. The corresponding 43.06 and 64.11 ms readiness p95
measurements include that difference in workload. The same timing issue
affects several rows, including the single-worker comparisons.

The follow-up used the new 10 ms default with `--slots 8 1` and reversed
the image order. Run the candidate first, then the baseline, each in a
fresh directory. The table keeps the same baseline to candidate order as
above. Only the driver's container readiness retry interval changed. Worker
polling, queue policy, request schedule and resource limits stayed fixed.

| Slots | Clients | Offset ms | Seed unfinished | Pairs/s | Ready p95 ms | Activation p95 ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 46.2 → 50.3 | 60 → 60 | 22.65 → 22.64 | 28.11 → 28.42 | 7.55 → 7.38 |
| 1 | 2 | 53.4 → 65.3 | 60 → 59 | 24.85 → 24.97 | 32.73 → 33.84 | 8.60 → 8.04 |
| 8 | 1 | 83.5 → 131.1 | 60 → 59 | 22.08 → 22.19 | 28.29 → 26.46 | 8.94 → 8.28 |
| 8 | 2 | 98.7 → 106.7 | 60 → 60 | 34.64 → 34.76 | 50.79 → 58.97 | 32.28 → 19.43 |

All 1,920 additional tasks succeeded. Both images began refill with 59 or
60 seed tasks unfinished. In the eight-slot, two-client case the baseline
purged 108 details and retired 153 receipts during overlap. The candidate
purged 108 and retired 152. With one slot and two clients the purge counts
were 2 and 44 respectively. Cleanup pressure can still differ at similar
admission rates.

### Adoption decision

**Keep the smaller activation query set.** It removes four round trips
on the common path and shortens the time spent holding the activation lock
after acquisition. In the repeat, p95 for that hold fell from 3.54 to
3.00 ms with one slot and one client, and from 3.45 to 2.86 ms with eight
slots and two clients. Activation p95 fell in all four cases. Paired
throughput changed by at most 0.5%. These short runs provide no evidence
of a sustained throughput gain.

At eight slots with two clients, p95 between reservation commit and the
start of activation rose from 32.40 to 38.98 ms. The API recorded 44
contended checkpoint lock attempts on the baseline and 66 on the candidate.
Readiness p95 rose by 8.18 ms even with the faster activation transaction.
The per-task clocks isolate the earlier delay. They cannot determine which
publisher caused it. Percentiles from separate stages do not add up.

The [next experiment](task_admission_batching.md) separates batch formation,
session acquisition, publication and activation. It includes the first shared
expiry wave and an investigation of the one-off export failure.

## C83 prototype comparison

The supplied `hubuum-785-prototypes.zip` has SHA-256
`e51064d3a6bbf1db1c798f486ede0564f9075e0a9111a5d15fdc3413176f8da6`.
Its `indexes` layout uses separate execution state. It simulates dry-run
imports by one principal without HTTP, checkpoint publication or physical
cleanup. A pair is one original finish and one replacement made ready. Do
not compare these rates directly with the HTTP runs.

The local diagnostic retains the eight receipt partitions, two pending
slots, one ordered activator, original SQL locks, joined task check and
three-second countdown. Adjacent tickets either advance to different
partitions or share a partition in pairs. It extends the archived worker
count checks to two workers using the same SQL specialization as the
other counts. Reconstruct the pinned SQL fingerprints before execution.

The separate `hubuum-785-c83-adapter.zip` contains the local driver, five
round summaries and their comparison. Its SHA-256 is
`bda84246ae0cd39f19679fc98bf55fc88d24aaf65f6c6fcddabb786b63e5ef8f`.
Extract it into its own directory. From there, recompute the medians or
run a fresh diagnostic against the original handoff archive.

```bash
python3 -BIS report.py results
python3 -BIS run.py /path/to/hubuum-785-prototypes.zip /tmp/local-785
python3 -BIS report.py /tmp/local-785/diagnostic
```

The original safety proofs for all three layouts, duplicate and conflict
tests, byte limits, recovery and all seven discovery plans passed. First
run the original seven smoke trials, then 16 local smoke trials of 128
pairs. Use four counterbalanced rounds of 16 fresh clones, with 4,096
originals and 2,048 pairs per measured trial. Each round uses a new
PostgreSQL 18.7 cluster with a 3 GiB ceiling, no swap and twelve virtual
CPUs on ARM64 Docker Desktop. A shell inside the container samples the
cgroup and process counts every 50 ms. The controller runs on macOS.
These are local measurements. The original Linux machine used distinct
physical cores and a separate controller affinity. The Rust test suite
ran on this host during the prototype diagnostics.

For each worker count, exclude both sides of a pair if either side misses
the two-second overlap requirement or a clock check. Use common rounds
when comparing worker counts. Include simultaneous client intervals only
once in the wall clock and preserve each client's cumulative wait time.
The capacity call includes work inside the helper. A higher call duration
does not directly measure time asleep waiting for a lock.

### Local results and decision

The following medians compare one and two submitters at a **fixed** worker count.
Readiness runs from the beginning of submission to activation commit.
Nine trials missed the two-second overlap floor, leaving 27 of 32 matched
comparisons. All four single-worker pairs on distinct partitions and the
last two-worker pair on distinct partitions lacked a valid comparison.
No invalid trial was replaced.

| Partitions | Workers | Pairs of trials | One, pairs/s | Two, pairs/s | Change | One, p95 ms | Two, p95 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Distinct | 1 | 0 | — | — | — | — | — |
| Distinct | 2 | 3 | 242.82 | 239.21 | -1.49% | 1.87 | 2.83 |
| Distinct | 4 | 4 | 486.42 | 484.96 | -0.30% | 2.10 | 2.92 |
| Distinct | 8 | 4 | 871.00 | 838.17 | -3.77% | 2.24 | 3.16 |
| Colliding | 1 | 4 | 110.82 | 111.13 | +0.28% | 1.43 | 2.31 |
| Colliding | 2 | 4 | 237.90 | 239.85 | +0.82% | 1.75 | 2.47 |
| Colliding | 4 | 4 | 490.36 | 488.27 | -0.43% | 2.11 | 2.94 |
| Colliding | 8 | 4 | 764.07 | 700.78 | -8.28% | 2.36 | 3.27 |

Use the [common-round medians](task_scaling.json) for scaling comparisons.
With distinct partitions and one submitter, four workers delivered 486.65
pairs/s and eight delivered 867.05 in the three rounds common to two,
four and eight workers. This differs from the original Linux result.
The local host sustained a higher refill rate. The single-worker collision
test shows a 0.28% difference with wins in both directions.

**Keep one submitter in this prototype.** At eight workers the second
submitter reduced paired throughput in all eight matched comparisons.
On distinct partitions, the two submissions overlapped for 55.5% of the
common worker and refill interval. Cumulative capacity call time per pair
rose from 32 to 508 microseconds. The claim lock was already held during
about 86% of the worker interval. Both pending slots were full for only
3.1% of the overlap with two submitters. With collisions and two submitters,
858.3 tasks finished each second during overlap while just 663.7 became ready.

Next, measure the cost of preparing a private candidate before acquiring
capacity. Keep writes inside the grant until trigger, foreign-key and
maintenance lock order is proven safe. Preserve the locked row comparisons,
recheck all capacity and identity facts after acquiring the grant and keep
a single ordered activator. No prototype layout, index, runtime selector or
scheduler change is proposed for production.

## Correctness checks

Run the [PostgreSQL suite](../testing.md) alongside a proposed change. Keep
fault injection separate from timed throughput. The native
[retention tests](../../crates/hubuum-storage-postgres/tests/task_retention.rs)
pause one same-key reservation before commit and require a competing backend
to be blocked by it. They test both commit and loss of the first connection,
then retry without using either outcome. One receipt generation must consume
one capacity reservation. A separate rollback followed by two activation
attempts must emit exactly one queued event.

The same suite checks the effect of a restored initiator whose integer ID
matches the submitter but whose UUID differs, recovery of a nonterminal
admission, receipt holds and purge deadlines. The
[submission tests](../../src/services/tasks/submission/tests/http.rs) cover
independent receipt and task read permissions. The
[worker fencing tests](../../src/tasks/tests/fencing.rs) race cancellation
against claiming and finalization, roll back an expired claim and recover an
import committed before the worker disappeared. For a packaged restore with
a real external effect, run the separate
[recovery probes](task_retention_measurement.md) on a suitable Linux host.

## What operators can see

The administrator's `GET /api/v1/admin/task-capacity` and
`GET /api/v1/admin/config` show registration, reservations, unsupported kinds
and successful or promoted starts. `hubuum-admin --task-retention status` shows
retention state. Check the [task queue runbook](../../observability/runbooks/task-queue.md)
and the [Hubuum tasks and workers](../../observability/dashboards/tasks.json)
dashboard for oldest queued age, worker
iterations, queue wait and execution p95, terminal outcomes and lease recoveries.

Prometheus exposes `hubuum_task_claims_total`, `hubuum_task_completions_total`,
`hubuum_task_queue_wait_duration_seconds` and
`hubuum_task_execution_duration_seconds` by kind and applicable outcome.
The `hubuum_control_checkpoint_` series cover publication, verification, lock
contention and admission timeouts. Per-stage SQL timings, commit-based readiness
and principal comparisons belong to the isolated diagnostic. No principal,
worker, task or key identifiers are added to metric labels.
