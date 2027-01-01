# Worker wakeups during refill

**Four Hubuum worker processes finished the most work during live
refill at 66.41 tasks/s.** With a queue that stayed full, eight
processes led at 187.46 tasks/s. Doubling the number of processes
from four to eight cost 20.3% of live throughput and gained 6.9% on
the preloaded queue. PostgreSQL had four CPUs throughout.

Spacing out repeated wakeups reduced empty attempts at every process
count. At eight workers, empty polls held their locks for 34% less
cumulative time, but throughput rose only 1.7%. For one or two tasks
arriving on an empty queue, the time to obtain a lease rose by about
10 ms at p95. Use the [worker sizing guide](../distributed_deployment.md#sizing-hubuum-task-workers)
and [per-run results](task_poll_wakeups.json) to compare the two workloads.

## Decision

Keep the delay after a notification finds no work. It reduced empty
attempts in every live pair, and both four- and eight-process pairs
finished more tasks. Leave the first wakeup and successful workers
alone. The two-worker slowdown and the cost to small arrivals argue
against extending the delay to more attempts.

The reduction in cumulative hold time overstates the CPU saving. At
eight processes the combined container CPU time per admitted task
fell from 86.02 to 85.24 ms. At four it fell from 77.79 to 76.26 ms.
These figures use each run's container snapshots, including the
database, APIs, workers and observer, divided by all tasks admitted
during that run. The lock measurements below cover the timed window.

## Scaling during live refill

We compared the [shared cleanup pause](task_sweep_coordination.md) in
`8d983ac9` with the same build plus a short delay after a notification
that found no work. Each process ran two slots. One slot across the
deployment was reserved for internal work.

| Processes | Ordinary slots | Control tasks/s | Spaced tasks/s | Change | Control queue p95, s | Spaced queue p95, s | Spaced time with no ready tasks |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 30.85 | 32.54 | +5.5% | 211.172 | 196.064 | 0.0% |
| 2 | 3 | 59.68 | 58.93 | −1.3% | 39.843 | 45.452 | 1.1% |
| 4 | 7 | 63.77 | 66.41 | +4.1% | 0.632 | 0.363 | 26.8% |
| 8 | 15 | 52.05 | 52.92 | +1.7% | 0.088 | 0.094 | 56.3% |

Queue time runs from the commit that made a task ready to the commit
that granted its lease. The two-worker regression appeared in both
orders. With spaced retries, 16,368 tasks became ready during the
average four-minute window and 14,143 finished. Work built up even
though the individual completion lock calls became slightly faster.
With one worker, the initial seed still accounted for 58% of
completions in the timed window.

At four workers the live rate increased in both pairs, by 0.77 and
4.50 tasks/s. The queue wait improved in only one pair. At eight,
the gains were 1.51 and 0.23 tasks/s. Two pairs cannot establish how
much of these small differences will repeat on another host.

### Replacing retired receipts

Accepted replacements, retries and submission latency cover the
entire refill. The last two use deadlines
and commits during seconds 120–360. The deficit is retirements minus
newly prepared receipts. A positive number means the deployment
retired receipts faster than clients replenished them.

| Processes | Wakeups | Accepted per run | HTTP 503s per 1,000 accepted | Submit p95, ms | Receipt deletion lag p95, s | Deficit |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Control | 8,822.5 | 0.00 | 656.5 | 1.29 | −26.5 |
| 1 | Spaced | 9,168.5 | 0.00 | 663.5 | 1.29 | 3.5 |
| 2 | Control | 16,711 | 12.93 | 1,032.5 | 5.43 | 818 |
| 2 | Spaced | 16,465.5 | 13.88 | 1,015.5 | 5.69 | 398 |
| 4 | Control | 16,272.5 | 11.74 | 1,048 | 4.29 | 2,343.5 |
| 4 | Spaced | 16,375.5 | 12.24 | 1,012.5 | 5.08 | 2,194.5 |
| 8 | Control | 13,079.5 | 6.88 | 1,094 | 3.31 | 3,184.5 |
| 8 | Spaced | 13,674 | 5.34 | 1,050 | 3.45 | 2,907.5 |

At four workers the increase in completions came with slower cleanup.
Receipt deletion lag rose by 0.79 s and detail deletion lag rose
from 4.98 to 5.94 s. At eight, clients submitted more replacements in
both pairs. The lower combined retry rate came from the first pair.
The second pair went from 4.81 to 5.26 HTTP 503s per 1,000.

## What an empty poll costs

Each process hears a PostgreSQL notification when a submission becomes
ready. A slot may find that a peer has already claimed the work. The
[worker loop](../../src/tasks/worker.rs) now spaces out another
notification after that slot woke and found no work. Each slot picks
a delay of 25–75 ms starting at the end of the empty attempt. The random
offset separates retries across processes. A notification during this
time guarantees a retry, and later notifications cannot postpone it.

A successful worker can claim again immediately. The normal poll
deadline can fire earlier, and runtime settings and shutdown interrupt
the wait. No database transaction, execution permit or lease is held
during this delay. The change leaves worker registration, maintenance
checks, archive recovery, lease renewal and execution fencing in place.

The [poll diagnostic](task_scaling.md#start-with-the-shared-expiry-wave)
counts distinct slots that began a claim from the first ready commit
until just before 10 ms after the last commit in a group. A gap over
10 ms starts a new group. The averages include groups with no attempts.
A claim can start for several reasons, so this measures concurrent
attempts near readiness without attributing them to a notification.

| Processes | Wakeups | Slots per 1–2 tasks | Slots per larger group | Empty polls | Summed hold, s | Time with any empty hold |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Control | 1.39 | 1.36 | 3,547.5 | 6.87 | 2.86% |
| 1 | Spaced | 0.86 | 0.98 | 2,298.5 | 4.27 | 1.78% |
| 2 | Control | 1.38 | 1.55 | 6,522 | 15.33 | 6.39% |
| 2 | Spaced | 1.13 | 1.17 | 3,777 | 9.18 | 3.83% |
| 4 | Control | 1.69 | 2.89 | 9,917.5 | 40.21 | 14.92% |
| 4 | Spaced | 1.36 | 2.34 | 7,912 | 28.83 | 10.54% |
| 8 | Control | 2.62 | 7.04 | 22,980 | 242.58 | 37.08% |
| 8 | Spaced | 1.62 | 5.55 | 18,404.5 | 160.38 | 26.82% |

Hold time starts when the claim lock function returns and ends at
commit. Compatible claims can overlap, so summed holds can exceed
240 s. The last column counts each instant only once and clips holds
to the window.

At eight workers, attempts that started with a visible queue and
reached the scheduler after it emptied accounted for 167.90 s of the
control's 242.58 s. Spacing retries reduced that part to 109.63 s.
At two workers, over 99% of empty attempts still had unleased work
at scheduler entry on both builds. The queue trace cannot say whether
capacity or another eligibility rule prevented a claim.

We separately checked small groups that arrived with no earlier
task awaiting a lease. At eight workers, queue p95 rose from
40.61 to 49.69 ms in the first pair and from 39.74 to 49.59 ms in
the second. There were 1,460 such tasks across both controls and
808 across both revisions. The change in group counts limits direct
comparison. At four workers, only 82 and 89 tasks met this condition.

## Scaling with a preloaded queue

We seeded 5,000 small imports before starting the workers. No tasks
expired and no replacements arrived during the drain. For the timed
rate we counted 2,500 completions from 40% through 90% of the drain,
with all slots registered and ready work continuously available.
Completion p95 here covers the first completion lock request through
commit. A worker waiting to commit still occupies a lease.

| Processes | Control tasks/s | Spaced tasks/s | Control whole drain/s | Spaced whole drain/s | Control completion p95, ms | Spaced completion p95, ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 43.91 | 44.75 | 45.03 | 46.11 | 3.32 | 3.27 |
| 2 | 107.96 | 107.65 | 107.39 | 107.41 | 5.03 | 5.06 |
| 4 | 174.38 | 175.41 | 168.81 | 170.81 | 9.02 | 9.26 |
| 8 | 187.84 | 187.46 | 177.79 | 178.86 | 46.09 | 45.80 |

Eight workers beat four in both passes on both builds. On the revised
build the whole drain improved by 4.7% while completion p95 nearly
quintupled. The wakeup change itself had little effect with a sustained
backlog. At one process, the control led 48.66 to 41.53 tasks/s in
the first pass and trailed 39.15 to 47.97 in the second.

## Where completion calls wait

At eight workers, the revised APIs made 12,698.5 tasks ready per live
window and workers finished 12,700.5. At four the figures were 15,945
and 15,937.5. The larger deployment spent longer acquiring the locks
needed to admit work and record completions. The time spent recording
a completion once the lock returned barely changed.

| Spaced retries during refill | Four processes | Eight processes |
| --- | ---: | ---: |
| Admission lock call p95, ms | 83.27 | 177.28 |
| Completion lock call p95, ms | 75.26 | 172.26 |
| Mean completion hold, ms | 4.02 | 3.97 |
| Mean successful claim hold, ms | 6.56 | 14.70 |
| Claim hold before scheduler entry, ms | 3.62 | 11.25 |
| Mean number of active leases | 4.57 | 7.93 |
| Lease to completion p95, ms | 113.58 | 212.01 |

We also timed periods when at least one completion lock call was in
progress. The rows below divide those periods by what the probe saw
at the same time. Each instant counts once, with priority from top to
bottom. The final row covers time outside any observed hold, including
work inside lock functions and commit flushes.

| Concurrent hold during a completion lock call | Four processes, s | Eight processes, s |
| --- | ---: | ---: |
| Receipt writer | 101.90 | 96.21 |
| Activation | 15.65 | 17.14 |
| Claim or empty poll | 18.10 | 32.03 |
| No visible hold | 10.50 | 9.19 |

These are overlaps. An ordinary claim can run alongside a settlement.
The trace cannot establish which transaction blocked another.
See the [writer lock order](task_receipt_writers.md#how-a-claim-can-pass-a-waiting-writer).

**The next measurement should separate the initial capacity lock
from the rest of the claim.** Almost all the increase in successful
claim hold time from four to eight workers came before scheduling.
That interval includes the [capacity gate, maintenance checks and
client round trips](../../crates/hubuum-storage-postgres/src/operations/task_execution.rs).
The existing scheduler counter measures a later acquisition. Time
the first acquisition on both builds before changing lock order or
lease handling.

## Measurement and verification

Each build ran twice per process count in each workload. The control
went first in pair A and second in pair B. Tables show means of
per-run results, including percentiles and distinct slots per group.
We pooled HTTP retries and accepted replacements before dividing.
The [aggregate data](task_poll_wakeups.json) record build, probe and
workload identifiers and individual runs. No slower valid run was
removed.

Each deployment had fresh PostgreSQL 18.7 and recovery stores. The
database used four CPUs and 4 GiB on a 14-CPU Docker VM. Hubuum
processes had two CPUs, 512 MiB and eight main pool connections each.
The live database allowed 160 connections with eight workers and 100
otherwise. These diagnostic measurements use container snapshots
and checkpoint sampling. They do not qualify for
[P6 acceptance](task_retention_measurement.md).

For live refill, two API processes served 32 clients. The seed had
10,000 dry-run imports of one collection each. Details expired after
30 seconds and receipts after 120 seconds. Clients submitted up to
1,000 replacements per batch. We counted completions by commit
during seconds 120–360. We followed tasks made ready in that window
through lease and success, and deadlines in that window through
deletion commit. Accepted replacements and retries include the final
batch even if it finished after second 360.

- All 381,138 live tasks passed the readiness, lease, fence, success,
  detail purge and receipt retirement checks. This includes 221,138
  replacements. All 80,000 preloaded tasks finished successfully.
- Two additional live deployments drained but failed the clock checks.
  In the eight-worker revision a nested admission lock ended 36 µs
  after the recorded commit. In the four-worker control an execution
  fence ended 11 µs after its commit. We retained the failures in
  `excluded_attempts` and reran those cases on fresh deployments.
  The 48,402 tasks in those two attempts are outside the totals above.

## Reproduction

Build the control at `8d983ac9` and the revision with the same release
flags. The host driver installs the SQL probe, so use the revised
driver, probe and offline reader for both images. Keep raw deployments
private. They include recovery stores, credentials and task traces.

Run one deployment at a time. Use fresh directories for each build,
count and repeat. For [live refill](task_scaling.md#start-with-the-shared-expiry-wave)
we ran eight, four, two and one process in that order. At each count
run the control, the revision twice and the control again.

```bash
cargo build --locked --release -p hubuum-scale-benchmark
docker build --build-arg CARGO_BUILD_JOBS=4 \
  --build-arg 'CARGO_BUILD_FLAGS=-F tls-rustls -F tls-openssl --locked --release' \
  --tag hubuum-server:task-785-polls .

image=hubuum-server:task-785-polls
out=target/polls-live-8
python3 -I -S tests/python/run.py integration task-retention \
  --worker-processes 8 --trace-retention-locks --image "$image" \
  --profile shared --container-snapshots --sample-checkpoint-sessions \
  --scale-binary target/release/hubuum-scale-benchmark \
  --refill-max-batch 1000 --timeout 3600 --steady-seconds 360 \
  --output-directory "$out"
python3 -I -S tests/python/run.py integration task-scaling \
  --retention-run "$out/run-1" --output-directory "$out-analysis"
```

For the [preloaded queue](task_scaling.md#scale-worker-processes-with-a-backlog),
run the control first at eight, four, two and one process. Then
reverse both the process order and the image order.

```bash
python3 -I -S tests/python/run.py integration task-scaling \
  --image "$image" --worker-processes 8 --slots 2 --seed 5000 \
  --workload small --runs 1 --output-directory target/polls-drain-8
```
