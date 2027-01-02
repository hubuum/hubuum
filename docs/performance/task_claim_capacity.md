# Capacity at the start of a claim

**Four Hubuum processes remained the best starting point for small
imports.** With four processes, the shorter claim lifted throughput
from 177.30 to 181.24 tasks/s on a full queue. During live refill
the mean fell from 62.98 to 61.72 tasks/s. Each build won two of
the four live pairs.

At eight processes the mean time to acquire capacity fell 78% with
a full queue. Workers then waited longer to commit completions.
Throughput barely changed. With live refill the same eight processes
finished 2.4% more tasks but still ran out of ready work 58.5% of
the time.

See the [deployment guidance](../distributed_deployment.md#sizing-hubuum-task-workers)
and [measurements for every run](task_claim_capacity.json).
The control is `ec9a6e8f`. Both builds [space out retries](task_poll_wakeups.md)
after a worker wakes on a notification and finds no work.

## Decision

Keep the shorter claim. It reduced time holding capacity outside
the scheduler in every live pair and improved end-to-end latency
with a full queue at four and eight workers. It preserves the fresh
maintenance check, recovery guard and execution fence. The mixed
four-worker refill results and the increase in completion latency
at eight rule out a general throughput claim. Keep four processes
as the starting point for this workload.

## Where the lock time went

A worker locks the singleton task policy row before scheduling.
The scheduler calls the same function again. At eight processes in
the live control, the existing counter reported 0.044 ms on average.
The first call actually took 9.896 ms. Only the first acquisition
can queue behind a peer in this transaction.

The [disposable probe](../../crates/hubuum-storage-postgres/src/scale_benchmark/task_scaling.sql)
now captures the first call's entry and return times in a
transaction-local setting. It reads them before invoking the scheduler
and saves them on the selection mark. Nested calls cannot replace those
times. The probe adds no extra row under the lock. Production servers
do not install it.

The table shows successful live claims, in milliseconds. The first
call includes PostgreSQL function work as well as waiting. The observed
hold starts at its return and ends at the commit timestamp. It includes
both the scheduler and the work around it. The commit flush can keep
the row locked longer.

| Processes | Build | First call mean | First call p95 | Hold mean | In scheduler | Rest of hold | Empty poll hold |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Control | 0.016 | 0.02 | 2.909 | 0.623 | 2.286 | 1.290 |
| 1 | Shorter | 0.015 | 0.02 | 2.692 | 0.622 | 2.070 | 1.114 |
| 2 | Control | 0.218 | 1.33 | 3.439 | 0.727 | 2.712 | 1.481 |
| 2 | Shorter | 0.153 | 0.65 | 3.070 | 0.721 | 2.349 | 1.261 |
| 4 | Control | 2.778 | 16.05 | 4.364 | 1.154 | 3.211 | 1.781 |
| 4 | Shorter | 2.743 | 15.67 | 4.208 | 1.423 | 2.785 | 1.698 |
| 8 | Control | 9.896 | 44.04 | 4.443 | 1.087 | 3.356 | 1.947 |
| 8 | Shorter | 8.785 | 39.22 | 3.893 | 1.029 | 2.864 | 1.747 |

The time outside the scheduler fell in all ten live pairs. At eight
workers, the interval from the first call's return to scheduler entry
fell from 1.056 to 0.787 ms. Each successful claim held capacity for
0.55 ms less overall. Empty polls also released it sooner.

## Live refill

Two API processes accepted replacements while workers drained tasks
and removed expired receipts. Rates count successful commits during
seconds 120–360. Queue p95 measures the wait from a task becoming
ready until its lease commits. Completion p95 in this table covers the
initial completion lock call, excluding the work after it returns.

| Processes | Control tasks/s | Shorter tasks/s | Change | Control queue p95, s | Shorter queue p95, s | Control completion lock p95, ms | Shorter completion lock p95, ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 31.80 | 32.69 | +2.8% | 200.595 | 192.774 | 39.18 | 37.33 |
| 2 | 59.00 | 60.03 | +1.8% | 41.057 | 44.020 | 53.04 | 51.74 |
| 4 | 62.98 | 61.72 | −2.0% | 0.679 | 1.019 | 86.50 | 92.66 |
| 8 | 52.76 | 54.05 | +2.4% | 0.095 | 0.090 | 170.06 | 156.26 |

With one process, over half the completions in the timed window still
came from the initial queue. At two, the revised APIs made 16,621
tasks ready while workers finished 14,408 on average. At eight those
figures were 12,963 and 12,972. Reducing claim overhead alone cannot
keep eight workers busy at that admission rate.

The client columns below include the last refill batch even when it
ended after second 360. Receipt lag follows expiry deadlines in the
timed window through deletion commit. The deficit counts retirements
minus new preparations committed in that window.

| Processes | Build | Accepted per run | HTTP 503s per 1,000 accepted | Submit p95, ms | Receipt lag p95, s | Deficit |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Control | 9,110.5 | 0.00 | 668.5 | 1.32 | 4.5 |
| 1 | Shorter | 9,364 | 0.00 | 685 | 1.32 | 44 |
| 2 | Control | 16,569 | 12.55 | 1,028 | 5.74 | 607.5 |
| 2 | Shorter | 16,971 | 10.64 | 990.5 | 6.99 | 560.5 |
| 4 | Control | 15,658.5 | 11.73 | 1,049.25 | 6.09 | 2,218.5 |
| 4 | Shorter | 15,060.5 | 17.18 | 1,093.75 | 8.93 | 2,517.25 |
| 8 | Control | 13,653 | 11.76 | 1,124 | 4.29 | 3,127 |
| 8 | Shorter | 13,714 | 4.81 | 1,042.5 | 3.28 | 2,862.5 |

At eight processes the retry rate improved in the first pair and
worsened in the second. At four, one revised run contributed 451 of
the 1,035 HTTP 503s. The pooled rates do not predict how individual
deployments will behave.

## Why the four-worker results varied

The first two live pairs averaged 64.68 tasks/s on the control and
58.62 with shorter claims. We repeated the comparison in both orders.
The revision won both repeats. We kept every valid run.

| Pair | First build | Control tasks/s | Shorter tasks/s | Control large selections | Shorter large selections | Control selection p95, ms | Shorter selection p95, ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| A | Control | 63.46 | 61.67 | 2,270 | 2,531 | 8.91 | 12.11 |
| B | Shorter | 65.90 | 55.58 | 0 | 2,465 | 0.95 | 8.97 |
| C | Shorter | 65.08 | 66.59 | 3,530 | 0 | 2.47 | 0.95 |
| D | Control | 57.48 | 63.05 | 0 | 0 | 1.07 | 1.03 |

A large selection returns more than 1,024 table or index entries while
the scheduler searches for a task. Entries can include repeated visits.
Across the four revised runs, 4,996 of 59,263 successful selections
crossed that threshold. They took 36.90 of 82.64 seconds inside the
scheduler. The largest returned 440,469 entries. No successful selection
in any timed preloaded run exceeded 74.

We also intersected each first capacity call with the phases of the
worker holding the policy row. Large selections, including unsuccessful
ones, overlapped 19.5% of cumulative call time on the revised build
and 9.4% on the control at four workers. This counts concurrent waiters
separately. These observations cannot identify the query plan. Pair D
also shows that refill can slow down without a large selection.

The [follow-up](task_scheduler_refill.md) captures plans for the oldest
task lookup, the per-principal search and the nested visibility check.
It extends the [queue selection tests](task_queue_selection.md) by
warming the scheduler on a nearly empty queue before refill.

## Preloaded queue

One API process admitted 5,000 small imports before the workers
started. No replacements or expiry competed with claims. All
workers had registered before the timed window, which covered
2,500 completions from 40% to 90% of the drain. The queue stayed
nonempty throughout that window.

| Processes | Build | Timed tasks/s | Whole drain/s | First capacity call mean, ms | Claim p95, ms | Completion p95, ms | Claim through success p95, ms |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Control | 48.31 | 48.11 | 0.013 | 3.14 | 3.20 | 21.91 |
| 1 | Shorter | 48.44 | 48.19 | 0.013 | 2.99 | 3.19 | 21.87 |
| 2 | Control | 109.70 | 109.10 | 0.097 | 4.03 | 5.10 | 28.47 |
| 2 | Shorter | 110.69 | 110.23 | 0.069 | 3.73 | 5.35 | 29.35 |
| 4 | Control | 177.30 | 172.60 | 0.510 | 6.59 | 9.56 | 42.09 |
| 4 | Shorter | 181.24 | 176.90 | 0.217 | 5.17 | 8.93 | 39.86 |
| 8 | Control | 187.72 | 178.02 | 4.846 | 21.65 | 45.11 | 94.92 |
| 8 | Shorter | 187.96 | 178.28 | 1.046 | 12.10 | 51.07 | 90.49 |

Claim and completion times here cover the first lock request through
the corresponding commit. The last column follows each completed task
from its own claim request through terminal commit. Percentiles of
separate phases do not add up to that percentile.

At eight processes, claim p95 fell 44% and completion p95 rose 13%.
The end-to-end p95 fell 4.7%. The extra four processes improved
revised throughput by 3.7% on a continuously full queue and just 0.8%
over a whole drain. Inspect completion contention alongside the initial
capacity wait when deciding whether to add workers.

## What changed in a claim

The [PostgreSQL adapter](../../crates/hubuum-storage-postgres/src/operations/task_execution.rs)
keeps the transaction and lock order. The successful ordinary path now
uses four database requests, down from six. An idle poll uses three,
down from four.

1. Acquire the retention guard that fences a lease against recovery.
2. Check the maintenance and deletion gate, acquire capacity and sample
   the database clock.
3. Use a fresh statement snapshot after the capacity wait. Recheck
   maintenance and look for a due archive wait before invoking the
   scheduler. A materialized candidate ensures that the scheduler runs
   once on a permitted poll, including registration on an empty queue.
   The same statement leases the selected task.
4. Insert the validation event. Its `RETURNING` clause records the
   execution fence with the lease token. Read and validate both the
   event and the fence before committing.

A due archive wait may change a receipt. The worker leaves the first
transaction without scheduling and starts a new one under the full
coordinator. History workers still use that coordinator from the start.
The [claim tests](../../crates/hubuum-storage-postgres/tests/task_retention.rs)
cover maintenance beginning during the capacity wait, idle registration,
the query budget and rollback of the lease, scheduler turn, event and
fence. The [archive test](../../crates/hubuum-storage-postgres/tests/task_waiting.rs)
checks the stronger recovery path. No migration or client change is needed.

## Verification and reproduction

The [aggregate results](task_claim_capacity.json) cover 20 live
deployments and 16 preloaded queues. All 481,639 live tasks passed
readiness, lease, fence, success, detail purge and receipt retirement
checks, including 281,639 replacements. All 80,000 preloaded tasks
completed. The counts exclude two additional deployments that drained
successfully but failed clock validation.

- A revised four-worker run with 26,910 tasks recorded a fence start
  762 µs before the lease trigger and a terminal trigger 975 µs after
  its commit.
- A revised eight-worker run with 23,851 tasks recorded a claim lock
  call ending 134 µs before its start.

We reran both cases on fresh deployments and kept the failures in
`excluded_attempts`. We averaged per-run measurements including p95s.
HTTP rates pool retries and replacements. The overlap percentages pool
microseconds across runs.

Each deployment used PostgreSQL 18.7 with four CPUs and 4 GiB on a
14-CPU Docker VM. Each Hubuum process had two CPUs, 512 MiB and eight
main pool connections. Each worker advertised two slots. One slot
across the deployment was reserved for internal work. The database
allowed 160 connections in the eight-worker live runs and 100 in
the smaller live runs. These are diagnostic container measurements
outside [P6 acceptance](task_retention_measurement.md).

Build the control and revision with the same release flags. Use a
single native scale binary and the revised
[probe and offline reader](task_scaling.md#start-with-the-shared-expiry-wave)
for both images. Keep raw deployments private. They contain credentials,
task traces and recovery stores.

The live profile seeds 10,000 one-collection dry-run imports. It uses
32 clients and refill batches of up to 1,000, with 30-second detail
and 120-second receipt lifetimes. Use fresh output directories for
each run. The example shows the revised eight-worker deployment.

```bash
cargo build --locked --release -p hubuum-scale-benchmark
docker build --build-arg CARGO_BUILD_JOBS=4 \
  --build-arg 'CARGO_BUILD_FLAGS=-F tls-rustls -F tls-openssl --locked --release' \
  --tag hubuum-server:task-785-capacity .

image=hubuum-server:task-785-capacity
out=target/capacity-live-8
python3 -I -S tests/python/run.py integration task-retention \
  --worker-processes 8 --trace-retention-locks --image "$image" \
  --profile shared --container-snapshots --sample-checkpoint-sessions \
  --scale-binary target/release/hubuum-scale-benchmark \
  --refill-max-batch 1000 --timeout 3600 --steady-seconds 360 \
  --output-directory "$out"
python3 -I -S tests/python/run.py integration task-scaling \
  --retention-run "$out/run-1" --output-directory "$out-analysis"
```

Run the control first in pair A and the revision first in pair B.
We interleaved the eight- and four-process deployments, then tested
two and one process. We repeated four processes in both orders.
For the [preloaded queue](task_scaling.md#scale-worker-processes-with-a-backlog),
run eight, four, two and one process with the control first, then
reverse both build and process order.

```bash
python3 -I -S tests/python/run.py integration task-scaling \
  --image "$image" --worker-processes 8 --slots 2 --seed 5000 \
  --workload small --runs 1 --output-directory target/capacity-drain-8
```
