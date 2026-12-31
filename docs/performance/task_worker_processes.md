# Scaling worker processes

For [issue #785](https://github.com/hubuum/hubuum/issues/785), we
measured how fast one, two, four and eight worker processes finish work
when clients have already filled the queue.

**Eight processes helped when the imports were large and PostgreSQL had
enough CPU.** Moving from four processes to eight raised throughput 65%
with an eight-CPU database quota. With a four-CPU quota PostgreSQL was
throttled in every sampled period at eight processes. For small imports,
four processes already kept the exclusive retention lock busy 93% of
the time. Eight finished essentially the same number of tasks per second.

For this workload, start with four processes at two slots each. If
the goal is throughput on small tasks alone, a single eight-slot process
was fastest here. Multiple processes also provide redundancy. For larger
imports, check database CPU and throttling before adding processes.
These are local measurements on one host. They do not establish a
production capacity target.

Across the 54 accepted queue drains, all 129,600 tasks succeeded.
Clients verified 12,960 duplicates and 12,960 key conflicts. No initial
submission needed a retry after HTTP 503. The separate refill comparison
also drained, but the revised build retired 2,017 more receipts than it
created during seconds 120–360.

## Small imports

Each task planned one collection. Each row compares two fresh deployments
per build, one in ascending process order and one in descending order.
Means weight each deployment equally. The [aggregate evidence](task_worker_processes.json)
includes individual rates, process contributions, resource and workload
checks, lock timings and the separate large-import and refill experiments.

| Processes | Ordinary slots | Control tasks/s | Revised tasks/s | Change | Revised whole drain/s |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 39.96 | 38.24 | −4.3% | 38.39 |
| 2 | 3 | 94.27 | 97.53 | +3.5% | 97.68 |
| 4 | 7 | 111.32 | 118.33 | +6.3% | 115.31 |
| 8 | 15 | 105.63 | 118.38 | +12.1% | 109.79 |

Each worker process in this comparison runs two execution slots. The scheduler reserves
one slot across the deployment for [internal work](../task_scheduling.md#worker-availability-and-reservations).
A second process therefore triples the available slots for these imports.
The gain between the first two rows cannot be extrapolated to larger
pools. Eight processes also took longer to start. Counting from the
first poll through the last completion makes four faster than eight.

### Where the time went

| Processes | Exclusive hold | Claim call p95, ms | Completion call p95, ms | Mean active leases | Mean lease, ms |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 26.3% | 0.07 | 0.06 | 0.77 | 20.2 |
| 2 | 73.1% | 4.72 | 4.07 | 2.27 | 23.2 |
| 4 | 93.4% | 27.19 | 24.83 | 4.79 | 40.5 |
| 8 | 93.3% | 72.28 | 69.40 | 8.91 | 75.3 |

The two p95 columns average the per-run 95th percentiles of the initial
retention lock calls. At eight processes every worker finished 242–255
of the 2,000 measured tasks. This rules out one worker taking all the
work. From four to eight processes, mean time from claim commit to the
start of the completion lock call rose only from 20.7 to 21.5 ms. Mean
lease time grew by 34.9 ms. Most of that extra time went into the call
to acquire and read the lock before recording completion.

At eight processes, mean exclusive hold time fell from 3.94 to 3.62 ms
per successful claim and from 4.28 to 4.08 ms per completion. Other
transactions outside claims, empty polls and completions took 2.2%
of the interval, down from 7.2%. The scheduler selection itself averaged
0.71 ms on both builds. With one process, claim and completion holds
also fell, but the time between claim and the completion lock call
increased from 15.5 to 16.7 ms. The one-process slowdown remains
unexplained. Each point has only two observations.

## Processes and slots

`HUBUUM_TASK_WORKERS` controls the slots **inside one worker process**.
With one configured slot, ordinary and internal work share it. With
two slots, the reservation leaves one ordinary slot. The deployment
execution ceiling stayed at 64 throughout. Each cell averages two runs
of the revised build.

| Slots per process | Ordinary slots in one process | One process, tasks/s | Processes for eight total slots | Eight total slots, tasks/s |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 40.33 | 8 | 113.59 |
| 2 | 1 | 38.24 | 4 | 118.33 |
| 4 | 3 | 104.37 | 2 | 118.50 |
| 8 | 7 | 124.93 | 1 | 124.93 |

At a fixed eight slots, all four arrangements support seven ordinary
tasks. Across the two runs, two processes varied from 114.85 to 122.14
tasks/s. That spread is larger than the difference between the two-
and four-process means. The clearest difference was at the extremes.
One process averaged 10% more throughput than eight. The mean combined
claim and completion hold was 7.34 ms with one process and 7.93 ms with
eight. Each additional process also runs its own maintenance loop.

## Large imports and database CPU

The `large` workload plans 128 collections per task, each with a 512-byte
description. With the original four-CPU database quota, one, two, four
and eight processes averaged 3.76, 7.42, 13.43 and 12.38 tasks/s. At
eight processes, 14.70 of 15 ordinary slots were occupied on average.
Exclusive retention holds covered only 33.4% of the interval. Mean time
from a committed claim to the completion lock call grew from 501 ms
at four processes to 1,155 ms at eight.

We repeated all four process counts with CPU sampling. A separate
four-CPU control accounts for the additional sampler. The database
quota was the only resource setting changed. Each worker
still had two slots. The CPU columns show mean use and the number of
throttled scheduling periods over all sampled periods in both runs.

| Database CPU quota | Processes | First tasks/s | Second tasks/s | Mean tasks/s | CPUs used | Throttled periods |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | 1 | 3.66 | 3.88 | 3.77 | 0.66 | 0/1,063 |
| 4 | 2 | 7.05 | 6.93 | 6.99 | 2.17 | 0/572 |
| 4 | 4 | 13.40 | 13.47 | 13.44 | 3.89 | 169/296 |
| 4 | 8 | 12.85 | 13.01 | 12.93 | 4.00 | 310/310 |
| 8 | 1 | 3.87 | 3.90 | 3.89 | 0.67 | 0/1,029 |
| 8 | 2 | 9.48 | 7.58 | 8.53 | 1.98 | 0/474 |
| 8 | 4 | 14.72 | 13.53 | 14.13 | 3.94 | 0/284 |
| 8 | 8 | 22.41 | 24.16 | 23.29 | 6.12 | 0/174 |

At eight processes, raising the database quota increased the mean rate
by 80%. At the higher quota, going from four processes to eight increased
the rate by 65%. The PostgreSQL cgroup sampler read CPU counters every
200 ms, using the sample closest to each edge of the measured interval.
The recorded offsets show the alignment error. A throttled period counts
once, regardless of the time spent throttled.

For the small imports, eight processes averaged 116.31 tasks/s at
**both** quotas in the sampled comparison. PostgreSQL used 2.41 and
2.39 CPUs respectively and showed no throttling in any of the 686
periods. Extra database CPU did not move this limit.

## Recovery query

The following isolated timings use narrow synthetic terminal rows on
native PostgreSQL 18.7. Both functions ran in the same transaction with
alternating order, two warmups and seven measured executions per case.
The limit was 100. All selected IDs had to match the expected order.
These medians cover finding candidates only. Sizing, locking and writing
receipts are separate work.

| Terminal rows | Pending | Selected | Control, ms | Revised, ms |
| ---: | ---: | ---: | ---: | ---: |
| 1,000 | 0 | 0 | 2.842 | 0.064 |
| 4,000 | 0 | 0 | 11.500 | 0.059 |
| 10,000 | 0 | 0 | 28.218 | 0.059 |
| 10,000 | 5 | 5 | 28.754 | 3.455 |
| 10,000 | 120 | 100 | 28.654 | 3.452 |

The empty lookup benefited most from the existing partial index on
receipts that may still execute. With pending receipts, the cost still
rose with the size of the terminal history. The workload comparison
combines all the changes below and cannot assign the throughput gain
to this query alone.

## Shared refill and cleanup

The drain tests isolate workers. We also ran one fresh pair with the
[shared expiry workload](task_scaling.md#start-with-the-shared-expiry-wave).
It uses two APIs, two worker processes with two slots each, a four-CPU
database quota, 32 clients and 10,000 initial protected imports. Details
expire after 30 seconds and receipts after 120. Each replacement batch
can contain up to 1,000 tasks.

| Measurement | Control | Revised |
| --- | ---: | ---: |
| Initial submissions, seconds | 68.37 | 68.41 |
| Completions/s, seconds 120–360 | 52.20 | 54.50 |
| Fresh receipt commits, seconds 120–360 | 14,052 | 14,294 |
| Receipt retirements, seconds 120–360 | 15,935 | 16,311 |
| Retirements above fresh commits | 1,883 | 2,017 |
| Accepted replacements including last batch | 14,107 | 15,216 |
| Last batch registered after cutoff, seconds | 1.58 | 18.74 |
| HTTP 503s per 1,000 replacements | 31.83 | 31.74 |
| Replacement submission p95, ms | 1,291 | 1,258 |

Both deployments finished all work. Across the pair, all 49,323 tasks
succeeded, lost their details and had their receipts retired. The last
batch ended much later on the revised build, so the total replacements
overstate the improvement in the fixed interval. The database observed
242 more fresh commits and 376 more retirements. Refill still lost
ground. One pair cannot establish a sustained increase.

During seconds 120–360, the mean claim hold fell from 4.05 to 3.74 ms
and the mean completion hold fell from 4.49 to 4.28 ms. A fresh admission
held the lock for 4.29 and 4.32 ms respectively. The p95 activation lock
call fell from 25.66 to 23.91 ms. Cumulative API checkpoint capture time
fell from 42.68 to 38.53 seconds across 689 and 667 captures. Publication
used 43.22 and 41.71 seconds. Worker sweeps held the checkpoint repository
for 61.95 and 69.39 seconds. These phases share time with database work.
The pair cannot isolate the effect of sharing the checkpoint receipt vector.

## Next measurements

For small tasks, focus on how long claims and completions exclude each
other. They account for about 7.7 ms per task at eight processes. A useful
next experiment would separate an ordinary lease from operations that can
change receipts, such as stopping a waiting archive task. Check recovery,
maintenance, cancellation and lease fencing under contention before
changing lock scope. Use the four- and eight-process rates and the
fixed-duration refill deficit to judge the change.

For larger imports, monitor PostgreSQL CPU usage and throttling alongside
the time between claim and completion. The larger quota helped only where
the database had exhausted the original quota. It increased the amount
of work eight processes could finish without changing the scheduler.

## How the measurements work

The control at `68b26a2b` includes the
[four-query admission change](task_admission_insert.md). The revised
image also includes the worker and checkpoint changes below. Each point
starts with a new PostgreSQL 18.7 database, one API and a separate
container for each worker process. By default, PostgreSQL has a four-CPU quota and
4 GiB of memory. Each application container has a two-CPU quota, 512 MiB
of memory and eight database connections. All containers share one
14-CPU Docker VM with about 24 GiB of memory. The quotas are ceilings. Adding
processes does not add host CPUs or database capacity.

The [driver](../../tests/python/integration/task_scaling.py) finishes
all HTTP submissions and protected activations before starting workers.
It uses 32 clients and 32 principals, a 250 ms worker poll interval,
1,800 seconds of detail retention and 3,600 seconds of receipt retention.
No detail or receipt expires during a drain. Idle polls, lease recovery
and checkpoint sweeps remain enabled. Each worker owns its own pool and
runs its own maintenance loop.

The [trace reader](../../tests/python/support/task_scaling.py) counts
commits from the 40th percentile of successful completion times up to,
but excluding, the 90th. This gives 2,000 completions for small imports
and 200 for large ones. It also reports the whole drain from the first
scheduler call through the last successful commit. We check that all
slots registered by the start of the measured interval, work stayed
queued and each process completed tasks. We map a lease to the worker's
connection address and keep only a process number. Every seeded task
must have one preparation, activation, successful selection, lease,
execution fence and successful completion.

The [SQL probe](../../crates/hubuum-storage-postgres/src/scale_benchmark/task_scaling.sql)
times the function that takes the deletion and retention locks and reads
the authority. A long call includes the wait and the read. Hold time runs
from the function's return through transaction commit. Occupancy clips
those holds to the interval. A lease includes time spent waiting to finish
the task. Neither measure is CPU utilization. Checkpoint sweep timings
refer to the separate repository lock and can overlap database holds.

### Excluded measurements

A 2,400-task pilot exposed how much work a pool can finish during
startup. We chose the larger seed and the 40–90% interval before the
comparison. One revised pass was repeated in full because the last
registration came after 1,671 of 4,000 completions. Two further
eight-process quota checks were repeated after 2,032 and 2,045
completions had already committed by registration. The whole-drain
means therefore also exclude those late starts.

One four-process trace had a fence timestamp 84 µs before the lease
timestamp in the same transaction. All 4,000 tasks finished, but that
trace failed the ordering check. We repeated the point on a fresh
database and kept the original timing checks. The valid points include
that replacement. These diagnostic runs do not replace release acceptance
measurements.

## Changes under test

- A [standard claim](../../crates/hubuum-storage-postgres/src/operations/task_execution.rs)
  now makes six database calls instead of eight. One statement checks
  maintenance, takes capacity only if execution is allowed and reads
  the clock after the wait. The archive lookup still gets a fresh
  snapshot. The scheduler, event, lease and execution fence still commit
  together.
- [Completion](../../crates/hubuum-storage-postgres/src/operations/task_retention.rs)
  reads the retention header, task identity and receipt together after
  locking the task. Recovery reads a fresh revision for each successive
  settlement. The regression test caps a protected import completion
  at eleven queries, down from thirteen.
- [Recovery](../../crates/hubuum-storage-postgres/migrations/2026-12-29-000001_workload_lifecycle/up.sql)
  finds pending terminal tasks by joining receipts once. It matches both
  identity and generation and keeps the finish-time ordering, ID tie
  break, row limit, byte budget and locked-row handling. Empty selections
  skip the size and class lookups.
- The [checkpoint state](../../crates/hubuum-storage-core/src/task_retention/authority.rs)
  shares the immutable receipt vector when cloned. Changing a shared
  vector first makes a private copy. The serialized format is unchanged.

The recovery function replaces one in the unreleased Project 3 migration.
**Rebuild databases created by earlier Project 3 development builds.**
A database on the previous release uses the normal Project 3 offline
migration. No new worker setting or checkpoint conversion is needed.

## Reproduce the measurements

Use the [scaling prerequisites](task_scaling.md#start-with-the-shared-expiry-wave)
and the local worker kit. Apply `control.patch` and `candidate.patch`
to separate exports of `c50ba6d1`. Each contains the admission change.
Build both release images with both TLS features. Use the revised
driver and the same benchmark binary for every point. Keep raw traces
and credentials private. Finish builds and other workloads before timing.

The kit's `drains.sh` runs the control in ascending process order,
the revised image in descending then ascending order and the control
in descending order. It also runs the slot and fixed-capacity checks and both
large import passes. For just the revised process measurements, run the
following from the revised source tree.

```bash
set -euo pipefail
umask 077
cargo build --release --locked -p hubuum-scale-benchmark
for workload in small large
do
  python3 -I -S tests/python/run.py integration task-scaling \
    --image hubuum-server:task-785-workers --worker-processes 1 2 4 8 \
    --slots 2 --workload "$workload" --runs 2 \
    --output-directory "target/workers-$workload"
done
```

Use `--worker-processes 1 --slots 1 2 4 8` for a slot comparison.
If startup overlaps the measured interval, increase the seed for all
points in that comparison. The kit also includes `selector.py` for
the disposable query fixture, `database.py` for the quota comparison
and `run.sh` for the shared refill check.
`results.py` replays the raw drain traces and checks the image IDs,
workload hashes, capacity policy, resource limits and shared summaries.
