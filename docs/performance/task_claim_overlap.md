# Concurrent claims and completions

With four Hubuum worker processes, letting claims run alongside import
completions raised throughput from **112.6 to 168.9 tasks/s**. With
eight processes it rose from **110.9 to 173.2 tasks/s**. PostgreSQL
had the same four-CPU limit throughout. The two builds ran on the same
host with two slots per process.

**Four processes were the better choice for this small-import queue.**
On the revised build, doubling from four to eight processes gave 2.5%
more throughput once all workers had registered. The whole queue drained
slightly faster with four. The p95 time to commit a completion rose from
15.5 to 104.5 ms with eight.

## Throughput with a backlog

Each cell is the equally weighted mean of two deployments. The scheduler
reserves one slot for internal work when multiple slots are available.
There was only one ordinary slot at one process, so a second import could
never overlap the first. The single-process difference was smaller than
the variation between control runs.

| Processes | Ordinary slots | Control tasks/s | Revised tasks/s | Change | Control whole drain/s | Revised whole drain/s |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 41.8 | 41.2 | −1.5% | 41.5 | 41.3 |
| 2 | 3 | 98.4 | 101.8 | +3.5% | 98.0 | 102.1 |
| 4 | 7 | 112.6 | 168.9 | +50.0% | 111.6 | 164.0 |
| 8 | 15 | 110.9 | 173.2 | +56.2% | 107.1 | 161.8 |

At four processes the revised runs reached 170.15 and 167.60 tasks/s.
At eight they reached 172.53 and 173.80. Each of the eight workers
completed between 299 and 329 of the 2,500 timed imports per run.

## Where the time went

The p95 columns cover the first retention lock request through the database
commit, including lock waits. These are means of the two run percentiles.
They exclude the work the task performs between claiming and finishing.
The overlap column counts wall time from successful scheduler entry to
claim commit that coincides with a completion holding its lock. It excludes
the initial capacity wait. The control had zero overlap at every process
count. See the [probe definitions](task_scaling.md#start-with-the-shared-expiry-wave).

| Processes | Revised overlap | Control claim p95, ms | Revised claim p95, ms | Control completion p95, ms | Revised completion p95, ms |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0.0% | 3.61 | 3.51 | 4.01 | 4.10 |
| 2 | 6.6% | 7.47 | 4.50 | 7.39 | 7.01 |
| 4 | 35.3% | 32.24 | 5.98 | 30.11 | 15.51 |
| 8 | 47.4% | 92.77 | 7.37 | 89.18 | 104.45 |

The improvement came from less waiting. At eight processes the mean
claim lock call fell from 56.91 to 0.37 ms. The scheduler itself took
0.84 ms on average, up from 0.72 ms. The mean time to commit a completion
fell from 57.07 to 50.06 ms even as its p95 rose.

Completions still serialize with each other. At four processes, the
revised completion lock call averaged 3.23 ms, followed by a 4.60 ms hold.
At eight, it averaged 45.02 ms followed by a 5.03 ms hold. The p95 lock
call alone reached 99.33 ms. Serialized writers occupied 89% of the
interval. Active leases rose from 5.63 to 13.58 on average. A lease
includes time waiting to finish, which explains why the higher lease
count did not translate into similar throughput growth.

## Eight slots across different numbers of processes

Keeping eight total slots leaves seven for ordinary work in every row.
We reused the revised four-process runs and added two fresh deployments
for each other configuration. All 110,000 tasks across the 22 accepted
drains succeeded. Clients also checked duplicate handling and conflicting
submissions 11,000 times each during seeding.

| Processes | Slots per process | Tasks/s | Whole drain/s | Claim p95, ms | Completion p95, ms |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 8 | 137.0 | 136.2 | 10.95 | 26.98 |
| 2 | 4 | 169.3 | 167.7 | 6.35 | 15.69 |
| 4 | 2 | 168.9 | 164.0 | 5.98 | 15.51 |
| 8 | 1 | 160.2 | 150.2 | 6.51 | 16.36 |

Two four-slot processes and four two-slot processes gave similar rates
and completion times. Two processes use fewer pools, while four leave
more workers available if one exits. Each container has its own two-CPU
limit and eight connections. Keeping slot count fixed does not keep the
application CPU and connection budgets fixed.

If eight processes are desirable for availability, one slot each traded
7.5% of the peak rate for an 84% drop in completion p95 compared with
two slots each. Check the actual task mix. The [larger imports](task_worker_processes.md#large-imports-and-database-cpu)
in the previous experiment needed more database CPU to benefit from
additional workers.

## Refill while cleanup runs

The [shared workload](task_scaling.md#start-with-the-shared-expiry-wave)
starts with 10,000 protected imports, two APIs, two worker processes with
two slots each, 32 clients and a four-CPU database. Details expire after
30 seconds and receipts after 120. Each refill batch can replace up to
1,000 tasks. The first five rows below use PostgreSQL commit timestamps
during seconds 120–360. The last three cover the full refill, including
the last batch.

| Measurement | Control | Revised |
| --- | ---: | ---: |
| Completions/s | 52.61 | 53.80 |
| Fresh receipt commits | 13,367 | 14,184 |
| Activations | 13,352 | 14,154 |
| Receipt retirements | 15,708 | 16,248 |
| Retirements above fresh commits | 2,341 | 2,064 |
| Accepted replacements | 14,240 | 14,300 |
| HTTP 503s per 1,000 replacements | 36.31 | 27.06 |
| Replacement submission p95, ms | 1,355 | 1,287 |

The revised build created 817 more receipts and retired 540 more during
the fixed window. The deficit narrowed by 277. The last batch registered
15.69 seconds after the cutoff on the control and 1.80 seconds after it
on the revised build. Comparing only total replacements hides that
difference. All 48,540 tasks in this pair succeeded and passed detail
removal and receipt retirement checks.

Claims and completions overlapped for 6.0% of the revised window. Worker
sweeps held the checkpoint repository for 58.21 seconds, down from 73.13.
API checkpoint capture rose from 36.10 to 42.41 seconds and publication
rose from 41.13 to 51.85 seconds. The activation lock call p95 fell
from 25.07 to 15.60 ms. One pair is insufficient to establish a sustained
refill rate. These local container snapshots lack host-level measurements
and leave `measurement_valid` false for P6 qualification.

We excluded one additional revised run because a lease timestamp preceded
the end of its scheduler call by 214 µs in the same transaction. All
25,886 tasks succeeded and passed cleanup. We kept the original ordering
checks, repeated the deployment on a fresh database and used only the
complete trace in the comparison.

## Next measurements

For a preloaded queue, shorten the time spent settling an import while
holding the writer lock. At eight processes, 3.25 ms of the mean 5.03 ms
hold elapsed through the terminal update and 1.79 ms followed it. Separate the
cost of the live lease and execution checks, the task update, the event
and the receipt write. Keep the atomic outcome and measure completion
p95 alongside throughput. For live refill, measure checkpoint capture
and publication under concurrent cleanup. Faster claims alone left
the first expiry wave underfilled.

## Worker startup

In the first experiment the driver waited for one process to pass
readiness before launching the next. In two attempts with eight revised
workers, 3,220 and 2,169 tasks had already finished at full registration.
Both missed the 2,000-task cutoff. We discarded the sequential comparison
and a pilot with simultaneous starts, then repeated both builds with the
same parallel launch procedure. The timing and registration checks stayed
the same.

All containers still run the normal startup checks. If the checkpoint
repository is busy, the driver retries that specific startup refusal
within its existing 30-second budget. The worker drain records attempts
in `registration.json`. Even with parallel launch, the eight-process
control took 8.0 and 14.2 seconds from first poll to confirmed registration
and the revised build took 8.1 and 8.2 seconds. In a short queue, include
startup when deciding how many processes to launch.

## What a claim can do

The [PostgreSQL adapter](../../crates/hubuum-storage-postgres/src/operations/task_execution.rs)
takes a shared lock on deletion authority before it touches the retention
control row. The [migration](../../crates/hubuum-storage-postgres/migrations/2026-12-29-000001_workload_lifecycle/up.sql)
uses two compatible modes on that row.

- An ordinary claim takes `FOR KEY SHARE`. It discards the retention
  revision after decoding the header. It still takes the capacity lock,
  checks maintenance again after that wait and runs one scheduler turn.
  The lease, task event, worker binding and execution fence commit together.
- An import completion takes `FOR NO KEY UPDATE`. The receipt function
  uses the same mode when it rechecks the revision. An import has no
  output artifact to publish. Its terminal transition releases its own
  capacity, so a concurrent scheduler can at worst see that slot as
  occupied until the completion commits.

Receipt writers still take turns. Exact activation holds `FOR SHARE`,
so it waits for settlement. A worker can only select a protected task
whose checkpoint is visible. The [lock table](../task_retention.md#scheduler-integration)
covers other operations. Recovery and purge still take `FOR UPDATE`.
Completions still check the execution fence, live token, expiry and stop
state. The two revisions serve different purposes. Settling a receipt
advances the retention revision. Rotating the application image or changing
the deletion revision fences old execution claims.

Resuming a waiting task can settle its receipt if a stop is due. When a
poll sees a due archive wait, it ends the transaction without taking a
scheduler turn. The worker starts a new transaction under the full lock
and reselects the wait. This avoids upgrading a lock while holding
capacity. Workers that support history expiry use the full lock from the
start. Explicit resumption also takes that lock before capacity.

The [concurrency tests](../../crates/hubuum-storage-postgres/tests/task_retention.rs)
pause a real claim just before commit and require a different task's
completion to finish, then reverse the order. They check the exact receipt,
a renewable new lease, rejection of the finished lease, incompatible
control writes, activation visibility and a drain that begins while a
worker waits for capacity. The [archive regression](../../crates/hubuum-storage-postgres/tests/task_waiting.rs)
checks a deadline that expires during a wait.

**Rebuild databases created with earlier Project 3 development builds.**
The lock functions are in the existing unreleased offline migration.
The previous release follows the normal Project 3 upgrade path. This
change introduces no checkpoint conversion or new worker setting.

## How to reproduce the comparison

Use the [scaling prerequisites](task_scaling.md#start-with-the-shared-expiry-wave).
The control is `ca80d6dd` from the [worker process measurements](task_worker_processes.md).
The local kit's `candidate.patch` applies to that commit. Use the revised
driver and [probe](../../crates/hubuum-storage-postgres/src/scale_benchmark/task_scaling.sql)
for both images. Keep the raw traces and credentials private.

Each point starts a new database, one API and one container per worker
process. PostgreSQL 18.7 has four CPUs and 4 GiB of memory. Each application
container has two CPUs, 512 MiB and eight database connections. These are
limits on the same 14-CPU Docker VM. Each process has two slots. The
deployment reserves one slot for internal work and allows up to 64 total.
Idle polls, recovery and checkpoint sweeps stay enabled.

The [driver](../../tests/python/integration/task_scaling.py) uses 32 clients
and 32 principals to activate 5,000 protected imports before any worker
polls. Each import plans one collection in dry-run mode. The larger seed
allows more time to register workers than the earlier 4,000-task comparison.
The [reader](../../tests/python/support/task_scaling.py) counts the 2,500
successful commits from the 40th percentile through just before the 90th.
It requires all slots registered by the start, a nonempty queue throughout
and work from every process. The whole drain starts at the first scheduler
call and ends at the last successful commit. Neither rate includes seeding.

To measure one image with the same backlog settings, run the following
from the revised tree after building both release images.

```bash
cargo build --release --locked -p hubuum-scale-benchmark
python3 -I -S tests/python/run.py integration task-scaling \
  --image hubuum-server:task-785-overlap --worker-processes 1 2 4 8 \
  --slots 2 --seed 5000 --workload small --runs 2 \
  --output-directory target/claim-overlap
```

For the paired experiment, the kit's `drains.sh` runs the control in
ascending process order, then the candidate in descending and ascending
order and finally the control in descending order. It also measures eight
slots divided among one, two and eight processes. Use `run.sh` and
`summary.py` for each live refill run. `results.py` checks both images,
workload, policy, resource limits, transitions, timing and cleanup.
The [aggregate evidence](task_claim_overlap.json) includes individual
runs and hashes. Timing probes add work. Treat the numbers as local
comparisons on this workload.
