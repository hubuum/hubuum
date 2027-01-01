# Finishing imports

PostgreSQL workers now finish a protected import in **seven queries,
down from eleven**. With four Hubuum worker processes, the mean time
holding the writer lock fell **19%** and completion p95 fell **24%**.
Throughput rose 1.6% from 163.45 to 166.14 tasks/s.

**Eight processes still waited on each other.** They completed 168.2
tasks/s, just 1.3% more than four with the revised build. Completion p95
rose from 12.4 to 116.2 ms. For this small-import workload, start with
four processes at two slots each. See the [deployment guide](../distributed_deployment.md)
for other ways to distribute the slots.

The [next comparison](task_receipt_writers.md) tests whether queueing
receipt writers before they lock the retention row reduces that wait.

## Worker processes and throughput

Both builds allow [claims during import settlement](task_claim_overlap.md).
We reran the control at `681e655a` alongside the revised build.
PostgreSQL 18.7 had four CPUs. Each worker process had two slots, with
one slot reserved across the deployment. Each cell averages two fresh
deployments with equal weight. The timed window covers 2,500 successful
commits with all processes registered. The whole drain includes worker
startup from the first poll.

| Processes | Ordinary slots | Control tasks/s | Revised tasks/s | Change | Control whole drain/s | Revised whole drain/s |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 39.94 | 41.71 | +4.4% | 40.06 | 41.32 |
| 2 | 3 | 99.33 | 98.93 | −0.4% | 99.29 | 100.53 |
| 4 | 7 | 163.45 | 166.14 | +1.6% | 156.63 | 162.18 |
| 8 | 15 | 171.55 | 168.24 | −1.9% | 157.05 | 159.44 |

At four processes the revised runs reached 161.79 and 170.49 tasks/s.
At eight they reached 170.64 and 165.83. That variation makes a small
difference in throughput hard to interpret. The four-process completion
p95 fell in both passes, from 16.76 and 15.95 ms to 12.47 and 12.24 ms.

## Where workers waited

The lock call includes waiting and the first read of the control data.
The hold starts when that call returns and ends at commit. We measure
completion from the start of the lock call through commit. This excludes
task execution. Each p95 below is the mean of two run percentiles.
All times are in milliseconds.

| Processes | Control mean call | Revised mean call | Control mean hold | Revised mean hold | Control p95 | Revised p95 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0.12 | 0.14 | 3.38 | 2.92 | 4.18 | 3.56 |
| 2 | 0.84 | 0.94 | 3.79 | 3.24 | 7.14 | 6.52 |
| 4 | 3.63 | 2.62 | 4.70 | 3.83 | 16.36 | 12.36 |
| 8 | 44.57 | 45.24 | 5.03 | 4.92 | 109.68 | 116.24 |

At eight processes the first lock call alone took 111.42 ms at p95 on
the revised build. The median time through commit improved from 51.35
to 45.14 ms while the slowest completions took longer. The claim p95
went from 10.46 to 11.03 ms. Claims still ran concurrently with
completions for 45% of the interval.

The [probe](../../crates/hubuum-storage-postgres/src/scale_benchmark/task_scaling.sql)
records the terminal task update and both calls to the settlement lock
function. The receipt function takes the same lock again in the same
transaction. Splitting each hold at those markers gives four consecutive
mean times in milliseconds.

| Phase | Control, 4 workers | Revised, 4 workers | Control, 8 workers | Revised, 8 workers |
| --- | ---: | ---: | ---: | ---: |
| First lock return through terminal update | 3.028 | 2.628 | 3.222 | 2.874 |
| Terminal update to nested lock call | 0.761 | 0.341 | 0.841 | 0.378 |
| Nested lock call and control read | 0.062 | 0.056 | 0.112 | 0.429 |
| Remaining receipt work through commit | 0.853 | 0.806 | 0.854 | 1.239 |

With eight workers, the revised path saved 0.81 ms before the nested
call and spent an extra 0.70 ms from that call to commit. The nested
call does not have to wait for a different writer to release the lock.
The measurements include SQL execution, probe overhead and scheduling.

## Database CPU check

We repeated the busiest cases with a sampler in the PostgreSQL cgroup.
These 12 additional deployments are separate from the primary results.
We sampled CPU usage and quota throttling about every 200 ms, choosing
the nearest observations to each window boundary. Rates, CPU usage and
completion p95 average two deployments per row. The last column sums
throttled periods and all quota periods across the pair.

| PostgreSQL CPUs | Processes | Build | Tasks/s | Completion p95, ms | Mean CPUs used | Throttled periods |
| ---: | ---: | --- | ---: | ---: | ---: | ---: |
| 4 | 8 | Control | 173.71 | 109.02 | 3.90 | 137/290 |
| 4 | 8 | Revised | 168.60 | 120.43 | 3.91 | 204/296 |
| 8 | 4 | Control | 168.38 | 15.15 | 3.45 | 0/298 |
| 8 | 4 | Revised | 168.06 | 11.99 | 3.45 | 0/297 |
| 8 | 8 | Control | 176.78 | 106.51 | 3.96 | 0/284 |
| 8 | 8 | Revised | 175.54 | 114.76 | 4.05 | 0/286 |

Giving PostgreSQL eight CPUs eliminated throttling. With eight worker
processes the revised build still spent 43.81 ms on average in the
first lock call. More database CPU helped throughput a little and left
the long wait in place. The [128-collection imports](task_worker_processes.md#large-imports-and-database-cpu)
in the earlier experiment benefited more from additional CPU.

## Checking the receipt write

We profiled one fresh deployment per build with eight processes,
eight database CPUs and `pg_stat_statements.track = all`. We reset the
counters just before launching the workers. Across 5,000 completions
per build the receipt function averaged 0.840 ms on the control
and 1.267 ms on the revised build. The nested lock and header read went
from 0.121 to 0.321 ms and the retention counter update from 0.048
to 0.158 ms. Those calls are included in the receipt function total.
The profile locates the extra time but cannot explain why the same SQL
became slower.

Two separate experiments changed only the disposable database with eight
processes and four PostgreSQL CPUs. Taking an additional advisory lock
before the writer lock brought completion p95 to 74.4 ms at 161.9
tasks/s. Combining the nested row lock and revision read while keeping
the deletion authority check gave 106.8 ms at 173.6 tasks/s. We excluded
two attempts at the second experiment. One transaction recorded a commit
724 µs before its fence and one deployment registered its last worker after
4,424 completions.

Each experiment had only one valid run. Neither changed the production
SQL. In the [repeat comparison](task_receipt_writers.md#choosing-the-lock-order),
the combined read shortened the nested call but did little for the
total time workers held the lock.

## Refill during cleanup

We also ran the [shared workload](task_scaling.md#start-with-the-shared-expiry-wave)
once per build with 10,000 protected imports, 32 clients, two APIs,
two worker processes with two slots each, and four PostgreSQL CPUs.
Details expire after 30 seconds and receipts after 120. Clients can
replace up to 1,000 imports per batch.

These counts use PostgreSQL commit timestamps during seconds 120–360.
The completion hold covers the interval from the first writer lock
return through commit. The total clips holds at both window boundaries.

| Metric | Control | Revised |
| --- | ---: | ---: |
| Mean completion hold, ms | 4.46 | 3.73 |
| Total completion hold, s | 64.96 | 54.74 |
| Successful completions | 14,573 | 14,678 |
| Completions/s | 60.72 | 61.16 |
| New receipts prepared | 15,129 | 15,098 |
| Tasks made ready | 15,110 | 15,106 |
| Receipts retired | 17,094 | 16,910 |
| Retirements minus preparations | 1,965 | 1,812 |

The workers spent 10.22 fewer seconds holding the completion lock.
The gap narrowed because cleanup retired 184 fewer receipts while
clients prepared 31 fewer. API checkpoint capture and publication
together took 90.42 seconds on the revised build, up from 89.51. Worker
sweeps held the checkpoint repository for 65.40 seconds, up from
65.19. This pair shows no clear improvement in replacement admission.

Across the full refill, clients submitted 15,767 successful replacements
on the control and 15,710 on the revised build. The final batches
registered 10.78 and 11.87 seconds after the cutoff. HTTP 503s per 1,000
replacements fell from 25.43 to 24.95 and submission p95 rose from
1,208 to 1,228 ms. All 51,477 tasks completed and passed detail removal
and receipt retirement checks.

We excluded a separate control deployment after a lock timestamp
followed its transaction's commit by 463 µs. All 25,785 tasks passed
cleanup. We repeated it on a fresh database with the original timing
checks. These diagnostic runs use container snapshots and lack the host
measurements required for P6 acceptance.

## What changed in PostgreSQL

The [adapter](../../crates/hubuum-storage-postgres/src/operations/task_execution.rs)
still checks the stored task kind before entering the import path. It
acquires the deletion authority lock and the settlement writer lock in
the original order. The next statement uses a fresh snapshot after that
wait. It checks the recorded execution claim against the current
application incarnation and revision, locks the live task by token and
status, then obtains the database clock and the protected receipt.
An import needs no reindex cleanup or artifact publication.

The worker checks the locked kind and the stop state. A deadline that
expires during the task row wait can still cancel the task. The normal
terminal update checks the lease again after writing the event. The
[receipt code](../../crates/hubuum-storage-postgres/src/operations/task_retention.rs)
uses the revision held by this single writer once. PostgreSQL independently
checks the revision and exact terminal outcome. The event, terminal
update and receipt still commit together. Recovery can settle several
receipts and continues to read the current revision for each one.

The [PostgreSQL tests](../../crates/hubuum-storage-postgres/tests/task_retention.rs)
count seven application queries including the kind check, with one live
task lock query. They reject missing proof, a different incarnation or
revision, and a missing execution claim despite a matching lease token.
They also exercise a deadline during a real row wait and rollback when
the lease expires after the event. The two images use identical migration
SQL. This change adds no upgrade step to the [existing Project 3 requirements](task_claim_overlap.md).

## Reproducing the measurements

Use the [worker setup](task_claim_overlap.md#how-to-reproduce-the-comparison)
and the [scaling prerequisites](task_scaling.md#start-with-the-shared-expiry-wave).
Build release images from `681e655a` and the revised adapter. Use the
same benchmark binary, driver and probe with both. Each deployment starts
a fresh database with 4 GiB of memory on a 14-CPU Docker VM. Each API
and worker has two CPUs, 512 MiB of memory and eight database connections.

For the backlog, one API accepts 5,000 protected imports from 32 clients
and 32 principals before workers start. Each import plans one collection
in dry-run mode. No details or receipts expire during the drain. Run
the following command once per pass, substituting the image, process
order and output directory.

```bash
python3 -I -S tests/python/run.py integration task-scaling \
  --image hubuum-server:task-785-completion --worker-processes 8 4 2 1 \
  --slots 2 --workload small --seed 5000 --runs 1 \
  --output-directory target/import-completion
```

The primary passes were control ascending, revised descending, revised
ascending and control descending. The [reader](../../tests/python/support/task_scaling.py)
requires all workers registered before the 40th percentile of successful
commits, a nonempty queue through the 90th percentile and completions
from every process. All 80,000 tasks across the 16 accepted deployments
succeeded. Seeding checked 8,000 duplicate submissions and 8,000 conflicts
with zero HTTP 503s. All 60,000 tasks in the CPU comparison also succeeded.

We repeated one primary run because 2,122 tasks had already finished
when the last worker registered. In the CPU check two registrations were late at
2,195 and 3,176 completions. One retry recorded a commit 32 µs before
its execution fence in the same transaction. All four attempts were
excluded. Replacements used fresh databases with the same settings and
timing checks.

The [aggregate measurements](task_import_completion.json) include
individual runs, image and probe hashes, process counts, timing and
cleanup results. Keep raw traces, key material and tokens private.
