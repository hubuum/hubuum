# Exclusive retention lock time

The [admission measurements](task_admission_phases.md) for
[issue #785](https://github.com/hubuum/hubuum/issues/785) found workers
in most samples where an API waited for its shared retention lock. A
worker ahead in the queue can appear as a blocker. To find where workers
spend time with the exclusive lock, we measured committed transactions
in PostgreSQL 18.7.

**Workers completed more work across the two refill waves, but the first
wave still fell behind.** In the six matched deployments the combined
build averaged 44.18 completions/s against 36.61 on the control. It
accepted 3.7% more replacements including the last batch. Mean submission
p95 increased from 1,324 to 1,369 ms. The average number of HTTP 503s
per 1,000 replacements rose from 33.7 to 36.1. Scheduler selection
slowed sharply in both combined runs and one control. The
[follow-up](task_queue_selection.md) measures work per scheduler call.

## Shared workload

We used [the shared profile](task_scaling.md#start-with-the-shared-expiry-wave)
with two APIs, two worker processes with two slots each, 32 clients,
10,000 protected dry-run imports, 30-second detail retention and
120-second receipt retention. The observer could submit up to 1,000
replacements per batch. Every deployment started on an empty database.
The second comparison reversed the order of the first.

The table follows execution order. Completion rates cover seconds
120–360. Replacement counts, retries and submission latency include the
final batch, which could finish beyond 360 seconds. The last column
gives its registration time. Each summary gives equal weight to the two
runs of an image. With only two runs, differences between repeats matter.

| Build | Seed, s | Completed/s | Replacements | HTTP 503/1,000 | Submission p95, ms | Last batch, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Control 1 | 82.3 | 36.23 | 12,854 | 30.4 | 1,322 | 370.7 |
| Worker 1 | 77.4 | 37.67 | 12,981 | 34.6 | 1,347 | 370.4 |
| Capacity 1 | 71.9 | 44.73 | 13,796 | 38.3 | 1,366 | 377.5 |
| Capacity 2 | 72.2 | 43.63 | 13,549 | 33.8 | 1,371 | 375.0 |
| Worker 2 | 77.5 | 42.63 | 13,740 | 38.4 | 1,348 | 378.9 |
| Control 2 | 86.6 | 36.99 | 13,510 | 37.0 | 1,326 | 382.4 |

All 140,430 tasks succeeded and passed detail removal and receipt
retirement checks. The clients also verified 1,431 duplicates and
1,431 conflicts. The [aggregate evidence](task_retention_locks.json)
includes the physical flow bounds, paired timings and image identifiers.

The worker change alone averaged 40.15 completions/s. Adding the
capacity change brought the average to 44.18, with most of the gain
over the control in the second wave. Mean completions/s rose from
37.30 to 40.28 in the first wave and from 35.92 to 48.08 in the second.
The control here includes lock tracing and the counting writer. Use
the matched runs above for comparisons with the new code. The earlier
[purge measurements](task_purge_preparation.md) used a different build
and probe configuration.

## First expiry wave

Seconds 120–240 isolate the first expiry of the original receipts.
Fresh commits count the actual task insertions recorded by PostgreSQL.
The three hold columns are mean milliseconds per committed transaction.
Selection p95 measures the scheduler function inside a successful claim.

| Build | Fresh commits | Admission | Completion | Claim | Selection p95, ms | HTTP 503s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Control 1 | 6,454 | 6.48 | 5.56 | 4.39 | 0.88 | 206 |
| Worker 1 | 6,759 | 6.32 | 4.71 | 4.15 | 0.88 | 148 |
| Capacity 1 | 5,943 | 4.43 | 4.53 | 9.83 | 18.49 | 301 |
| Capacity 2 | 6,132 | 4.45 | 4.52 | 8.49 | 16.73 | 241 |
| Worker 2 | 6,877 | 5.96 | 4.60 | 4.09 | 0.82 | 212 |
| Control 2 | 6,212 | 5.82 | 5.07 | 9.02 | 21.94 | 229 |

The worker change shortened completion holds in both comparisons.
Adding the capacity change cut the mean admission hold by 30% and 25%
relative to the worker image. Yet the combined build committed 4.7%
fewer fresh tasks than the control in the first wave, averaged across
the two repeats. It retired at least 9,607 receipts in each first wave.
The gap persisted through second 360. In the two combined runs, at most
13,768 and 13,522 new receipts appeared while at least 14,488 and
14,722 retired.

In the second wave, the combined build completed 50.69 and 45.47 tasks/s.
Its scheduler p95 fell to 0.79 and 0.94 ms. In the first wave, successful
selections took 29.87 and 25.76 seconds in total, including only 0.14
and 0.16 seconds spent acquiring the capacity lock. Selections taking
more than 5 ms accounted for 25.13 and 23.66 seconds respectively.

Two database lock calls had a backwards clock step. Worker 2 recorded
141 µs at second 34.889 and control 2 recorded 49 µs at second 278.713.
The replay withholds lock summaries for every affected window. All six
first-wave windows were intact. Independent throughput, HTTP and cleanup
measurements remain available for the full runs.

## What changed

Each comparison starts from the counting writer and admission diagnostics
in the [preceding experiment](task_admission_phases.md). The **worker**
image changes completion only. The **capacity** image adds the PostgreSQL
admission change to that worker code. All three images use the same pool
sizes, execution slots, retry policy and checkpoint format.

### Worker completion

For tasks that finish without publishing an artifact, the PostgreSQL
[completion path](../../crates/hubuum-storage-postgres/src/operations/task_execution.rs)
used to lock and load the same task twice and sample the database clock
after each read. No work separated the two checks. The candidate runs
the check in the common finalizer, saving two database round trips
per successful import.

Artifact publication still checks for cancellation and deadlines before
staging output and again during finalization. A remote response can still
serve as reconciliation evidence when a stop wins. All paths retain
the execution fence, class lock ordering, live lease check, event write,
review fence and atomic receipt settlement.

### Fresh admission

In the first control run, new submissions held the exclusive lock for
91.56 of the 240 seconds of refill. Time between lock acquisition and
the nested call in receipt admission grew from 5.49 to 7.34 ms per
transaction across the two waves. That explains 94% of the increase in
the mean hold. This interval includes inserting the task and checking
capacity.

The [Project 3 migration](../../crates/hubuum-storage-postgres/migrations/2026-12-29-000001_workload_lifecycle/up.sql)
now checks deployment, principal, kind and principal-within-kind
usage in one pass over ordinary occupancy. Deployment, principal and kind
limits cover outstanding tasks, occupied slots and resident bytes. The
principal-within-kind limit covers outstanding tasks. PostgreSQL sums the
two non-null bigint byte columns as exact numeric values before adding
the totals. This avoids converting each row to numeric before aggregation.
The same lock still serializes new reservations. Refusals retain their
original order, as do the separate internal and collection checks.

Purging a task clears its current ID from accounting. A physical artifact
can still have a reservation of its own. The occupancy view retains that
charge. A separate partial index covers ordinary outstanding work with
unresolved ownership, including rows without a current task ID. This
keeps the reconciliation check independent of the volume of old accounting
records.

This is part of the unreleased Project 3 offline migration. Follow the
[upgrade procedure](../deployment.md#project-3-workload-lifecycle) with
writers stopped. Recreate disposable intermediate Project 3 databases
from a supported baseline. Running migrations on an intermediate build
that already recorded this version will skip the new SQL.

## How to read the measurements

The [database probe](../../crates/hubuum-storage-postgres/src/scale_benchmark/task_scaling.sql)
runs only in a disposable database. It records timestamps and transitions
in an unlogged table. The first exclusive call in a transaction starts
the measurement. Nested calls contribute to the same hold. Shared
activation calls are separate.

- **Call** includes waiting for the lock and reading the authority.
- **Hold** starts when the function returns and ends at the transaction's
  commit timestamp. This understates physical ownership because acquisition
  precedes the return and the final commit flush can delay release.
- **Before the terminal update** ends at the trigger observing the first
  transition to a finished task. The rest of the hold includes settlement.
  Both phases can include other triggers, database waits and application work.
- **Before receipt admission** ends at the start of the nested lock call
  in `hubuum_task_receipt_admit`. The report includes this split only if
  every prepared transaction in the window took the lock exactly twice.
- **Occupancy** clips each hold to the observation window. Latency statistics
  include whole transactions committed in that window. Rolled-back attempts
  leave no marks. The workload's terminal timestamp and the database commit
  can fall on different sides of a window boundary.

The probe adds work to both arms. Compare deployments with matching
instrumentation. These desktop container runs are diagnostic and do
not establish [P6 capacity](task_retention_measurement.md).

## Isolating the capacity check

In a separate PostgreSQL 18.7 database, we timed the original function,
the change to byte arithmetic alone and the combined aggregate. Each
variant ran with and without the partial index. We used a disposable
table population of ordinary imports. Current tasks were outstanding
with 200 input bytes apiece. Four of every five rows shared a principal.
The other rows each had a distinct principal. Historical entries
retained their identities and had no current ID or resident bytes.

The numbers are microseconds per successful capacity decision. Each
cell is the median of two run medians. Each run discarded three warmup
rounds and timed 30 calls per variant, reversing the order on alternate
rounds. We ran without the index, twice with it and once more without it.
All variants used the same policy. The clock surrounded the capacity
function inside PostgreSQL. It excludes network, task insertion, index
maintenance and checkpoint costs.

| Rows | Current IDs | Original | Byte sums only | One pass without index | Index only | One pass with index |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10,000 | 10,000 | 4,272 | 2,961.5 | 2,419.5 | 4,014.5 | 2,107 |
| 10,000 | 2,000 | 1,183 | 897 | 786.5 | 857.5 | 457.5 |
| 16,000 | 3,000 | 1,871 | 1,450.5 | 1,285 | 1,375.5 | 691 |
| 22,000 | 4,700 | 2,849 | 2,203 | 1,835.5 | 2,042.5 | 1,022.5 |
| 100,000 | 3,000 | 5,188.5 | 4,809.5 | 4,407.5 | 1,481.5 | 696 |

The index helped most when old accounting entries greatly outnumbered
current tasks. At 100,000 rows, the combined query without the index
still took 4.41 ms. With both changes it took 0.70 ms. The aggregate
still scales with current occupancy.

The original and revised functions returned the same result for all
4,608 combinations of 48 candidate rows, eight combinations of checks
and twelve policy settings. These included 1,429 approvals and 3,179
refusals. The [adapter regressions](../../crates/hubuum-storage-postgres/tests/task_retention.rs)
also cover exact thresholds, refusal order, self-exclusion, sums above
the bigint range, an unresolved owner without a task ID and a physical
reservation that outlives its task.

## Why claim times vary

The scheduler looks up the oldest eligible task for a principal within
a task kind. In these builds the partial `tasks_scheduler_queue` index included
that principal in its key. The `task_claim_order` index ordered tasks by
status, kind, creation time and ID. With the latter plan, PostgreSQL
can walk the same backlog repeatedly to find each principal's first
eligible task.

We reproduced the difference on PostgreSQL 18.7 in a rollback-only
fixture with 1,600 completed imports and 32 principals. We collected
statistics with two queued imports and then grew the queue to 1,100.
The oldest 1,050 belonged to one principal. We ran eight scheduler
calls, rolled back their changes, ran `ANALYZE public.tasks` and
repeated the same eight calls. Both passes selected the same tasks
in the same order.

| Statistics | Index | Median selection query, ms | Rows filtered per index scan |
| --- | --- | ---: | ---: |
| Two queued | `task_claim_order` | 11.75 | 1,027–1,032 |
| 1,100 queued | `tasks_scheduler_queue` | 2.14 | 0 |

These are times for the nested query starting with `WITH occupied`.
They exclude the rest of the scheduler function. PostgreSQL reported
26–32 iterations of the inner scan per call. Filter counts are averages
per iteration. The fixture isolates plan choice and uses no concurrent
writers.

### Testing index changes

We varied the queue size at the first `ANALYZE` from zero to 256,
then grew it to the same 1,100 tasks. We compared the existing indexes
with a version of `task_claim_order` that puts the principal between
kind and creation time. These are median milliseconds over eight calls
with the earlier statistics. Each variant ran in its own transaction.
We reversed the order of the two variants at each step. The aggregate
report includes all eleven initial queue sizes.

| Queued at first sample | Current | With principal | What changed |
| ---: | ---: | ---: | --- |
| 1 | 16.15 | 2.75 | The wider index skipped other principals. |
| 2 | 17.52 | 3.04 | The wider index skipped other principals. |
| 16 | 2.89 | 90.35 | The planner chose a bitmap scan and sort with the wider index. |
| 32 | 2.43 | 87.20 | The wider index again led to a bitmap plan. |
| 64 | 74.17 | 75.67 | Both plans used bitmap scans. |
| 128 | 74.26 | 74.68 | Both plans used bitmap scans. |
| 256 | 75.12 | 2.12 | Only the current plan used a bitmap scan. |

Dropping `task_claim_order` also left the problem in place. At two
queued tasks PostgreSQL chose `idx_tasks_status_created_at` and took
20.09 ms. In two additional bitmap reproductions at 16 and 64, the
first selection visited about 1,100 qualifying rows across 32 scans
and sorted the candidates. After refreshing statistics it visited
32 rows across the same 32 scans, with no inner sort. Both plans
used `tasks_scheduler_queue`. Checking the index name alone misses
this regression.

### Plans under load

Two additional shared deployments sampled nested plans with PostgreSQL
`auto_explain` at 1%. Both used the combined image. The second also
sampled the statistics catalog every five seconds. We excluded these
deployments from the six-run comparison because plan logging and
analysis add work.

Every one of the 166 first-wave query samples used an ordered scan on
`tasks_scheduler_queue`. The full scheduler function took 0.90 and
0.87 ms at p95 for successful selections. Those runs committed 6,607
and 6,948 fresh admissions in the first wave. Both still retired over
9,500 receipts. The second deployment's estimates around the wave were
829 queued tasks at second 109, 440 at second 169 and 1,012 at second
230. Neither trace reproduced the sustained slowdown. The synthetic
results show how selection can slow down, while the exact plans during
the three slow deployments remain unknown.

We left the scheduler and its indexes unchanged for this comparison.
The [next experiment](task_queue_selection.md) measures candidates examined
per claim across small and large queue estimates.

## Short workloads

We ran each case once on a fresh database with 60 seed tasks. The
single-slot cases added 300 small imports. The eight-slot cases added
180 mixed imports and exports. The paired rate charges both worker
startup and drain. Ready time runs from the reservation commit to the
activation commit. It covers a different interval from HTTP latency.

| Workload | Clients | Control paired/s | Combined paired/s | Control ready p95, ms | Combined ready p95, ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Small | 1 | 29.32 | 30.02 | 20.58 | 19.97 |
| Small | 2 | 29.36 | 32.32 | 28.03 | 28.16 |
| Mixed | 1 | 27.19 | 27.77 | 22.68 | 29.58 |
| Mixed | 2 | 35.55 | 36.19 | 42.69 | 44.09 |

All 2,400 tasks succeeded, including 320 exports. No case retried a
503. Paired rates rose in all four comparisons. Mixed ready p95
also rose, particularly with one client. The [earlier repeats](task_admission_phases.md#smaller-deployments)
show why a single pair cannot establish a single-slot improvement.
The [export reservation limit](task_admission_phases.md#concurrent-exports)
still applies. These deployments did not reproduce the failure.

## Reproducing the shared comparison

Use the [shared workload prerequisites](task_scaling.md#start-with-the-shared-expiry-wave).
The first image needs the instrumented server and the counting writer
with the original completion path and original Project 3 SQL. Build in
a disposable source directory. Run the commands below from a clean checkout of
`a98f71c8` to pin both the migration and the measurement probe used here.

```bash
set -euo pipefail
umask 077
stage=$(mktemp -d)
git archive 230665c0 | tar -xf - -C "$stage"
tar -cf - src crates/hubuum-storage-{core,postgres}/src | tar -xf - -C "$stage"
worker=crates/hubuum-storage-postgres/src/operations/task_execution.rs
migration=crates/hubuum-storage-postgres/migrations/2026-12-29-000001_workload_lifecycle/up.sql
git show "230665c0:$worker" > "$stage/$worker"
cargo build --release --locked -p hubuum-scale-benchmark
for image in counted settlement capacity
do
  case "$image" in
    settlement) cp "$worker" "$stage/$worker" ;;
    capacity) cp "$migration" "$stage/$migration" ;;
  esac
  docker build --build-arg 'CARGO_BUILD_FLAGS=-F tls-rustls -F tls-openssl --locked --release' \
    --build-arg CARGO_BUILD_JOBS=4 --tag "hubuum-server:task-785-$image" "$stage"
done
```

Finish builds before timing. Run on fresh databases, including for
repeats. Change the output prefix on each invocation and keep raw
directories private. They contain local credentials and checkpoint keys.

```bash
prefix=target/retention-locks
for image in counted settlement capacity capacity-repeat settlement-repeat counted-repeat
do
  dir="$prefix-$image"
  python3 -I -S tests/python/run.py integration task-retention \
    --image "hubuum-server:task-785-${image%-repeat}" --profile shared \
    --container-snapshots --sample-checkpoint-sessions --trace-retention-locks \
    --scale-binary target/release/hubuum-scale-benchmark \
    --refill-max-batch 1000 --timeout 3600 --steady-seconds 360 \
    --output-directory "$dir"
  python3 -I -S tests/python/run.py integration task-scaling \
    --retention-run "$dir/run-1" --output-directory "$dir-waves"
done
```

Check `full_drain` in `waves.json` and the terminal, lease, purge and
retirement counts in `marks.json`. For the two waves together, inspect
`windows["120-360"].retention_lock.by_operation`. Divide each
`hold.total_us` by its own count to compare the cost per operation.
Use `observed_hold_us` for occupancy. Compare both with the number of
committed operations, since completing more work can increase total time.

For the short checks, use the [short comparison commands](task_purge_preparation.md#reproducing-the-original-comparison)
with the counted and capacity images above. Run the single-slot tests
in that order and reverse the order for the mixed tests.
