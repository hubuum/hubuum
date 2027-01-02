# Selecting tasks during refill

The [cached plan comparison](task_scheduler_refill.md) tests a further
case where a worker keeps the same plan as the queue grows.

For [issue #785](https://github.com/hubuum/hubuum/issues/785), we measured
the work that PostgreSQL does to select the next eligible task while clients
refill a queue. The control is the combined worker and capacity build from
`a98f71c8`. The candidate changes task selection in the offline migration.
Both use the same Rust worker, API and workload generator.

**The revised scheduler avoided the largest scans in these runs. Replacement
admission was essentially unchanged.** Completions averaged 49.92 tasks/s,
up from 49.29. The two pairs disagreed on which build was faster. The revised
deployments accepted 0.85% fewer replacements, and each pair had the same
submission p95. These results support the change as protection against
expensive queue scans. They give little evidence of a throughput gain.

## Shared PostgreSQL 18.7 comparison

We ran four fresh deployments in alternating order across the two pairs.
The [shared workload](task_scaling.md#start-with-the-shared-expiry-wave)
used two APIs, two workers with two slots each, 32 clients, 10,000 protected
dry-run imports and up to 1,000 replacements per batch. Detail retention was
30 seconds and receipt retention was 120 seconds. Both builds used the same
updated SQL probe. Comparing absolute times with the older probe would mix the
code change with the cost of reading counters.

Completions cover seconds 120–360. Replacement counts, HTTP 503s and
submission p95 include the last batch, which finished after the cutoff.
The table follows deployment order. The [aggregate evidence](task_queue_selection.json)
includes image and probe hashes, time windows, cleanup checks and query work.

| Build | Completed/s | Replacements | HTTP 503/1,000 | Submission p95, ms | Last batch, s |
| --- | ---: | ---: | ---: | ---: | ---: |
| Control 1 | 48.54 | 14,455 | 30.85 | 1,318 | 377.4 |
| Revised 1 | 48.26 | 14,490 | 29.95 | 1,318 | 374.0 |
| Revised 2 | 51.58 | 14,551 | 29.07 | 1,289 | 369.3 |
| Control 2 | 50.03 | 14,835 | 26.90 | 1,289 | 375.7 |

All 98,331 tasks succeeded and passed detail removal and receipt retirement
checks. Clients verified 997 duplicates and 997 conflicts. The revised
deployments accepted 29,041 replacements and saw 857 HTTP 503 responses.
The controls accepted 29,290 and saw 845.

### Work per successful claim

The probe measures the scheduler inside the worker transaction. It counts
complete calls by transaction commit time. The two counter reads sit outside
selection time, and both run while the worker holds the retention lock.
A task claimed in one window may complete later.

| Build | Claims | Entries p95 | Entries max | Over 1,024 | Blocks p95 | Selection p95, ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Control 1 | 11,652 | 28 | 80 | 0 | 157 | 0.805 |
| Revised 1 | 11,584 | 26 | 88 | 0 | 189 | 0.822 |
| Revised 2 | 12,382 | 398 | 659 | 0 | 499 | 0.907 |
| Control 2 | 12,009 | 1,101 | 1,360 | 783 | 1,185 | 1.286 |

The first control stayed on a low-work path. The second crossed the
1,024-entry regression threshold on 783 claims and 193 empty polls, all
during the first refill wave. The revised builds had zero crossings across
23,966 claims and 6,440 empty polls. The second revised run still saw a
substantial increase in entries per call. The counters cannot distinguish
dead index entries from repeated probes or identify an exact plan.

None of the four runs recorded a successful selection above 5 ms in seconds
120–360. The 783 high-work claims took 1.04 seconds in selection combined.
The much longer stalls in the [earlier measurements](task_retention_locks.md)
did not recur. Two runs per build leave considerable uncertainty about
the frequency and cost of those stalls.

### Why clients still fell behind

Using the most favorable ends of the observer's time bounds, the first
revised run accepted at most 14,490 replacements while retiring at least
15,351 receipts in seconds 120–360. The second accepted at most 14,538
and retired at least 15,902. That leaves gaps of at least 861 and 1,364
receipts. The controls also lost ground.

In the revised deployments, exclusive retention holds occupied 79.0% and
80.9% of the two refill waves. Admission used 67.8 and 66.8 seconds of that
240-second window, completion used 53.0 and 55.7, and claims used 47.9
and 49.9. Successful selection accounted for 8.3 and 9.0 seconds within
those claims.

The first part of [protected submission](../../crates/hubuum-storage-postgres/src/operations/task_queue.rs)
averaged 4.01 and 3.89 ms of the 4.91 and 4.77 ms admission holds before
the [receipt function](../../crates/hubuum-storage-postgres/src/operations/task_retention.rs)
took the same lock again. That call took only 46–47 µs on average.
The [follow-up measurement](task_admission_insert.md) separates the key
and capacity checks from the insert and receipt preparation.

## Small imports and mixed exports

Each short deployment started with 60 seed tasks. The one-slot cases added
300 small imports. With one client the paired rate went from 28.96 to 29.60
tasks/s. With two it went from 31.40 to 31.14. All 1,440 tasks succeeded
without a 503. One run per case and opposite directions give no clear
single-slot result.

With eight slots, the clients added 180 mixed tasks per deployment. We
ran the revised build first, then the control, then repeated in reverse
order with fresh databases. We retained all failed deployments. The paired
rate includes startup and drain. Failed runs have no paired rate.

| Build | One client, paired/s | Two clients, paired/s | Failed exports |
| --- | ---: | ---: | ---: |
| Revised 1 | 27.94 | 35.79 | 0 |
| Control 1 | Failed | Failed | 2 |
| Control 2 | Failed | 36.77 | 2 |
| Revised 2 | 27.54 | 37.19 | 0 |

Four of 320 control exports failed across three deployments, all before
the first detail purge in their deployment. Each failure followed a lease
with three other active export leases for that principal. The worker logs
recorded four resident-byte refusals across those cases. A lease does not
establish an active output reservation. The control also had 18 successful
exports with three such peers. All 320 revised exports succeeded, including
18 with three peers. This comparison cannot establish a fix for the
[concurrent export limit](task_admission_phases.md#concurrent-exports).

### A refusal observed at the capacity check

We ran four more mixed deployments with a diagnostic in the disposable
PostgreSQL function that checks principal capacity. The diagnostic counted
full-size export reservations in the same occupancy query that supplied the
byte total. It logged the decision before rollback and matched it to the
terminal task using the local task ID. The [aggregates](task_queue_selection.json)
omit those IDs. We excluded these deployments from timing comparisons.
An earlier pair of diagnostic cases completed but produced no charge data
because the test server suppressed log messages. We repeated them with
logging enabled only inside the capacity check.

One of 320 exports failed, in the one-client control. The principal check
observed four full reservations, including the proposed one. Each charged
268,959,744 bytes. Together they accounted for 1,075,838,976 bytes, with
another 21,101 bytes charged to the same principal. The total exceeded
the 1,073,741,824-byte limit by 2,118,253 bytes. PostgreSQL refused the
reservation on the task that failed at 538 ms. The first purge committed at
1,299 ms. Every successful principal check in the four deployments had at
most three full reservations.

This confirms the failure mechanism in a live mixed deployment. The other
runs lack a per-task charge record, so their individual causes remain
unconfirmed. The SQL change leaves reservation sizes, limits and failure
handling unchanged. A separate export change should evaluate how to defer
a fourth reservation until capacity returns while preserving the byte cap
and avoiding repeated starts.

## What changed in PostgreSQL

The [previous comparison](task_retention_locks.md#why-claim-times-vary)
found two ways to spend a long time choosing one task. An index ordered by
kind and age could walk the same queue once per principal. A bitmap scan
could instead collect and sort many tasks before checking the first eligible
one. These operations run while the worker holds the exclusive retention lock.

The [unreleased migration](../../crates/hubuum-storage-postgres/migrations/2026-12-29-000001_workload_lifecycle/up.sql)
replaces the partial queue index and the competing claim index with one
B-tree on status, kind, principal identity, creation time and ID. It covers
terminal rows too. PostgreSQL can now seek directly to a principal's
oldest queued task and follow that queue in creation order. The scheduler sets
`enable_bitmapscan=off` while it runs, including nested eligibility checks.
PostgreSQL restores the caller's setting on return. This discourages a plan
that loses index order. PostgreSQL still chooses the plan.

A worker registers before looking for work. It asks for the oldest queued
timestamp and kind with `ORDER BY created_at LIMIT 1`, using the existing
status and time index. A due promotion reuses that timestamp. Asking for
`min(created_at)` sometimes read the entire queue on PostgreSQL 16 with
statistics from zero or one queued task.

When the first kind is unsupported, the worker looks for any queued task of
an advertised kind before considering principal history. For each advertised
kind it seeks to the first key at or above that kind, then checks for an
exact match. The lower bound keeps the lookup ordered. A match lets the
search continue. The existing group and candidate queries still enforce
worker support, reservations, capacity, principal fairness, promotion,
admission checks and `FOR UPDATE SKIP LOCKED`.

The [Project 3 offline upgrade](../deployment.md#project-3-workload-lifecycle)
requires stopping writers, backing up PostgreSQL and recovery state, and
migrating from a supported baseline. Rebuild intermediate Project 3 databases.
Their existing migration version will skip these edits.

## Which plans did the work

The first experiment captured the inner candidate query with `auto_explain`.
A single composite index still produced a bitmap scan at four of 11 sample
sizes on PostgreSQL 16.16 and eight of 11 on 18.7. The slowest sample's
median query took 137.34 and 74.62 ms respectively. With the same index and
the function setting, neither version used a task bitmap scan in that test.
Those timings include instrumentation. The experiment left the idle check
out of the plan counts, which hid another scan of all 1,100 queued tasks.

We then measured complete calls to `hubuum_schedule_task`, including
registration, the idle check and candidate selection. We added the
transaction-local counts of sequentially returned task rows and entries
returned by every task index. We counted block requests separately, including
cache hits. The same row or block can contribute many times. We used
work counts for this comparison because other validation was running.

We rebuilt the indexes on each empty task table, then inserted 1,600
completed tasks across 32 principals. We ran `ANALYZE` with 0, 1, 2, 3, 4, 8, 16, 32, 64, 128
or 256 queued imports, then grew the queue to 1,100. The three cases were
one principal with eligible work, two with alternating service and tied
service history with an unavailable oldest task. The fixture used
`recovery_unavailable` to skip tasks. With automatic planning and forced
generic plans we called the scheduler eight times, rolled back those calls,
analyzed the full queue and repeated. The fixture isolated selection from
execution, lease updates and completion. All 2,112 matched calls chose the
same task ordinal, including the second task behind the unavailable head.

| PostgreSQL | Statistics | Calls per build | Control over 1,024 | Revised over 1,024 | Control max | Revised max |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 16.16 | Stale | 528 | 222 | 0 | 38,500 | 67 |
| 16.16 | Refreshed | 528 | 0 | 0 | 67 | 67 |
| 18.7 | Stale | 528 | 288 | 0 | 38,500 | 67 |
| 18.7 | Refreshed | 528 | 232 | 0 | 2,202 | 67 |

The row counts change with the plan. Refreshing statistics sometimes helped
the control. In other runs the control sorted candidates even after
`ANALYZE`. The revised scheduler returned 15 entries for the one- and
two-principal cases and 55–67 with tied history in this fixture.

### Rolled-back inserts

We repeated four sample sizes with 1,200 earlier inserts rolled back before
the refill. Index entries can survive the rollback until PostgreSQL cleans
them up. On 16.16 the revised scheduler crossed 1,024 entries on 12 of 96
calls with stale statistics, peaking at 2,467. On 18.7 it crossed on eight
of 96, peaking at 1,178. Each crossing was on the first call of its sequence.
Subsequent calls stayed at or below 67. The control exceeded 1,024 in all
96 stale calls on each version. The clean fixture's maximum gives no bound
on dead entries, locked rows, unavailable tasks or longer service histories.

### Workers without supported tasks

An intermediate version tested only for an empty queue before reading
principal history. With 2,048 queued backups, an import worker and 10,000
past import principals, that poll requested 20,019 task blocks and returned
one task entry. Every failed index lookup cost work even though it returned
nothing. This led to the early supported-kind check and a block budget in
the regression test.

The final version requested 21 task blocks in that case, compared with two
in the control. The table gives median microseconds per poll across two runs
of 40 calls each, after eight warmups per run. We reused a worker identity,
checked registration and verified that no idle poll advanced service.

| PostgreSQL | Queued backups | Past import principals | Control, µs | Revised, µs |
| --- | ---: | ---: | ---: | ---: |
| 16.16 | 0 | 32 | 26 | 25 |
| 16.16 | 2,048 | 32 | 26 | 78 |
| 16.16 | 2,048 | 10,000 | 25 | 80 |
| 18.7 | 0 | 32 | 24 | 24 |
| 18.7 | 2,048 | 32 | 24 | 83 |
| 18.7 | 2,048 | 10,000 | 24 | 80 |

This costs about 55 µs extra per restricted poll when all queued work is
unsupported. Empty queues cost about the same. These are warm single-session
diagnostics. PostgreSQL 16 ran in a container and 18 ran natively, so compare
each version with its own control.

## Reproducing the comparison

Use the [shared prerequisites](task_scaling.md#start-with-the-shared-expiry-wave).
From a clean checkout of `c50ba6d1`, build the control from `a98f71c8` and
the candidate from that checkout. Run the same driver and probe
against both images. Finish building before measuring. Start each run on
an empty database and keep raw directories private.

```bash
set -euo pipefail
umask 077
stage=$(mktemp -d)
git archive a98f71c8 | tar -xf - -C "$stage"
cargo build --release --locked -p hubuum-scale-benchmark
for image in capacity queue
do
  source_dir=$stage
  if [ "$image" = queue ]
  then
    source_dir=.
  fi
  docker build --build-arg 'CARGO_BUILD_FLAGS=-F tls-rustls -F tls-openssl --locked --release' \
    --build-arg CARGO_BUILD_JOBS=4 --tag "hubuum-server:task-785-$image" "$source_dir"
done
for label in capacity queue queue-repeat capacity-repeat
do
  dir="target/selection-$label"
  python3 -I -S tests/python/run.py integration task-retention \
    --image "hubuum-server:task-785-${label%-repeat}" --profile shared \
    --container-snapshots --sample-checkpoint-sessions --trace-retention-locks \
    --scale-binary target/release/hubuum-scale-benchmark \
    --refill-max-batch 1000 --timeout 3600 --steady-seconds 360 \
    --output-directory "$dir"
  python3 -I -S tests/python/run.py integration task-scaling \
    --retention-run "$dir/run-1" --output-directory "$dir-waves"
done
```

Check the probe hashes and full drain. In `waves.json`, compare
`windows["120-360"].retention_lock.by_operation.claim.scheduler_work` with
the selection duration, claim count and exclusive hold time for the same
window. Inspect `empty_poll` separately. The observer's final batch can
finish beyond second 360. Use the [short workload commands](task_purge_preparation.md#reproducing-the-original-comparison)
for one slot and the eight-slot mix. Repeat the mix in reverse order, retaining incomplete
deployments. The export diagnostic additionally counted occupancy rows for
the same principal and kind with a 268,959,744-byte output charge, no
outstanding task and no lease. The artifact ownership rows in the capacity
view meet those conditions while an export holds its full reservation.

The [native scheduler tests](../../tests/restore_contract/task_scheduling.rs)
cover stale statistics, a restricted worker with a large service history,
generic plans, overdue work and planner setting restoration. Run them with
the [disposable database test runner](../testing.md).
