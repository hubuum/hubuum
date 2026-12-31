# Inserting protected tasks

For [issue #785](https://github.com/hubuum/hubuum/issues/785), we compared
the [queue selection build](task_queue_selection.md) at `c50ba6d1` with a
PostgreSQL adapter that removes three queries from protected task creation.

**Admission got cheaper in every pair. Sustained refill still fell behind.**
Loading 10,000 tasks took 67.60 seconds on average, down from 71.92.
During refill, the mean exclusive hold for a fresh admission fell 8.3%,
from 5.08 to 4.66 ms. The revised build accepted more replacements in
three of four pairs, but the first pair's shortfall outweighed those gains.
Across all four pairs, it accepted 1.3% fewer replacements and completed
1.8% fewer tasks per second. Keep the change for faster initial submission
and shorter admission holds. These runs give no evidence of a sustained
throughput improvement.

## Shared PostgreSQL 18.7 comparison

We used eight fresh deployments in the order shown below. Each ran the
[shared workload](task_scaling.md#start-with-the-shared-expiry-wave) with
two APIs, two workers with two slots each, 32 clients and 10,000 protected
dry-run imports. Details expired after 30 seconds and receipts after 120.
The observer requested up to 1,000 replacements per batch. Both images used
the same migration, workload generator and updated SQL probe. The
[aggregate evidence](task_admission_insert.json) includes hashes, window
counts, timing distributions and the short runs.

The seed column covers the initial 10,000 submissions. Completion rates
cover seconds 120–360. Replacement counts, retry rates and replacement
submission p95 include the last batch, which could finish after second 360.
Averages give each deployment equal weight unless counts are pooled.

| Build | Seed, s | Completed/s | Replacements | HTTP 503/1,000 | Submission p95, ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Control 1 | 72.59 | 47.42 | 13,941 | 28.76 | 1,348 |
| Revised 1 | 67.36 | 43.80 | 12,367 | 43.99 | 1,463 |
| Revised 2 | 67.62 | 49.11 | 14,949 | 29.97 | 1,283 |
| Control 2 | 71.66 | 51.55 | 14,463 | 32.15 | 1,274 |
| Control 3 | 71.51 | 48.43 | 14,064 | 34.34 | 1,321 |
| Revised 3 | 68.03 | 49.98 | 14,362 | 25.55 | 1,265 |
| Revised 4 | 67.41 | 44.79 | 13,288 | 32.81 | 1,360 |
| Control 4 | 71.95 | 43.64 | 13,196 | 37.51 | 1,349 |

The controls accepted 55,664 replacements and saw 1,844 HTTP 503s, or
33.13 per 1,000. The revised deployments accepted 54,966 and saw 1,795,
or 32.66 per 1,000. Mean submission p95 rose from 1,323 to 1,343 ms.
No initial load saw a 503. All 190,630 tasks succeeded, lost their details
and had their receipts retired. The clients verified 1,941 duplicates and
1,941 conflicts.

### Where the admission time went

The [probe](../../crates/hubuum-storage-postgres/src/scale_benchmark/task_scaling.sql)
records the statement timestamp and the time just after the row triggers
run. The surrounding intervals include client work and round trips. The
initial retention lock wait precedes these measurements. Each row below
shows mean milliseconds per committed admission in seconds 120–360,
averaged across the four runs per build.

| Phase | Control, ms | Revised, ms |
| --- | ---: | ---: |
| After initial lock through start of insert | 1.189 | 1.070 |
| Insert through row triggers | 2.135 | 2.202 |
| After insert through start of receipt lock call | 0.787 | 0.384 |
| Repeated lock call | 0.050 | 0.053 |
| Rest of transaction through commit timestamp | 0.919 | 0.946 |
| Whole hold | 5.080 | 4.657 |

The largest saving came between the insert and the receipt function.
This interval fell by 51% and was shorter in every pair. Reading application
state now happens inside the insert. The insert interval grew by 0.07 ms
on average. The probe cannot separate this read from other statement costs.
Older traces still report the combined `pre_relock` interval. Replaying a
previous queue selection run produced a byte-for-byte identical wave report.

### Why refill still lost ground

The table counts new tasks and retired receipts by PostgreSQL commit time
in seconds 120–360. The gap is retirements minus new tasks. All counts fell
within the observer's independent bounds. These windows exclude late
commits from the final batch.

| Build | Admission hold, ms | New tasks | Retirements | Gap |
| --- | ---: | ---: | ---: | ---: |
| Control 1 | 4.986 | 13,289 | 15,629 | 2,340 |
| Revised 1 | 4.839 | 12,114 | 15,321 | 3,207 |
| Revised 2 | 4.485 | 14,003 | 15,788 | 1,785 |
| Control 2 | 4.844 | 13,920 | 15,935 | 2,015 |
| Control 3 | 4.962 | 13,740 | 15,838 | 2,098 |
| Revised 3 | 4.400 | 14,012 | 15,955 | 1,943 |
| Revised 4 | 4.903 | 13,192 | 15,856 | 2,664 |
| Control 4 | 5.529 | 12,910 | 15,791 | 2,881 |

The first expiry wave accounts for the deficit. Across the revised runs,
27,363 tasks arrived and 39,566 receipts retired in seconds 120–240.
The next 120 seconds recovered 2,604 of the missing 12,203 receipts.
The controls lost 11,610 in the first wave and recovered 2,276 in the next.

Admissions occupied 61.9 seconds of the 240-second window on average,
down from 68.3. Claim and completion holds together rose from 103.0 to
105.4 seconds. Both builds had zero polls above the 1,024-entry threshold
during refill. The first two pairs favored the control on completion rate,
and the last two favored the revised build. Both runs in the final pair
slowed to less than 39 completions/s during the second wave.

The [checkpoint clock](task_admission_phases.md#how-to-interpret-the-clocks)
explains why a faster insert alone has limited reach. In the revised runs,
API sessions held the checkpoint lock for an average of 166.1 seconds
and worker sweeps for 64.2. The controls spent 165.5 and 65.1 seconds
respectively. These event totals count whole sessions by completion time
and overlap database work. They cannot be added to retention lock times.

The next useful experiment is to reduce the cost of each checkpoint capture
and publication. Together these consumed 81.4 seconds per revised run
during refill. APIs captured about 4.51 GB of material per run in that
window. Measure bytes per published checkpoint and time per admitted task
while preserving the ordering, recovery checks and durability of publication.

## Short workloads

We used one deployment per build and client count. Each began with 60 tasks.
One slot handled 300 additional small imports. Eight slots handled 180
additional mixed tasks. Paired rates include startup and drain.

| Workload | Clients | Control, paired/s | Revised, paired/s |
| --- | ---: | ---: | ---: |
| Small | 1 | 29.79 | 29.64 |
| Small | 2 | 31.28 | 30.04 |
| Mixed | 1 | 26.75 | 28.30 |
| Mixed | 2 | 36.23 | 37.09 |

All 2,400 tasks succeeded without a 503, including 320 exports. These
short runs give little evidence about sustained capacity. The
[previously observed export reservation failure](task_queue_selection.md#a-refusal-observed-at-the-capacity-check)
did not recur. This change leaves the reservation limit and refusal behavior
in place.

## Which queries changed

The [PostgreSQL adapter](../../crates/hubuum-storage-postgres/src/operations/task_queue.rs)
now uses four queries for a fresh protected import with no additional side
effects. The count excludes pool checks, transaction control, the API's
earlier read-only lookup and the separate checkpoint and activation steps.

1. Acquire the retention lock and read the authority. Keep the next
   statement separate so a caller that waited for another transaction
   sees its committed changes.
2. Check the protected key against both receipts and erased reservations.
   A materialized result lets the same query take the capacity lock only
   when both are absent. A replay can still return while capacity is locked.
   Taking this lock before the insert preserves the lock order.
3. Insert the task and return its ID, creation time, trigger-generated
   identity evidence and application state. This avoids sending the whole
   task payload back to the API and removes two subsequent queries. The
   shared deletion authority lock keeps the application generation stable.
   Remote invocations use the identity returned by their subsequent update,
   which fires the identity trigger again.
4. [Admit the receipt](../../crates/hubuum-storage-postgres/src/operations/task_retention.rs)
   after validating the application state and identity. PostgreSQL still
   checks the authority, incarnation and exact task in the transaction.
   A failure rolls back the task and receipt together.

The [adapter tests](../../crates/hubuum-storage-postgres/tests/task_retention.rs)
count statements, check whether a concurrent capacity holder blocks a fresh
submission before the insert, and verify that a pending replay bypasses
capacity. A separate case injects an invalid reapplication revision and
checks that neither a task nor a receipt survives. The change requires no
schema or configuration update.

## Reproducing the comparison

Use the [shared prerequisites](task_scaling.md#start-with-the-shared-expiry-wave).
The revised image at `68b26a2b` became the control for the
[worker comparison](task_worker_processes.md). Later worker builds also
change recovery and the Project 3 migration. Run the driver and probe
from `68b26a2b` against both images.
Start each deployment with an empty database and keep raw traces private.

```bash
set -euo pipefail
umask 077
stage=$(mktemp -d)
mkdir "$stage/queue" "$stage/insert"
git archive c50ba6d1 | tar -xf - -C "$stage/queue"
git archive 68b26a2b | tar -xf - -C "$stage/insert"
cd "$stage/insert"
cargo build --release --locked -p hubuum-scale-benchmark
for image in queue insert
do
  docker build --build-arg 'CARGO_BUILD_FLAGS=-F tls-rustls -F tls-openssl --locked --release' \
    --build-arg CARGO_BUILD_JOBS=4 --tag "hubuum-server:task-785-$image" "$stage/$image"
done
for label in queue insert insert-repeat queue-repeat queue-3 insert-3 insert-4 queue-4
do
  dir="target/admission-insert-$label"
  python3 -I -S tests/python/run.py integration task-retention \
    --image "hubuum-server:task-785-${label%%-*}" --profile shared \
    --container-snapshots --sample-checkpoint-sessions --trace-retention-locks \
    --scale-binary target/release/hubuum-scale-benchmark \
    --refill-max-batch 1000 --timeout 3600 --steady-seconds 360 \
    --output-directory "$dir"
  python3 -I -S tests/python/run.py integration task-scaling \
    --retention-run "$dir/run-1" --output-directory "$dir-waves"
done
```

Verify that `task_probe_sha256` matches across runs and that each run drained.
In each `waves.json`, find `windows["120-360"].retention_lock.by_operation.admission`.
Divide each phase's `total_us` by the number of committed holds. The totals
should sum to `hold.total_us`. Check `fresh` and `retired` in the same window.
Use the [short workload commands](task_purge_preparation.md#reproducing-the-original-comparison)
for the one-slot and eight-slot checks.
