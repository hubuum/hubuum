# Queueing receipt writers

With eight Hubuum worker processes, PostgreSQL committed **181.1 small
imports/s**, up **6.3%** from 170.4 on the [seven-query build](task_import_completion.md).
The p95 time to finish a task once the worker requested the completion
lock fell **55%**, from 109.5 to 49.7 ms. Writers now queue before
locking the row that tracks receipt revisions. Output cleanup also
skips the task scan when there are no artifact owners or due inline
outputs.

**Start with four processes at two slots each for this workload.** On
the revised build, doubling to eight processes improved throughput by
6.7% with a sustained backlog, but only 1.9% over the entire drain.
Completion p95 rose from 10.8 to 49.7 ms. Eight processes are worth
testing when the queue stays full and that delay is acceptable. For
other workloads, see [sizing workers](../distributed_deployment.md#sizing-hubuum-task-workers).

## Scaling Hubuum worker processes

PostgreSQL had four CPUs throughout. We varied the number of Hubuum
worker processes, with two slots per process and one slot reserved
across the deployment. Each value is the mean of two fresh deployments
with the builds run in opposite orders. Each deployment drained 5,000
protected dry-run imports, with 2,500 timed commits.

| Processes | Ordinary slots | Control tasks/s | Revised tasks/s | Change | Control whole drain/s | Revised whole drain/s |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 45.77 | 46.29 | +1.1% | 44.82 | 46.58 |
| 2 | 3 | 103.02 | 101.69 | −1.3% | 102.56 | 102.37 |
| 4 | 7 | 168.60 | 169.71 | +0.7% | 164.52 | 165.64 |
| 8 | 15 | 170.40 | 181.11 | +6.3% | 158.98 | 168.73 |

Both eight-process runs improved. The revised runs reached 181.36 and
180.85 tasks/s against 169.84 and 170.96. Each of the eight revised
workers completed 303 to 323 timed imports per run. All 15 ordinary
slots were in use at peak. At two and four processes the faster build
changed between passes. The small differences there are inconclusive.

## Waiting for a receipt

Each column below gives a p95 in milliseconds, averaged across the two
runs. Claim and completion each run from the first retention lock
request to commit. The last two columns follow the same task from the
claim request through execution to the terminal commit.

| Processes | Control claim | Revised claim | Control completion | Revised completion | Control claim to finish | Revised claim to finish |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 3.47 | 3.33 | 3.42 | 3.36 | 24.16 | 23.24 |
| 2 | 4.57 | 4.05 | 6.09 | 5.54 | 32.43 | 30.53 |
| 4 | 7.35 | 6.56 | 12.42 | 10.77 | 45.65 | 44.42 |
| 8 | 19.45 | 17.77 | 109.47 | 49.66 | 152.21 | 95.40 |

At eight processes, later requests finished ahead of **2,439 of 5,000**
timed control completions. One request waited while 36 later requests
finished. In the revised runs only **three of 5,000** were overtaken,
each by one request. The time from claim request to terminal commit
fell 37% at p95. Claim p95 improved in the first pass and rose from
17.15 to 18.35 ms in the second.

The mean duration of the completion lock call at eight processes fell
from 37.48 to 31.32 ms. After the call returned, workers held the lock
for 4.47 ms on average, down from 4.88 ms. Writers still held the lock
for 83% of the timed window. Adding workers can still make them wait
for the same receipt revision counter.

At four processes the mean completion lock hold was nearly unchanged
at 3.83 ms against 3.81 ms. The p95 lock hold for the empty output
check fell from 6.74 and 6.72 ms to 0.95 and 0.64 ms. We estimated
these holds by matching PostgreSQL transactions to worker sweep logs
within 3 ms. Every full writer outside of completion matched one sweep
in these four deployments. We used the order of the calls within each
sweep to identify the second preparation as the output check.

## Live refill and cleanup

We repeated the [shared workload](task_scaling.md#start-with-the-shared-expiry-wave)
in both orders. Two APIs and two worker processes with two slots each
shared a four-CPU database. Each run started with 10,000 protected
imports and 32 clients. Details expired after 30 seconds and receipts
after 120. Clients replaced up to 1,000 imports per batch.

| Measure | Control 1 | Revised 1 | Revised 2 | Control 2 |
| --- | ---: | ---: | ---: | ---: |
| Successful commits/s, seconds 120–360 | 50.72 | 55.53 | 57.27 | 59.24 |
| Receipts prepared, seconds 120–360 | 12,906 | 15,051 | 15,026 | 14,925 |
| Receipts retired, seconds 120–360 | 16,584 | 16,284 | 16,627 | 16,603 |
| Retired minus prepared, seconds 120–240 | 2,124 | 1,918 | 2,147 | 2,057 |
| Retired minus prepared, seconds 120–360 | 3,678 | 1,233 | 1,601 | 1,678 |
| All accepted replacements | 13,402 | 15,268 | 15,652 | 14,979 |
| HTTP 503s per 1,000 replacements | 41.11 | 24.04 | 26.45 | 29.91 |
| Submission p95, ms | 1,469 | 1,200 | 1,202 | 1,253 |
| Last batch after cutoff, seconds | 13.50 | 5.21 | 11.33 | 0.60 |

The window counts use PostgreSQL commit timestamps. The client totals
include the last batch even if it finished after the 360-second cutoff.
Together the revised runs admitted 30,920 replacements and returned 781
HTTP 503s, against 28,381 and 999. All 99,301 tasks succeeded and passed
detail purge and receipt retirement checks.

**The first expiry wave still outpaced clients.** During seconds 120–240,
the revised runs retired about 2,000 more receipts than clients prepared.
During seconds 240–360 they recovered 685 and 546 of that deficit.
The first control slowed to 43.71 commits/s during this later interval,
while the second control reached 61.16. The direction of the change in
live completion throughput depended on the run.

The mean claim lock call fell from 3.59 and 3.16 ms to 1.11 and 1.19 ms.
The mean completion lock call rose from 11.17 and 9.58 ms to 15.41 and
14.57 ms. The mean admission lock call also rose in both pairs, from
32.30 and 27.99 ms to 32.88 and 32.18 ms.
[Admission during receipt expiry](task_admission_contention.md) measures
how much of this time overlapped other writers and tests two ways to
shorten the work inside the locks.

The earlier pair with just the writer locks went from 59.75 to 57.18
commits/s and from 15,969 to 15,760 replacements. All 51,729 tasks
passed both cleanup checks. All six shared deployments used container
snapshots and omitted host measurements. They are diagnostic runs
outside P6 acceptance.

## How a claim can pass a waiting writer

Previously, a normal claim took `FOR KEY SHARE` on the same PostgreSQL row
that every receipt writer updated. That allowed useful overlap with an
import completion. Writers still competed for successive versions of one
row, and a later writer could finish ahead of many earlier requests.

The [lock functions](../../crates/hubuum-storage-postgres/migrations/2026-12-29-000001_workload_lifecycle/up.sql)
still lock deletion authority first. Two transaction advisory locks now
have distinct jobs.

1. Receipt writers wait on `(785, 1)` before locking the retention row.
   Import settlement takes `FOR NO KEY UPDATE` on the row. Admission,
   purge and recovery keep the stronger `FOR UPDATE`.
2. Full writers take `(785, 2)` exclusively after acquiring the row.
   This lets ordinary claims proceed while a full writer is waiting for
   a settlement. The full writer must drain outstanding claims before
   changing protected state. An ordinary import completion only needs
   the first key.
3. At `READ COMMITTED` a claim takes `(785, 2)` in shared mode, checks
   the control row exists and reads a fresh header. The claim cannot use
   that revision to write a receipt. At stronger isolation levels, a claim
   still takes `FOR KEY SHARE` so a stale transaction snapshot can fail.

The [lock table](../task_retention.md#scheduler-integration) also covers
activation and worker polls that can settle a stopped task. Both locks
last until the transaction ends. The existing checks on the application
generation, live lease, stop state, receipt revision and exact outcome
remain in force. A receipt change, task event and terminal state still
commit together.

The [PostgreSQL tests](../../crates/hubuum-storage-postgres/tests/task_retention.rs)
hold an import settlement, verify that a full writer is blocked behind
it, and require a third connection to obtain the claim lock. Once a full
writer holds its locks, a waiting claim must see the newly committed
revision. A repeatable-read claimant with a stale snapshot must instead
receive a serialization failure. Tests exercise incompatible lock pairs
in both directions.

**Rebuild databases created with earlier Project 3 development builds.**
The functions are in the unreleased offline migration. The supported
release follows the [Project 3 upgrade steps](../deployment.md#project-3-workload-lifecycle).
This change requires no new setting or checkpoint conversion.

## Isolating the effect of queueing writers

Before changing output cleanup, we tested the two locks by themselves
against the [seven-query control](task_import_completion.md). Each
image ran twice per process count. We used separate deployments for
the final comparison.

| Processes | Control tasks/s | Queued writers tasks/s | Control completion p95, ms | Queued writers completion p95, ms | Control claim p95, ms | Queued writers claim p95, ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 40.39 | 40.72 | 3.68 | 3.60 | 3.71 | 3.56 |
| 2 | 102.99 | 105.06 | 6.27 | 6.03 | 4.72 | 4.72 |
| 4 | 171.94 | 162.86 | 10.78 | 19.14 | 6.97 | 8.54 |
| 8 | 171.08 | 183.31 | 114.40 | 48.37 | 15.98 | 16.67 |

Both eight-process passes improved. The revised runs reached 179.88 and
186.73 tasks/s against 169.99 and 172.16. Later requests overtook 2,539
of 5,000 timed control completions and none with queued writers. The
nested lock and remaining receipt work through commit fell from 1.52 to
0.88 ms on average. Claim request through terminal commit p95 fell from
151.98 to 94.33 ms.

At four processes throughput fell 5.3%. The slower run completed only
156.84 tasks/s. Matching full writer intervals to the worker sweep logs
pointed to the second purge preparation in each empty sweep. The service
tries task details first, then expired outputs. The second check held
the writer lock for an estimated 1.65 seconds across 90 calls and
reached 30.0 ms at p95, even though there were no outputs.

## Skipping empty output searches

After the retention and capacity locks, the purge function checks for
artifact owners and due export, backup or schema profile outputs. All
three inline output tables have expiry indexes. If none of these sources
can provide a candidate, the function returns without walking completed
tasks. Any artifact owner requires the full search because an unpublished
attempt may need cleanup before its deadline.

The existing eligibility cutoff, per-task identity checks, row locks
and blocker checks before and after the row lock are unchanged. The
[native tests](../../crates/hubuum-storage-postgres/tests/task_retention.rs)
seed 256 tasks and count heap and index entries read during preparation.
The empty output pass reads zero task entries. The details passes read
tasks and still fill a page past held records. Separate cases check
expired backup and schema profile outputs.

We first tried this guard on four disposable databases at four worker
processes. The two control runs used the queued writer image. Based
on the sweep logs, p95 for the second preparation fell from 6.7 and
7.1 ms to 1.0 and 1.1 ms. Completion p95 improved in both passes.
Throughput varied from 150.5 to 172.4 tasks/s with the guard and
159.1 to 169.8 without it. We therefore rebuilt the release image and
repeated the complete comparison.

## Choosing the lock order

We first tested the [combined read suggested by the previous profile](task_import_completion.md#checking-the-receipt-write).
After taking the deletion lock, the receipt function retrieved the
control row and locked it in one statement. In two fresh deployments
per build, that reduced the nested call from 0.34 to 0.22 ms on average.
The complete writer hold fell by only 0.04 ms. We kept the original
nested checks in the production image.

The other trials used one deployment each. All these diagnostics ran
with eight worker processes, a sampler in the database cgroup and the
same seven-query control image. The test harness changed the disposable
database after seeding. Each p95 is in milliseconds.

| Experiment | Tasks/s | Claim p95 | Completion p95 | Claim request through completion p95 |
| --- | ---: | ---: | ---: | ---: |
| Original coordination | 171.99 | 14.04 | 113.34 | 151.70 |
| Combined lock and revision read | 168.88 | 19.45 | 113.50 | 153.65 |
| Four lock modes on a separate table | 182.76 | 34.55 | 40.21 | 103.65 |
| Separate claims using the policy table | 183.59 | 44.80 | 32.07 | 108.33 |
| Four lock modes on a fixed row | 187.25 | 16.46 | 68.19 | 112.44 |
| Exclude claims before taking the control row | 180.38 | 46.04 | 32.96 | 111.13 |
| Exclude claims after taking the control row | 181.73 | 19.61 | 62.41 | 108.45 |
| Queue writers first and exclude claims last | 183.83 | 17.49 | 49.06 | 94.38 |

Blocking claims early produced short completion times by moving some
of the wait into claims. We chose the last ordering for the production
comparison because it gave the lowest p95 across both stages and kept
throughput close to the fastest trial. It also kept the existing
control row and required no extra table. The main comparison uses
fresh deployments and excludes all pilot runs.

## Reproduction and checks

Use the [worker setup](task_claim_overlap.md#how-to-reproduce-the-comparison)
and the [scaling prerequisites](task_scaling.md#start-with-the-shared-expiry-wave).
All three images start from `681e655a` with the seven-query import
completion change. The second adds the writer locks. The final image
also checks for empty output searches. We used the same benchmark
binary, driver and [probe](../../crates/hubuum-storage-postgres/src/scale_benchmark/task_scaling.sql)
throughout. The [aggregate data](task_receipt_writers.json) includes
hashes, per-run timing, task counts and retries. Keep raw deployments,
keys and traces private.

Each deployment started a fresh PostgreSQL 18.7 database with four CPUs
and 4 GiB of memory on a 14-CPU Docker VM. Each application container
had two CPUs, 512 MiB of memory and eight database connections. One API
accepted 5,000 protected dry-run imports from 32 clients and principals
before workers started. Each import planned one collection. No receipts
or details expired during these drains.

For the first pass, run the control and then the revision at eight,
four, two and one processes. For the second pass, reverse both orders.
Substitute the image, process count and output directory for each run.

```bash
python3 -I -S tests/python/run.py integration task-scaling \
  --image hubuum-server:task-785-sweep --worker-processes 8 \
  --slots 2 --seed 5000 --workload small --runs 1 \
  --output-directory target/receipt-writers-8
```

The [reader](../../tests/python/support/task_scaling.py) requires all
slots registered by the start of the timed window, a nonempty queue
throughout and successful work from every process. It counts 2,500
commits from the 40th percentile up to the 90th, excluding the upper
bound. The whole drain runs from the first scheduler call to the last
successful commit. Neither rate includes seeding.

The first retention lock call includes time spent waiting and reading
the header. Hold time runs from the function's return until commit,
including any nested lock call. Time from claim to finish excludes
time spent in the queue.

For each timed completion, we also count how many later lock requests
for successful completions committed before it. We compare against the
full drain and exclude ties at either end. A low count in this test
does not guarantee that PostgreSQL will service requests in order.

With two slots in one process, one slot is reserved for internal work.
A successful scheduler call can start before the previous completion
commits. Across both comparisons we saw four such overlaps in the
timed windows, lasting 5 to 29 µs. In all four cases the next lease
committed more than 2 ms after the previous completion. We checked
each lease interval directly. Every single-process run had at most
one active ordinary lease.

All 80,000 imports in the final comparison passed the receipt, activation,
lease, execution fence and completion checks. Seeding also checked 8,000
duplicates and 8,000 conflicts. No seeding requests returned HTTP 503.
All 16 deployments were valid on the first attempt. The last worker
joined after at most 1,841 completions, before the timed interval began.

The earlier production comparison also verified 80,000 imports. One
eight-process control exhausted its startup budget waiting for the
control repository. Four pilot deployments registered late, after
3,725, 2,288, 3,767 and 4,039 completions. We retained those failures
and repeated only the affected deployments with the same settings.
The worker drain results describe a running roster. Startup contention
can still delay a scale-out.
