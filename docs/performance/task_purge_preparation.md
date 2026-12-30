# Preparing task purges under load

**Keep the ordered query and commit each preparation separately.**
For [issue #785](https://github.com/hubuum/hubuum/issues/785) we
compared two ways to spend less time preparing cleanup. Skipping
unnecessary checks reduced preparation time in all three pairs of live
deployments. Combining preparations in one transaction saved little
time in the database experiment and kept new admissions waiting.

In seconds 120–360 of the two original runs per query, workers spent
**18.29 seconds** preparing purges with the ordered query, down from
**30.99 seconds**. Total lock time for worker passes completed in
those windows fell 11.5%. Across the full refill periods clients saw
32.7 HTTP 503 responses per 1,000 accepted replacements, down from
38.0. Verified cleanup finished
28–33 seconds earlier in each pair.

The strongest evidence is for faster cleanup and fewer refused attempts.
The original pairs accepted 87 and 1,052 more replacements. The
[Project 3 rerun](#checking-the-project-3-migration) accepted 1,972
more and saw a similar reduction in preparation time.
In the first expiry wave, admissions still fell behind retirements.
These diagnostics do not establish sustained operation at 10,000
receipts or qualify [P6](task_retention_measurement.md). In the original
mixed workloads [one export failed with each query](#two-exports-failed-before-the-first-recorded-purge)
before the first recorded purge.

See the [aggregate observations](task_purge_preparation.json) for
the database samples, shared deployments and short workloads. The
[upgrade](#upgrade-and-rollback) requires a PostgreSQL migration.

## What changed in PostgreSQL

A cleanup pass can prepare up to eight manifests. Each one identifies
at most 64 tasks to purge after durable publication. Workers prepare
these manifests while holding the checkpoint lock. Each preparation
also takes database locks that can delay a new admission.

The previous query called `hubuum_task_purge_block` in the same
`WHERE` clause as the expiry checks. PostgreSQL could run it for every
terminal task before sorting or filtering. That function checks holds,
leases, active dependencies, identity and live outputs. A single probe
can read several tables.

The new query visits candidates in task ID order. It checks scope and
expiry, skips existing targets for that scope, then checks blockers.
It stops once it has locked the requested number of matching parents.
Held tasks leave room for later work. An unchanged row must pass a second
blocker check after locking. A changed row is left for a future pass.
The row version is local to that transaction. The manifest still uses
stable task identities, sorted by UUID.

We counted calls with `pg_stat_xact_user_functions` on PostgreSQL 18.7
for 2,048 completed schema profiling tasks. Both versions chose the same IDs.
The first eight pages each selected 64 different tasks. We rolled back
those intents before adding six expired outputs after the first 1,900
tasks and removing detail deadlines.

| Request | Previous calls | Ordered calls |
| --- | ---: | ---: |
| Each full detail manifest | 2,112 | 128 |
| No expired outputs | 2,048 | 0 |
| Six expired outputs | 2,054 | 12 |
| Same six already targeted | 2,048 | 0 |

The search can still visit many rows, for example when a long prefix
is on hold. The change avoids expensive checks for unrelated rows and
leaves the existing limits on physical deletion and retained proof intact.

## Why each preparation still commits separately

We tested the [proposal to group preparations](task_cleanup_batches.md#next-investigation)
independently of the query change. On a local PostgreSQL 18.7 cluster,
each sample started from a fresh database clone with terminal imports.
The test client prepared up to eight 64-task pages, trying output expiry
first on the second turn. The sparse case ended with empty probes of
both scopes. No output was due in this experiment.

Each timing cell reports two medians, in milliseconds. The first is
total time without a competitor, including client calls and commits.
The second is the remaining wait of a separate session that took the
real admission lock. We queued it after the first preparation and
confirmed the blocking PID before starting its timer. That excludes
the first preparation and coordination time. The clock stops when the
waiting client receives its result. It includes the cost of holding
the database locks across later preparations. HTTP, task
execution, checkpoint publication and deletion are outside these timings.

| Terminal tasks | Due | Previous separate | Previous grouped | Ordered separate | Ordered grouped |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 512 | 512 | 365.1 / 0.55 | 362.1 / 330.63 | 159.3 / 0.54 | 159.4 / 135.94 |
| 2,048 | 128 | 143.4 / 0.53 | 142.9 / 118.44 | 44.3 / 0.54 | 43.7 / 20.16 |
| 2,048 | 2,048 | 1,235.4 / 0.59 | 1,226.1 / 1,165.45 | 167.3 / 0.53 | 165.6 / 141.46 |

Across 144 samples we checked every manifest against the expected
identities, consecutive revisions, the number of pending tasks and
the number of distinct inserting transactions. Each configuration
ran six times with a waiting admission and six times without one.
We reversed the order every other repetition. Grouping saved at most
2 ms with the ordered query. It kept the waiting admission blocked for
20 to 141 ms instead of about half a millisecond.

## Shared expiry and refill

On December 30, 2026 we ran two pairs in opposite order. Each fresh
deployment started with 10,000 protected dry-run imports from 32 clients
on two APIs. Two workers had two execution slots each. Each API, worker
and administrator container had two CPUs and 512 MiB. PostgreSQL 18.7
had four CPUs and 4 GiB. The load generator ran on the host. The same
release binary and [eight-manifest limit](task_cleanup_batches.md)
served both query versions.

Task details expired after 30 seconds and receipts after 120 seconds.
The observer requested replacement batches of up to 1,000 tasks for
six minutes after seeding. Refill includes the last batch even if
registration finished after second 360. HTTP p95 includes retries for
a fresh submission. The 503 counts include refusals on fresh requests,
replays and conflicts. Last batch and drain are measured from the
start of observation to final registration and to the end of verified
cleanup and reporting, respectively.

| Query and pair | Seed s | Refill | 503s | 503s per 1,000 | HTTP p95 ms | Last batch s | Drain s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Previous 1 | 93.0 | 12,432 | 509 | 40.9 | 1509 | 369.1 | 560.2 |
| Ordered 1 | 77.9 | 13,484 | 460 | 34.1 | 1341 | 366.8 | 527.1 |
| Ordered 2 | 77.4 | 13,546 | 423 | 31.2 | 1324 | 366.5 | 527.8 |
| Previous 2 | 78.2 | 13,459 | 475 | 35.3 | 1388 | 372.5 | 555.7 |

All four runs verified cleanup of 92,921 tasks, including 52,921
replacements. The driver also verified 946 exact replays and 946
conflicting submissions. All seed requests succeeded without retries.
Pair 1 had a 15.1-second difference in seed time before workers started.
In pair 2 the difference was only 0.8 seconds. That pair showed almost
no change in the number of replacements accepted. Both pairs had
fewer 503s and lower p95 submission time with the ordered query.

### Finishing and replacing tasks

The [replay](task_scaling.md#start-with-the-shared-expiry-wave)
bounds admissions and retirements between observations. Occupancy is
the time-weighted mean receipt count relative to 10,000. The table
covers seconds 120–360. The aggregate file breaks this down by
two-minute interval. Completed tasks reached a terminal state,
which can include failure or cancellation.

| Query and pair | Admitted | Retired | Occupancy | 503s | Seed finished | Refill finished |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Previous 1 | 11,931–12,432 | 12,394–12,520 | 90.15% | 498 | 2,182 | 7,342 |
| Ordered 1 | 13,016–13,481 | 14,991–15,084 | 80.23% | 445 | 0 | 10,134 |
| Ordered 2 | 13,268–13,521 | 14,857–15,191 | 79.10% | 397 | 0 | 10,096 |
| Previous 2 | 12,708–13,456 | 13,977–14,094 | 83.09% | 451 | 905 | 8,730 |

Both ordered runs finished the original tasks before second 120.
The previous query left 2,182 and 905 still to finish. Counting only
replacements in seconds 120–360 therefore overstates the throughput
gain. Including the original tasks, completions rose from 39.7 to 42.2
per second in pair 1 and from 40.1 to 42.1 in pair 2. In seconds
240–360, when every completion was a replacement, rates went from
40.0 to 41.7 and from 38.3 to 40.9 per second.

The ordered query retired receipts faster in the first wave than
clients could replace them. Even the upper bound for admissions fell
short of the lower bound for retirements by 2,711 and 3,150. That
explains why average occupancy fell even as workers finished more tasks.

### Worker time under the checkpoint lock

We assign [completed passes](task_worker_sweeps.md#reading-worker-timings)
to seconds 120–360 by completion time. Prepare includes the pending lookup and
creation of new intents. Purge counts time executing protected
removals. Removed counts manifests with a protected removal.

| Query and pair | Passes | Over 1 s | p95 ms | Max ms | Held s | Prepare s | Purge s | Removed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Previous 1 | 77 | 25 | 1410 | 1665 | 66.99 | 15.46 | 8.44 | 184 |
| Ordered 1 | 75 | 11 | 1294 | 1382 | 58.19 | 9.34 | 9.10 | 200 |
| Ordered 2 | 81 | 15 | 1103 | 1271 | 59.31 | 8.94 | 9.48 | 202 |
| Previous 2 | 82 | 15 | 1328 | 1610 | 65.81 | 15.53 | 8.78 | 191 |

Over seconds 120–360 the preparation phase fell 41% across both pairs.
Workers saw 404 pending manifests across their passes and removed 402,
up from 378 and 375. Actual deletion took 1.35 seconds longer in total.
Preparation accounted for 12.71 of the 15.31 seconds saved under lock.
The initial publication took 23.58 seconds with the ordered query,
more than the 18.29 seconds spent on preparation.

An API waits up to one second for the checkpoint lock. Worker holds
over one second fell from 40 of 159 to 26 of 156. Pair 2 had 15
such passes with each query. In that pair the longest pass fell from
1.61 to 1.27 seconds and 503s still declined. Counts alone miss the
effect of shorter waits.

The [timing estimate](task_worker_sweeps.md#when-clients-saw-a-503)
below compares response completions with worker holds in seconds
120–360. Slow holds lasted over a second. Range shifts both ends of
each hold by 50 ms inwards or outwards. Session counters cover whole
scrape intervals inside the window. Many requests can share a session.

| Query and pair | 503s | During hold | Range | During slow hold | Worker publications | API session errors |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Previous 1 | 498 | 381 | 342–404 | 252 | 201 | 83 |
| Ordered 1 | 445 | 320 | 290–342 | 102 | 204 | 66 |
| Ordered 2 | 397 | 318 | 246–342 | 108 | 220 | 63 |
| Previous 2 | 451 | 358 | 309–390 | 153 | 219 | 72 |

Of the 842 refusals in the ordered windows, 210 completed during a
slow hold. Worker timing alone cannot explain the remaining attempts.
The timestamps show overlap and do not identify which publisher
blocked an individual request.

### Expiry deadlines

For deadlines in seconds 0–360, absent and verified are p95 lag in
seconds. Absence comes from the first observation of missing data.
Verification also needs administrator evidence. Max is the longest
verified lag. All deadlines were known and all were verified by drain.

| Query and pair | Detail absent | Detail verified | Detail max | Receipt absent | Receipt verified | Receipt max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Previous 1 | 9.80 | 11.97 | 29.07 | 9.72 | 12.70 | 20.97 |
| Ordered 1 | 7.81 | 10.30 | 15.67 | 8.15 | 10.42 | 13.99 |
| Ordered 2 | 6.87 | 9.39 | 14.24 | 7.68 | 9.89 | 14.42 |
| Previous 2 | 7.72 | 9.76 | 15.18 | 7.68 | 9.58 | 15.55 |

Detail lag fell in both pairs. At one-second boundaries we counted
expired details awaiting the first observation of physical absence.
The peak went from 778 to 774 in pair 1 and from 594 to 513 in pair 2.
Receipt results were mixed. Verified receipt p95
fell 2.28 seconds in pair 1 and rose 0.31 seconds in pair 2. In pair 2
the peak count of expired receipts awaiting observed absence rose from
618 to 889. No verification took more than 30 seconds after expiry.

### Clients, administrator checks and resource cost

The busiest principal submitted about 80% of fresh requests. The
others column combines the remaining 31 principals. Worst is the highest individual
p95. Max is the slowest refill request. All times are milliseconds.
Administrator status includes attempts through drain.

| Query and pair | Busy p95 | Others p95 | Worst p95 | Max | Status successes | Status p95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Previous 1 | 1516 | 1465 | 1992 | 3386 | 149/149 | 1500 |
| Ordered 1 | 1322 | 1390 | 1787 | 3195 | 145/145 | 1041 |
| Ordered 2 | 1332 | 1294 | 1832 | 2516 | 145/145 | 1076 |
| Previous 2 | 1384 | 1407 | 1752 | 2668 | 158/160 | 1128 |

Each principal submitted at least 69 replacements per run. Submission
p95 fell for the busiest principal and the other principals combined
in both pairs. The worst individual p95 rose
80 ms in pair 2. Two administrator attempts encountered a busy
repository in the last baseline run. Neither ordered run had a busy
administrator response.

The first baseline logged one closed PostgreSQL connection 278 ms
after the observer finished. The other three runs logged no query
errors. We kept the event in the aggregate. No shared run logged a
failed settlement, failed worker iteration, failed task or recovery of
an expired lease. The earlier
[HTTP 429 interruption](task_cleanup_batches.md#one-candidate-run-stopped-during-refill)
remains a separate investigation.

DB max is the longest initial database round trip. CPU covers the six
containers from registration through drain. PostgreSQL write-ahead
log (WAL) growth starts after seeding. Per-task values use all admitted
tasks, including the seed.

| Query and pair | DB max ms | CPU s | CPU ms/task | WAL MiB | WAL KiB/task |
| --- | ---: | ---: | ---: | ---: | ---: |
| Previous 1 | 1.22 | 1879.3 | 83.78 | 1023.9 | 46.74 |
| Ordered 1 | 0.62 | 1829.8 | 77.92 | 1054.7 | 45.99 |
| Ordered 2 | 0.55 | 1815.5 | 77.10 | 1080.3 | 46.98 |
| Previous 2 | 0.50 | 1857.7 | 79.19 | 1068.6 | 46.65 |

Across both pairs CPU fell from 81.43 to 77.51 ms per task. WAL per task
changed little, from 46.69 to 46.49 KiB.

## Small imports and mixed work

Each short deployment ran one API and one worker with one or two
submitters. We started with 60 tasks. For small imports we submitted
300 dry-run replacements. The mixed workload added 180 replacements.
Every third task exported classes and the other tasks created collections.
Details expired after one second and receipts after two seconds.
PostgreSQL had two CPUs and 2 GiB. The API and worker each had two
CPUs and 512 MiB.

Arrows show previous → ordered. We recorded all 16 small cases. The
mixed rows use the one complete matrix per query, ordered first and
previous second. Neither mixed pair completed intact. Treat the timings
as descriptive. The [full results](#two-exports-failed-before-the-first-recorded-purge)
show both attempts.

Finished counts all successful completions
per second over the worker interval. Ready counts fresh activations
per second during refill. Paired divides replacements by elapsed time
from the earlier of first worker selection and first refill preparation
to the later of final activation and completion. Ready p95 measures
the time between committed preparation and activation.

| Workload | Slots | Clients | Finished/s | Ready/s | Paired/s | Ready p95 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Small | 1 | 1 | 35.1 → 35.61 | 29.59 → 30.1 | 29.25 → 29.68 | 22.1 → 20.3 |
| Small | 1 | 2 | 34.33 → 35.19 | 45.68 → 45.16 | 28.6 → 29.33 | 29.3 → 27.9 |
| Small | 2 | 1 | 34.6 → 34.62 | 29.05 → 29.15 | 28.83 → 28.85 | 22.2 → 20.7 |
| Small | 2 | 2 | 36.47 → 37.49 | 43.22 → 44.26 | 30.39 → 31.24 | 29.7 → 28.8 |
| Small | 4 | 1 | 36.69 → 35.29 | 30.81 → 29.65 | 30.57 → 29.41 | 19.3 → 20.4 |
| Small | 4 | 2 | 49.59 → 50.02 | 41.95 → 42.22 | 41.33 → 41.68 | 37.1 → 31.2 |
| Small | 8 | 1 | 34.62 → 34.22 | 29.25 → 28.86 | 28.85 → 28.52 | 23.4 → 21.4 |
| Small | 8 | 2 | 47.01 → 48.96 | 39.82 → 41.55 | 39.18 → 40.8 | 41.3 → 40.0 |
| Mixed | 1 | 1 | 29.85 → 30.41 | 28.93 → 29.28 | 22.39 → 22.81 | 21.5 → 19.8 |
| Mixed | 1 | 2 | 32.85 → 31.38 | 47.29 → 46.36 | 24.63 → 23.53 | 26.1 → 26.1 |
| Mixed | 8 | 1 | 33.81 → 34.36 | 25.92 → 26.31 | 25.36 → 25.77 | 31.0 → 22.2 |
| Mixed | 8 | 2 | 46.28 → 47.25 | 35.68 → 36.53 | 34.71 → 35.44 | 49.3 → 48.3 |

The 24 cases in this table included 768 replay checks and 768 conflicts.
No submission needed a 503 retry. Each case overlapped detail removal
and receipt retirement, but the mixed cases with one slot and two
clients saw only one and two detail removals during overlap.

One-slot small-import throughput edged up for both client counts.
With two submitters, four slots gave the best small-import rate for
each query. With one submitter, both four and eight slots were slower
on the ordered query. The change does not consistently improve short
workloads. The one-slot mixed result with two submitters was especially
sensitive to the run. The previous query delivered 22.93 and 24.63
paired tasks per second, spanning both ordered results.

One principal submitted 80% of the replacements. All three principals
started work for each requested task kind. In the complete mixed
matrices with two clients, the busiest principal's p95 wait from ready
to claim for imports rose from 4.87 to 5.00 seconds with one slot.
At eight slots it went from 238 to 241 ms. The largest p95 for the two
smaller principals across both kinds at eight slots rose from 18 to
23 ms. Each smaller principal submitted just six replacement exports,
so those tail estimates have few observations.

### Queue, locks and reads

For each workload and query the table shows peak queue depth and
oldest ready task during overlap. Claim call, held, discovery and
capacity give the highest case p95 for claiming the lock, holding it,
task discovery and administrator capacity reads. Times are milliseconds.
CPU and WAL cover the period after seeding to final completion, divided
by all tasks. The SQL measurement probes add overhead.

| Workload and query | Peak queue | Oldest | Claim call | Held | Discovery | Capacity | CPU ms/task | WAL KiB/task |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Small, before | 146 | 3990 | 33.5 | 5.1 | 15.0 | 14.5 | 49.91 | 45.57 |
| Small, ordered | 141 | 3877 | 33.5 | 5.2 | 24.7 | 15.0 | 49.86 | 45.09 |
| Mixed, before | 141 | 4436 | 41.5 | 6.4 | 20.1 | 20.9 | 54.41 | 47.18 |
| Mixed, ordered | 140 | 4385 | 44.7 | 6.9 | 15.4 | 13.6 | 54.44 | 46.23 |

### Two exports failed before the first recorded purge

We ran the mixed workloads twice per query in opposite order. The
first pair finished all four ordered cases, then failed one export
in the last previous-query case. We repeated both versions with
unchanged limits. The previous query then completed all four cases,
and one export failed on the ordered query. The driver rejected both
incomplete matrices.

Each row gives the paired rate per second for a deployment of 240 tasks.
The column headings give slots and submitters. The aggregate keeps
all 16 outcomes under `mixed_attempts`.

| Run order | 1 slot, 1 client | 1 slot, 2 clients | 8 slots, 1 client | 8 slots, 2 clients |
| --- | ---: | ---: | ---: | ---: |
| Ordered 1 | 22.81 | 23.53 | 25.77 | 35.44 |
| Previous 1 | 21.67 | 22.93 | 25.46 | 1 failed |
| Previous 2 | 22.39 | 24.63 | 25.36 | 34.71 |
| Ordered 2 | 22.97 | 24.42 | 1 failed | 36.17 |

In each failed deployment, 239 tasks succeeded and one initial export
failed. The worker logged `Artifact operation failed` and one
`task_capacity_resident_bytes` refusal. Times below are milliseconds
from the start of the first selection. Other leases count exports for
the same principal already leased when the failed task acquired its lease.

| Query | Lease | Failure | First purge | First retirement | Other leases |
| --- | ---: | ---: | ---: | ---: | ---: |
| Previous 1 | 390 | 469 | 1,075 | 2,075 | 3 |
| Ordered 2 | 484 | 531 | 1,104 | 2,104 | 3 |

The [earlier export failure](task_checkpoint_sessions.md#repeating-the-mixed-workload-at-eight-slots)
also involved three other active leases. The
[storage test](https://github.com/hubuum/hubuum/blob/5b91f086/src/tests/storage_contract/artifacts.rs)
shows how a fourth concurrent reservation can exceed one principal's
resident-byte limit. The worker log now identifies the refusal category.
It does not tie that event to a particular export, and lease overlap
does not establish simultaneous reservations. Keep the limit in place.
Measure reservation overlap before changing how a worker handles a
temporary refusal.

## Checking the Project 3 migration

We repeated the comparison at `37ed19e0` after integrating
[#789](https://github.com/hubuum/hubuum/pull/789). That revision
consolidated the migrations and included
[#783](https://github.com/hubuum/hubuum/pull/783), which takes the
terminal timestamp under the task review lock. The timestamp sets
the expiry deadline. We kept the new clock and lock in both deployments.

The SHA-256 hashes of the two installed function bodies matched the
original experiment. The rest of the migration was identical to
`bfedaa7d`. All [blocker counts](#what-changed-in-postgresql) reproduced
exactly, including the empty and already targeted output searches.

### Shared deployment after integration

We ran one pair with the previous query first. Each deployment used
the [same shared workload and resource limits](#shared-expiry-and-refill).
The last replacement registered at 373.7 seconds in both runs. We
verified cleanup of all 46,158 tasks, including 26,158 replacements,
and checked 467 replays and 467 conflicts.

| Measure | Previous | Ordered |
| --- | ---: | ---: |
| Initial admission, seconds | 89.5 | 76.9 |
| Replacements including the last batch | 12,093 | 14,065 |
| HTTP 503 responses | 659 | 423 |
| HTTP 503s per 1,000 replacements | 54.5 | 30.1 |
| Refill HTTP p95, ms | 1,599 | 1,299 |
| Verified detail lag p95, seconds | 11.40 | 9.47 |
| Verified receipt lag p95, seconds | 11.13 | 10.10 |
| Drain, seconds | 558.8 | 537.7 |
| CPU, ms per task | 82.65 | 76.47 |
| WAL, KiB per task | 46.36 | 47.21 |

In seconds 120–360, workers spent **42% less time preparing purges**
and **14% less time holding the checkpoint lock** across completed passes.
They removed 208 manifests, up from 183. The 12.5-second difference
in initial admission predates worker startup. Treat the size of the
refill improvement in this single pair with caution.

| Seconds 120–360 | Previous | Ordered |
| --- | ---: | ---: |
| Preparation, seconds | 15.72 | 9.08 |
| Worker lock time, seconds | 70.81 | 61.06 |
| Worker passes over one second | 20/84 | 11/83 |
| All completions per second | 38.47 | 42.55 |
| Original tasks completed | 1,942 | 0 |
| Replacements completed | 7,291 | 10,212 |
| Mean occupancy | 85.78% | 78.85% |

In seconds 120–240 the previous query retired at least 7,840 receipts
and admitted at most 6,093 tasks. The ordered query retired at least
9,711 and admitted at most 6,824. The minimum shortfall therefore grew
from 1,747 to 2,887. In seconds 240–360, after the original tasks
finished, completions rose from 38.1 to 41.3 per second.

One of 149 administrator attempts encountered a busy repository with
the ordered query. All 160 succeeded with the previous query. Neither
deployment logged a query error, task failure, failed settlement or
lease recovery. All observed expiry deadlines were known and verified.

### Short deployments after integration

We repeated the [small and mixed workloads](#small-imports-and-mixed-work)
at one and eight slots respectively. The first small pair ran the
previous query first. The mixed pair and the second small pair ran
the ordered query first. Arrows always show previous → ordered.

| Workload | Slots | Clients | Finished/s | Ready/s | Paired/s | Ready p95 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Small 1 | 1 | 1 | 34.29 → 34.00 | 28.78 → 29.39 | 28.58 → 28.33 | 21.3 → 20.3 |
| Small 1 | 1 | 2 | 38.28 → 35.61 | 45.27 → 45.48 | 31.90 → 29.68 | 29.0 → 27.7 |
| Small 2 | 1 | 1 | 35.17 → 35.25 | 29.64 → 29.71 | 29.31 → 29.37 | 22.5 → 20.5 |
| Small 2 | 1 | 2 | 33.56 → 34.69 | 45.73 → 45.58 | 27.96 → 28.91 | 27.6 → 27.4 |
| Mixed | 8 | 1 | 35.96 → 34.85 | 27.49 → 26.63 | 26.97 → 26.14 | 28.5 → 20.9 |
| Mixed | 8 | 2 | 47.70 → 47.77 | 36.83 → 36.68 | 35.77 → 35.83 | 57.5 → 67.0 |

The first two-client small run lost 7% in paired throughput. Reversing
the order gave a 3.4% gain. All four refills took 6.56–6.63 seconds.
Time from the last activation to the final completion varied from
2.69 to 4.11 seconds. Both query versions finished ahead once. The
one-slot cases consistently improved readiness p95, with no consistent
change in paired throughput.

All 960 mixed tasks succeeded. With two clients the paired rates
differed by just 0.06 tasks per second, but readiness p95 went up
9.5 ms. These runs cannot rule out the earlier export failures.
Across all 12 deployments, the driver checked 384 replays and 384
conflicts. No request needed a 503 retry.

## Next measurement

Measure how much time the API spends building an admission group and
how much it spends waiting for the group's individual activations.
Preserve each waiter's independent result, cancellation and recovery
behavior. Keep the existing limit of eight worker manifests per pass.

In complete scrape intervals within seconds 120–360, the two original
ordered deployments recorded 1,458 successful API holds totalling 336.90 seconds.
Workers recorded 154 holds totalling about 117 seconds. Each API had
at least 235 seconds of coverage per run. API activation took 109.21
seconds across 2,742 successful groups. This includes groups covered
by another publisher as well as groups needing a new checkpoint.
These timings overlap. Adding them would double-count work.

Compare the new timings against fresh submissions reaching ready state,
refused attempts, completion rates and cleanup lag. Keep the one-slot
case and both expiry waves. Investigate the earlier settlement failure
independently so retry behavior stays fixed during performance tests.

## Upgrade and rollback

The current branch includes the ordered query in
`2026-12-29-000001_workload_lifecycle`. Follow the
[offline Project 3 upgrade](../deployment.md#project-3-workload-lifecycle)
from a supported main database or start with a fresh database. Stop
writers, preserve PostgreSQL and independent recovery material and
run the target build's `hubuum-admin --migrate` through backfill and
grant reconciliation. Earlier project builds cannot upgrade in place.
There is no supported per-feature downgrade. The query introduces no
new runtime setting or change to the memory adapter. A null scope or
limit now fails with SQLSTATE `22023`. The storage API already requires
a scope and a bounded limit.

At the measured revision `5b91f086`, the experiment used a separate
function migration. In an isolated PostgreSQL 18.7 database we prepared
64 of 128 tasks, reverted that migration and reapplied it with Diesel's
schema lock enabled. The rollback restored the previous body. The
function OID, owner, grants, security settings, pending manifest,
targets and control state survived both transitions. The next ticket
advanced one revision and covered the other 64 tasks. This historical
experiment does not provide a rollback procedure for a Project 3
installation.

The [PostgreSQL tests](https://github.com/hubuum/hubuum/blob/5b91f086/crates/hubuum-storage-postgres/tests/task_retention.rs)
check both null parameters, count the real blocker calls for full,
held and empty pages, and extend a deadline while another session
is waiting for the parent lock. The unchanged eligible task must take
the only slot. The older snapshot and late output attachment tests
continue to enforce the publication fence.

## Reproducing the original comparison

These commands refer to the earlier experimental migration,
`2026-12-30-000001_task_purge_preparation`, in the measured commit.
Keep these fixtures isolated from all installations. Use a fresh
checkout at `5b91f086` and the pinned PostgreSQL 18.7 image
in the repository drivers. The only production delta from `ca1675ac`
is the new migration. We used one Linux ARM64 release image in both
arms. In the **previous** arm, immediately after migrating a fresh
disposable database, we executed just the migration's `down.sql` in
a transaction. This restored the previous function while keeping the
migration ledger identical. The **ordered** arm kept the deployed
function. We checked the SHA-256 of `pg_proc.prosrc` for every deployment.

For a replay with the unmodified drivers, build two images in fresh
directories. Both apply the same migration version at startup. Use
the prior function as its body only in the disposable control build.
This gives the same database functions with distinct image IDs.
The commands below exercise one matrix per query. To repeat the
mixed tests, reverse the order and give each attempt a fresh directory.
Record failures separately. Keep all per-task records, keys and logs
private.

```bash
set -euo pipefail
umask 077
cargo build --release --locked -p hubuum-scale-benchmark
stage=$(mktemp -d)
migration=crates/hubuum-storage-postgres/migrations/2026-12-30-000001_task_purge_preparation
for arm in before ordered
do
  mkdir "$stage/$arm"
  git archive 5b91f086 | tar -x -C "$stage/$arm"
  if [ "$arm" = before ]
  then
    cp "$stage/$arm/$migration/down.sql" "$stage/$arm/$migration/up.sql"
  fi
  docker build --build-arg 'CARGO_BUILD_FLAGS=-F tls-rustls -F tls-openssl --locked --release' \
    --tag "hubuum-server:purge-$arm" "$stage/$arm"
done
prefix=target/scaling-785-purge
for tag in before ordered ordered-repeat before-repeat
do
  dir="$prefix-shared-$tag"
  python3 -I -S tests/python/run.py integration task-retention \
    --image "hubuum-server:purge-${tag%-repeat}" --profile shared \
    --container-snapshots --sample-checkpoint-sessions \
    --scale-binary target/release/hubuum-scale-benchmark \
    --refill-max-batch 1000 --timeout 3600 --steady-seconds 360 \
    --output-directory "$dir"
  python3 -I -S tests/python/run.py integration task-scaling \
    --retention-run "$dir/run-1" --output-directory "$prefix-waves-$tag"
done
run_purge_probe() {
  local arm=$1 workload=$2 count=$3
  shift 3
  python3 -I -S tests/python/run.py integration task-scaling \
    --image "hubuum-server:purge-$arm" --workload "$workload" \
    --slots "$@" --count "$count" \
    --output-directory "$prefix-$workload-$arm"
}
run_purge_probe before small 300 1 2 4 8
run_purge_probe ordered small 300 1 2 4 8
run_purge_probe ordered mixed 180 1 8
run_purge_probe before mixed 180 1 8
```

Inspect `windows`, `expiry_backlog_at_s` and
`admission_sessions.windows` in each `waves.json`. Worker sweeps
include `phase_totals.prepare_us`. Each short run writes `report.json`.
The [scaling guide](task_scaling.md#reading-the-evidence) explains
the clocks, sampled queue bounds and overlap checks.

## Reproducing the Project 3 comparison

We kept the same load generator for all runs. On the integrated build
we restored the previous function only in each fresh control database,
before submitting any work. See `integrated` in the
[aggregate](task_purge_preparation.json) for the build, database,
function hashes and results.

To use the repository drivers without any setup hooks, check out
`37ed19e0` with its parent history. Use the commands above with these
changes in a fresh staging directory.

1. Archive `37ed19e0` for both images. In place of the `cp` step in the
   `before` arm, restore the original project migration from the
   second parent. Run these commands only inside the build loop, from
   the repository root.

   ```bash
   migration=crates/hubuum-storage-postgres/migrations/2026-12-29-000001_workload_lifecycle
   git show "bfedaa7d:$migration/up.sql" > "$stage/before/$migration/up.sql"
   ```

2. Set `prefix=target/scaling-785-merged` and run the shared loop
   once for `before`, then once for `ordered`. Keep the same observer,
   sampling options and six-minute refill.
3. Use the same `run_purge_probe` function for the short runs.
   Keep any failed deployment in its own directory. After the mixed
   runs, repeat the one-slot tests in reverse order with a new prefix.

   ```bash
   run_purge_probe before small 300 1
   run_purge_probe ordered small 300 1
   run_purge_probe ordered mixed 180 8
   run_purge_probe before mixed 180 8
   prefix=target/scaling-785-merged-repeat
   run_purge_probe ordered small 300 1
   run_purge_probe before small 300 1
   ```
