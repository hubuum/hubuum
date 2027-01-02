# Scheduler plans after refill

A worker that connects to an almost empty queue can reuse the same
PostgreSQL plan after thousands of tasks arrive. In the most expensive
replay, the scheduler read 446,409 task rows to select one task. With
the revised settings it read 67 index entries and chose the same task.

See the [measurements](task_scheduler_refill.json) and the
[worker sizing guide](../distributed_deployment.md#sizing-hubuum-task-workers).
The control is `45ac5736`. Both builds use the
[shorter claim](task_claim_capacity.md) and the same queue index.

**Keep the scheduler settings to prevent repeated heap scans.** Four
workers finished 66.14 tasks/s during live refill, up from 57.53.
Most of that difference came from one slow control run. With eight
workers the timed rates were within 1% of one another on both the
live and preloaded workloads. Start with four workers for these small
imports.

## Where the extra reads came from

The [earlier test](task_queue_selection.md#which-plans-did-the-work)
analyzed a small queue and filled it before asking for a plan.
PostgreSQL could see how many pages the table had grown to by then.
In this test the worker **scheduled a task before the refill**. The
backend could reuse that plan even as the number of pages changed.

We captured nested plans with `auto_explain` and measured work with
`pg_stat_get_xact_tuples_returned`. The latter counts sequentially
read rows on the heap and entries returned by each index. It can count
the same row many times. The table follows one selection on PostgreSQL
18.7. The worker cached the plan with two queued tasks, then saw 180
queued tasks and 2,000 completed ones across 32 principals.

| Part of selection | Control | Revised |
| --- | --- | --- |
| Find the oldest queued task | Scan 2,180 rows and sort | Read one entry from `idx_tasks_status_created_at` |
| Find an eligible task per principal | Scan the table 32 times | Read 33 entries from `tasks_scheduler_queue` |
| Check detail visibility | Scan by ID for 180 candidates | Read 33 entries from `tasks_pkey` |

The queue's oldest task was unavailable during recovery. The worker
checked a second task for that principal. The other 31 principals each
needed one check. All 33 lookups still enforced the receipt and purge
rules. With the original plan, sorting came after checking candidates
for eligibility. Every queued row reached the visibility check.

The [scheduler](../../crates/hubuum-storage-postgres/migrations/2026-12-29-000001_workload_lifecycle/up.sql)
already discouraged bitmap scans, which lose index order. It now
discourages sequential scans as well. The planner still chooses the
access path. Dead entries, locked rows and ineligible tasks can all
add work. The observed maximum of 67 is specific to this fixture.

On PostgreSQL 16.16, discouraging sequential scans alone triggered JIT
compilation for worker cleanup and the scheduling snapshot. The plans
still needed to scan the worker table. PostgreSQL assigned a cost of
ten billion to that scan and compiled the queries while the worker
held the capacity lock. The scheduler disables JIT for the duration of
the call. The [regression test](../../tests/restore_contract/task_scheduling.rs)
checks that all three settings return to their previous values.

The change adds no index, changes no lock order and leaves worker
registration, scheduling order, recovery and execution fencing intact.
Follow the [Project 3 offline upgrade](../deployment.md#project-3-workload-lifecycle).
Intermediate Project 3 databases need rebuilding to pick up the revised
migration.

## Cached and refreshed plans

We tested 32 principals with tied service history. In one layout
they shared the backlog evenly. In the other, one principal owned the
first 130 tasks. In both, the oldest task was unavailable. Each run
analyzed 2, 4, 8, 16, 32 or 64 queued imports. We warmed the scheduler
with eight calls under automatic planning or one with a forced generic
plan. We rolled back the service turns on the same connection and
inserted enough tasks to reach 180 queued and 2,000 completed.

We measured four selections, rolled those back, analyzed the task
table again and repeated. This gives 96 calls per build, version and
statistics state. All 384 matched calls selected the same task,
including the first eligible task behind the unavailable head. Timings
cover the scheduler function only. PostgreSQL 16 ran in Docker and
18 ran natively. Compare builds within each version.

| PostgreSQL | Statistics | Control median, µs | Revised median, µs | Control over 1,024 | Revised over 1,024 | Control max entries | Revised max entries |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 16.16 | Before refill | 6,648 | 2,746.5 | 48 | 0 | 72,120 | 67 |
| 16.16 | Refreshed | 3,176.5 | 2,722 | 0 | 0 | 67 | 67 |
| 18.7 | Before refill | 10,178 | 751 | 96 | 0 | 446,409 | 67 |
| 18.7 | Refreshed | 1,109 | 733.5 | 0 | 0 | 67 | 67 |

In a separate PostgreSQL 16.16 check, we repeated the two-row
generic plan with JIT available. The control took a median of 36.74 ms
across four stale calls. Discouraging sequential scans alone raised
that to 136.20 ms even though the calls returned just 67 entries.
With JIT disabled inside the scheduler, the median was 2.74 ms.
We collected the nested plans separately from these timings.

We also checked worker registration on an empty queue and when
2,048 queued backups were ineligible for an import worker. Each case
had two runs of 40 polls per build after eight warmups per run.
With 10,000 past import principals and only backups queued, both
versions returned at most one task entry per poll. Revised median
poll times were 31 µs on 16.16 and 29 µs on 18.7. No idle poll
advanced the scheduler.

## Reproducing the plan in running workers

In two separate PostgreSQL 18.7 deployments, four Hubuum workers
processed 3,000 small imports. We let cleanup empty the task table,
ran `VACUUM (ANALYZE)` and analyzed it again as the first replacements
arrived. In both cases the second sample contained three rows on two
pages. We recorded nested plans for statements taking at least 2 ms.
The work counters covered every scheduler call, including empty polls.

| Build | Calls in seconds 120–360 | Over 1,024 entries | Largest call | Total heap entries |
| --- | ---: | ---: | ---: | ---: |
| Control | 9,354 | 1,021 | 496,044 | 84,434,346 |
| Revised | 8,519 | 0 | 135 | 0 |

The largest control call used a sequential scan for each of 32 principal
groups. All 496,044 entries came from the heap. Zero heap entries on
the revision means no sequential reads in this counter. Index probes
can still fetch rows from the heap. Both workloads drained and removed
all task details and receipts. The deliberate statistics refresh and
extra logging make these deployments unsuitable for comparing rates.

### A second source of large counts

A separate eight-process control with 10,000 initial tasks recorded
2,593 large selections. They returned 3,874,195 entries from the
global age index and zero from the principal queue index. The largest
call returned 2,533 entries, including 2,489 from the age index.
All 77 captured candidate plans with repeated age lookups used an
incremental sort above that index. The index orders tasks by status
and creation time, so workers may visit another principal's rows
before finding a match. A change to sequential scans alone cannot
prevent that plan.

Two early diagnostic deployments were excluded. At four workers, all
23,767 tasks succeeded but two claim timestamps moved backwards.
At eight, API logs recorded nine connection pool timeouts and four
request settlement errors. The client stopped after 738 HTTP 429
responses. All 14,328 admitted tasks succeeded, but cleanup was still
running. The eight-worker repeat above drained all 18,558 tasks.
The diagnostics overlapped other validation work. We ran the throughput
comparisons separately.

## Live refill

We ran four fresh deployments per process count, reversing build order
in the second pair. Both builds used the same probe without plan logging
or a manual statistics refresh. A selection counts as large if it
returns over 1,024 heap or index entries. This threshold measures work
and does not imply a particular plan.

| Workers | Control tasks/s | Revised tasks/s | Control selection p95, ms | Revised selection p95, ms | Control large claims | Revised large claims |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 32.63 | 32.40 | 0.72 | 0.73 | 0 | 0 |
| 2 | 60.18 | 61.25 | 0.96 | 0.85 | 0 | 0 |
| 4 | 57.53 | 66.14 | 7.64 | 0.97 | 4,195 | 0 |
| 8 | 53.43 | 53.56 | 2.52 | 1.76 | 3,038 | 1,059 |

The control recorded 37,763,825 sequential task reads in 162,149
scheduler calls. The revised build recorded none in 172,408 calls.
Counts include empty polls. Selection p95 covers successful calls only.

### Four workers

The control's slowest wave accounts for nearly all the average
throughput difference. Both revised runs kept selection p95 below
1 ms. Pair B ran at almost the same rate despite shorter selections.

| Pair | Build | Tasks/s | Largest successful selection | Selection p95, ms | Accepted replacements | HTTP 503s | Submit p95, ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| A | Control | 49.43 | 553,015 | 12.55 | 12,012 | 561 | 1,539 |
| A | Revised | 66.92 | 269 | 0.95 | 16,272 | 186 | 984 |
| B | Revised | 65.35 | 191 | 0.99 | 16,182 | 141 | 987 |
| B | Control | 65.64 | 6,357 | 2.74 | 16,130 | 202 | 1,034 |

Across both control runs, large selections accounted for 30.23 of
54.65 seconds in the scheduler on successful calls. Both revised
runs together spent 25.00 seconds on 31,738 successful selections,
up from 27,612 selections in the controls. The mean first capacity
call fell from 3.41 to 1.97 ms. The p95 for the initial completion
lock call fell from 112.20 to 75.87 ms.

### Eight workers

The revised build recorded no large claims in pair A. In pair B,
1,059 successful selections and 1,307 idle polls crossed the
threshold. The successful ones returned 1,686,909 entries from
the age index, none from the principal queue index and no sequential
task reads. They spent 2.68 seconds inside the scheduler across
the four-minute window. The revised build lost pair A by 0.38
tasks/s and won pair B by 0.64.

With eight workers, the APIs made 53.51 tasks/s ready while workers
completed 53.56. The queue had no ready work 59.4% of the time.
Four workers saw 66.11 new ready tasks/s and 29.6% empty time.

| Revised build | Empty polls | No ready work at both observations | Drained before selection | Ready at selection | Time in first capacity call, s | Held after call, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Four workers | 17,337 | 10,339 | 1,139 | 5,859 | 25.02 | 26.85 |
| Eight workers | 40,471 | 31,425 | 7,945 | 1,101 | 216.61 | 68.71 |

The table totals both runs at each worker count. We checked the
ready queue at the first lock request and at scheduler entry. Ready
work can still be ineligible for the polling slot. The initial capacity
call includes waiting and function work. Concurrent callers count
separately. The observed hold runs from its return through transaction
commit.

The next useful experiment is to reduce how often idle workers request
capacity together. Check whether that gives the APIs more time to
admit and activate replacements. Preserve idle registration and the
first notification for a newly ready task. Measure the delay for small
bursts as well as overall throughput.

## Preloaded queue

Each deployment loaded 5,000 imports before the workers started.
The timed window spans 2,500 completions from 40% to 90%
of the drain. All workers had registered and the queue stayed nonempty.
Whole-drain rates also include periods when only some workers were
running. Completion p95 measures the first completion lock request
through the commit that releases the lease.

| Processes | Control tasks/s | Revised tasks/s | Control whole drain/s | Revised whole drain/s | Control completion p95, ms | Revised completion p95, ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 47.84 | 48.38 | 47.70 | 48.31 | 3.20 | 3.20 |
| 2 | 108.16 | 111.13 | 108.94 | 109.68 | 5.59 | 5.64 |
| 4 | 177.01 | 178.37 | 172.68 | 171.81 | 9.13 | 9.15 |
| 8 | 187.16 | 185.88 | 177.09 | 174.55 | 50.55 | 50.61 |

The first two eight-worker pairs favored the control by 2.7% in the
timed window. In the slowest revised drain, 751 tasks finished before
the final worker registered. We repeated the four- and eight-worker
cases in both orders. The revision won both eight-worker repeats.
The table includes all four pairs at those counts and two pairs
at one and two workers. No timed successful selection on any preloaded
queue returned more than 78 entries.

Going from four to eight revised workers gained 4.2% in the timed
window and 1.6% over the whole drain. Completion p95 more than
quintupled. The first capacity call averaged 0.24 ms at four and
1.21 ms at eight. The p95 from a task's first claim lock request
through its success commit grew from 41.74 to 91.49 ms.

## Verification and reproduction

All 378,479 live tasks passed readiness, lease, execution fence,
completion, detail removal and receipt retirement checks, including
218,479 replacements. All 120,000 preloaded imports completed.
The 40 valid deployments verified 16,253 duplicate submissions and
16,253 conflicting submissions.

One additional revised eight-worker live deployment drained all
24,116 tasks. Two successive exclusive capacity intervals overlapped
by 189 µs in the timestamps. We excluded it from timing and repeated
it with a fresh database. The excluded run recorded 2,383 large
successful selections, no sequential task reads and a maximum of
2,270 entries. The [aggregate evidence](task_scheduler_refill.json)
keeps all exclusions.

Both builds used release binaries with both TLS features, PostgreSQL
18.7 with four CPUs and 4 GiB, and a Docker VM with 14 CPUs. Each
Hubuum process had two CPUs, 512 MiB and eight main pool connections.
Workers advertised two slots each. The deployment reserved one slot
for internal work. Run one deployment at a time using the same native
scale binary and probe across builds.

- Use the [shared expiry workload](task_scaling.md#start-with-the-shared-expiry-wave)
  with two API processes, 32 clients, 10,000 initial imports, 30-second
  detail retention, 120-second receipt retention and batches of up to
  1,000 replacements. Count successful commits during seconds 120–360.
  Count client results through the last refill batch.
- Use the [preloaded workload](task_scaling.md#scale-worker-processes-with-a-backlog)
  with one API process, the small import workload and 5,000 tasks.
  Verify registration and a nonempty queue throughout the timed window.
- To distinguish access paths, take transaction-local tuple counts for
  `public.tasks`, `idx_tasks_status_created_at` and `tasks_scheduler_queue`
  alongside the [probe's total](../../crates/hubuum-storage-postgres/src/scale_benchmark/task_scaling.sql).
  Check that their deltas sum to at most the total on every selection.
  Use separate deployments for nested plans and manual statistics changes.

Rates and latency percentiles average the per-run results. Counts and
cumulative durations sum the measured windows. These are diagnostic
workloads outside scheduler and retention acceptance testing.
