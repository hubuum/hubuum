# Coordinating worker sweeps

**Four Hubuum worker processes with two slots each were fastest during
live refill.** They averaged 62.25 completions/s with the shared pause.
Eight workers gained 10.2% over their own control, reaching 52.35/s.
They still ran out of ready tasks 61% of the time.

At eight workers the APIs returned 78% fewer HTTP 503s per 1,000
accepted replacements. The tradeoff was longer waits for cleanup.
Receipt deletion p95 rose from 2.38 to 3.79 seconds past expiry.
At two workers, clients submitted work faster than workers could
finish it. Queue wait p95 rose from 30.50 to 48.35 seconds.

The [comparison data](task_sweep_coordination.json) include two runs
per build at each process count in each workload. Use the
[process sizing guide](../distributed_deployment.md#sizing-hubuum-task-workers)
to decide which workload best matches your deployment.

## Scaling during live refill

Two API processes served 32 clients while workers claimed tasks,
finished imports and retired expired receipts. Each table compares
the previous per-process pause with the shared pause. Rates count
commits over the same 240 seconds. All worker counts refer to
Hubuum processes. PostgreSQL had four CPUs throughout.

| Workers | Pause | Commits/s | Accepted per run | HTTP 503s per 1,000 | Prepared to ready p95, ms | Queue wait p95, s | Empty queue |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Per process | 32.58 | 9,211 | 0.98 | 530 | 194.72 | 0.00% |
| 1 | Shared | 31.98 | 9,127.5 | 0.33 | 508 | 198.28 | 0.00% |
| 2 | Per process | 60.57 | 16,542 | 14.30 | 873 | 30.50 | 0.79% |
| 2 | Shared | 59.07 | 16,753.5 | 10.03 | 823 | 48.35 | 0.86% |
| 4 | Per process | 62.07 | 15,534 | 17.38 | 857 | 0.51 | 29.42% |
| 4 | Shared | 62.25 | 15,465 | 16.81 | 860 | 2.14 | 22.45% |
| 8 | Per process | 47.50 | 11,988 | 28.57 | 922 | 0.08 | 66.96% |
| 8 | Shared | 52.35 | 13,118.5 | 6.17 | 812 | 0.09 | 60.90% |

The two four-worker pairs went in opposite directions. In the first,
throughput fell from 63.52 to 58.88/s. Preparation alone took 15.15
seconds under the repository lock on the revised build, and queue
wait p95 reached 3.92 seconds. In the reverse pair, throughput rose
from 60.62 to 65.62/s and the revised preparation time was 8.13
seconds. The small difference between averages gives little evidence
of a throughput change at four workers.

Both eight-worker pairs improved, from 46.40 to 54.25/s and from
48.60 to 50.46/s. Clients saw 685 HTTP 503s for 23,976 replacements
on the control and 162 for 26,237 on the revision. The mean of the
submission p95s fell from 1,321 to 1,070 ms.

At two workers both pairs accepted more replacements and finished
fewer in the window. The average number of tasks ready but waiting
for a lease grew from 970 to 1,522. With just three ordinary slots,
the extra admissions mainly increased the backlog.

In the one-worker runs, more than half the completions came from
the original seed. The original tasks accounted for 9,103 completions
across the controls and 8,906 across the revised runs.
With two or more workers all original tasks had finished by second
120. Across the 16 live runs, all 375,479 tasks succeeded and passed
cleanup verification. Another 80,000 tasks completed in the preloaded
comparisons.

## Time under the repository lock

The change affected how often workers entered an authenticated
session. It did little to change the combined time workers and API
admissions spent holding the repository lock. At eight workers,
maintenance held the lock for 26.02 fewer seconds per window and
admission held it for 25.57 more. The number of API sessions publishing
new tickets rose from 498 to 599 per window. Sampled session counters,
which also include brief deferrals, put worker lock time at 113.24 and
87.79 seconds.

| Workers | Pause | Sweeps per run | At most one manifest | Worker hold, s | API hold, s | Receipt lag p95, s | Detail lag p95, s |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Per process | 295 | 226 | 97.94 | 92.79 | 1.32 | 3.64 |
| 1 | Shared | 282.5 | 214.5 | 93.42 | 97.07 | 1.46 | 3.62 |
| 2 | Per process | 115.5 | 59.5 | 64.22 | 165.34 | 5.18 | 6.92 |
| 2 | Shared | 95.5 | 39.5 | 56.65 | 172.61 | 5.69 | 7.44 |
| 4 | Per process | 152 | 89 | 72.32 | 157.83 | 5.48 | 6.80 |
| 4 | Shared | 128 | 64 | 70.19 | 159.97 | 6.47 | 5.48 |
| 8 | Per process | 278.5 | 218 | 114.57 | 116.76 | 2.38 | 3.08 |
| 8 | Shared | 187 | 122.5 | 88.55 | 142.32 | 3.79 | 4.53 |

Across the two eight-worker controls, 210 of 499 consecutive sweeps
by different workers began less than 90 ms after the previous sweep
finished. With coordination, none of 303 did. We also saw no such
gaps at two or four workers with coordination. One worker has no
peer to defer.

At eight workers, mean time per sweep grew from 411 to 474 ms.
During the same 240 seconds, workers retired 15,338 receipts on
average, up from 14,883. The difference between retirements and
new preparations fell from 3,481 to 2,775. The revised build held
59.5% of the target receipt count on average, up from 54.6%.
The longest receipt deletion lag in those two revised runs was
10.47 seconds. In the slower cleanup run, 477 due receipts still
awaited deletion at second 360. All were gone by the final check.

## Scaling with a preloaded queue

We queued 5,000 protected imports, each with a single collection,
before starting workers. No clients submitted replacements and no
details or receipts expired. We timed the middle 2,500 completions,
from 40% through 90% of the drain. Every worker had registered by
the start of the window and every worker contributed. The ready
queue stayed nonempty. Whole-drain throughput covers the first
scheduler call through the final commit.

| Workers | Ordinary slots | Control tasks/s | Shared tasks/s | Control whole drain/s | Shared whole drain/s | Shared completion p95, ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 45.35 | 45.89 | 45.73 | 45.84 | 3.30 |
| 2 | 3 | 104.24 | 101.67 | 104.74 | 103.04 | 5.27 |
| 4 | 7 | 158.17 | 169.35 | 151.32 | 165.04 | 9.48 |
| 8 | 15 | 186.35 | 178.37 | 172.50 | 169.92 | 46.14 |

At one and two workers the faster build changed with the run order.
Four workers improved by 7.1% over the control in the timed window.
Eight regressed by 4.3% against their own control. Both effects
appeared in both build orders. At eight workers, the share of the
window covered by maintenance holds fell from 93% to 64%. Transaction
timings show why freeing the repository lock alone is insufficient.

On the revised build, going from four to eight workers raised
throughput 5.3% in the middle of the drain and 3.0% overall.
PostgreSQL writers held the retention lock for 84% of the window
at eight, up from 64% at four. The mean completion lock call grew
from 1.86 to 28.93 ms. Completion p95 covers the whole interval
from the first lock request through commit. A worker waiting to
commit still holds an active lease.

## Where workers still wait

With four processes the revised APIs made an average of 14,943 tasks
ready during the window. Workers finished 14,941. At eight, the APIs
made 12,567 ready and workers finished 12,565. The extra workers
polled an empty queue more often and waited longer to commit.

| Shared pause, seconds 120–360 | Four workers | Eight workers |
| --- | ---: | ---: |
| Mean ready queue depth | 29.79 | 1.52 |
| Time with no ready tasks | 22.45% | 60.90% |
| Successful polls | 14,940 | 12,570 |
| Empty polls | 9,421 | 23,527 |
| Time with at least one empty poll holding its lock | 14.16% | 37.70% |
| Completion lock call p95, ms | 90.53 | 180.10 |
| Admission lock call p95, ms | 126.69 | 184.22 |
| Lease to success p95, ms | 134.37 | 220.17 |

Empty polls take compatible locks and can overlap each other and
writers. These times do not establish how much work a faster empty
poll would save. The next test should count how many workers wake
for each newly ready group, especially when one or two tasks become
ready. Compare fewer redundant polls with the current wakeups while
keeping the periodic recovery scan, lease checks and execution fences.
Measure ready-to-lease delay as well as throughput so a quieter worker
cannot hide a missed wakeup.

## How the pause works

The [previous comparison](task_checkpoint_decode.md#what-to-test-next)
found that adding worker processes increased time spent maintaining
the same checkpoint. Each process already slept between productive
passes. Another process could acquire the file lock as soon as its
peer released it and start a new pass.

After a successful protected sweep, the worker now records a retry
time in the existing `LOCK` file before releasing its exclusive lock.
A peer that acquires the lock during this interval checks the hint
and releases the lock before opening the checkpoint. It follows
the same retry schedule as a busy publisher. The active worker poll
interval caps the shared pause at 100 ms. Applying new runtime
settings wakes maintenance and updates the cap on the next pass.

The [scheduling record](../../src/services/deletion_recovery/repository.rs)
has an eight-byte tag and an eight-byte time. Only an empty file or
a recognized record can receive a new hint. Older builds ignore it.
A missing, damaged or stale hint cannot authorize work or prove a
checkpoint exists. Even a plausible future timestamp can only defer
an attempt within the reader's own retry budget. If the worker
exits, another worker can resume without waiting for an owner to
release a lease. Admission, status, recovery and administrator
operations ignore the hint.

The [worker](../../src/services/deletion_recovery/task_receipts.rs)
still authenticates each session that proceeds, checks exact tickets
and reads back the protected result before stamping the hint.
The database transactions, execution fences and recovery format
are unchanged. The [regression tests](../../src/services/deletion_recovery/task_receipts/tests.rs)
cover a failed pass, a worker exit, invalid checkpoint data, unrelated
file contents and an interrupted idle timer.

## Discarded approach and excluded attempts

We first stored the pause as the modification time of `LOCK`. The
Docker bind mount rounded explicit timestamp updates to whole
seconds. In one eight-worker pair we counted 71 gaps below 90 ms
on the control and 97 with the timestamp. Throughput fell from
51.66 to 49.40/s. We discarded that approach. A further run
completed all 22,547 tasks but the recorded fence start preceded
the lease update by 625 microseconds.

We repeated four deployments of the final build without relaxing
the checks. The [data](task_sweep_coordination.json) keep these
attempts separate from the comparisons.

- In two eight-worker runs with 22,926 and 22,875 tasks, a fence
  end time preceded its start by 91 and 160 microseconds respectively.
  Both completed cleanup verification.
- In another eight-worker run the observer reported a PostgreSQL
  query failure. The trace contains 23,599 successes, detail removals
  and receipt retirements. No final verification file survived, so
  we cannot verify that drain or identify the failing query.
- In a two-worker run with 26,736 tasks, a retention lock call ended
  83 microseconds before it started. Cleanup passed. The reader
  marked the affected lock window unavailable.

With two runs per build and repeated timing failures, use these
results to select follow-up tests. They cannot establish a guaranteed
throughput gain or exclude a regression on other deployments.

## Measurement

The control is `d6b80aac`. We ran the control first in pair A and
the revision first in pair B at every worker count. The production images
use both TLS features and the same PostgreSQL migration, capacity
policy and diagnostic
[probe](../../crates/hubuum-storage-postgres/src/scale_benchmark/task_scaling.sql).
Each deployment started with fresh PostgreSQL 18.7 and recovery stores.
The database had four CPUs and 4 GiB on a 14-CPU Docker VM. Each Hubuum
process had two CPUs, 512 MiB and eight main pool connections. The
eight-worker live runs allowed 160 PostgreSQL connections. Smaller
live deployments used 100. Each worker registered two execution slots.
The deployment reserved one slot for internal work.

For [live refill](task_scaling.md#start-with-the-shared-expiry-wave), two
API processes served 32 clients. We seeded 10,000 dry-run imports and
replaced expiring receipts in batches of up to 1,000. Details expired
after 30 seconds and receipts after 120. We used container snapshots
and sampled checkpoint sessions without host metrics. These diagnostic
runs do not qualify for [P6 acceptance](task_retention_measurement.md).

- We count successful PostgreSQL commits during seconds 120–360.
  The replacement totals, retries and submission latency cover the
  entire refill, including any last batch that ran past second 360.
- For activation and lease waits, we follow tasks that became ready
  in the window until they received a lease. Queue depths include
  work that was already waiting when the window opened.
- For expiry lag, we use the deadline recorded by the delete trigger
  and the commit of the transaction that deleted the row. We follow
  all deadlines in the window through the final drain. The observer
  also verifies absence separately. Its sampling interval adds delay.
- We assign each protected sweep's full hold to the window where it
  finished. To estimate the gap between workers, subtract the current
  hold from its completion log time, then subtract the preceding
  completion time. Only adjacent sweeps by different processes count.
  We use 90 ms for the comparison to leave room for log timing around
  the 100 ms boundary. A sweep can recover pending admissions or
  retire receipts even if it sees no purge manifests.
- Runs have equal weight. We average per-run p95s and pool HTTP 503
  counts per 1,000 accepted replacements.

## Reproduction

Build both revisions with the same release flags. Use the same
`hubuum-scale-benchmark` binary and give every deployment a fresh output
directory. Run one deployment at a time. Keep task traces, credentials
and recovery stores private. For each process count, run the control,
the revision twice and then the control. We tested live refill at eight,
four and two processes, then the first pair at one. We ran the
preloaded queues before the second one-worker pair. For the preloaded
runs, use eight, four, two and one worker with the control first,
then reverse both the build and process order.

```bash
cargo build --locked --release -p hubuum-scale-benchmark
docker build --build-arg CARGO_BUILD_JOBS=4 \
  --build-arg 'CARGO_BUILD_FLAGS=-F tls-rustls -F tls-openssl --locked --release' \
  --tag hubuum-server:task-785-coordinated .

image=hubuum-server:task-785-coordinated
out=target/sweeps-live-8
python3 -I -S tests/python/run.py integration task-retention \
  --worker-processes 8 --trace-retention-locks --image "$image" \
  --profile shared --container-snapshots --sample-checkpoint-sessions \
  --scale-binary target/release/hubuum-scale-benchmark \
  --refill-max-batch 1000 --timeout 3600 --steady-seconds 360 \
  --output-directory "$out"
python3 -I -S tests/python/run.py integration task-scaling \
  --retention-run "$out/run-1" --output-directory "$out-analysis"
```

Use the [preloaded queue](task_scaling.md#scale-worker-processes-with-a-backlog)
separately. Keep two slots per worker and vary the number of worker
processes in both experiments.

```bash
python3 -I -S tests/python/run.py integration task-scaling \
  --image "$image" --worker-processes 8 --slots 2 --seed 5000 \
  --workload small --runs 1 --output-directory target/sweeps-backlog-8
```
