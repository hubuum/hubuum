# Decoding task checkpoints

**Four Hubuum worker processes with two slots each gave the best
balance in this workload.** The revised build completed 62.30 tasks/s
during live refill, up 5.3% from its four-process control. Increasing
to eight processes helped a preloaded queue but cut live throughput
by 25.5%. At eight, workers spent more time maintaining checkpoints
and often had no ready work to claim.

With fewer workers the cost showed up in the queue. With two
processes, opening a checkpoint took 17% less time. The APIs accepted
1.2% more replacements and returned 18.7% fewer HTTP 503s per 1,000.
Workers completed **5.1% fewer replacements per second**, and p95
time waiting for a lease rose from 20.69 to 37.55 seconds.

The [comparison data](task_checkpoint_decode.json) cover 16 deployments
with live refill and 16 preloaded queues. The control is `a3a0fcc9`.
The revision changes receipt decoding and validation. Use the
[process sizing guide](../distributed_deployment.md#sizing-hubuum-task-workers)
to choose what to test with your workload.

## Admission and completion with two workers

Two API processes served 32 clients. Two Hubuum workers each offered
two slots. The deployment reserved one of the four slots for internal
work. We seeded 10,000 protected dry-run imports. Details expired after
30 seconds and receipts after 120. Clients submitted up to 1,000
replacements per batch. Each run started with a fresh database and
recovery store.

The first two pairs gave mixed results, so we added two pairs in
reverse order. The table lists all valid runs in measurement order.
Throughput counts PostgreSQL terminal commits during seconds 120–360.
All original tasks finished before second 120. Client totals and
submission latency include the last batch, which finished up to
15.77 seconds after the cutoff.

| Run | Accepted replacements | HTTP 503s per 1,000 | Submission p95, ms | Commits/s | Ready to lease p95, s |
| --- | ---: | ---: | ---: | ---: | ---: |
| Control 1 | 15,382 | 19.89 | 1,157 | 61.75 | 22.28 |
| Revised 1 | 14,635 | 24.46 | 1,200 | 52.59 | 42.77 |
| Revised 2 | 16,635 | 16.89 | 1,043 | 60.32 | 36.97 |
| Control 2 | 16,252 | 21.66 | 1,171 | 63.00 | 9.10 |
| Revised 3 | 16,765 | 12.59 | 1,033 | 60.81 | 31.38 |
| Control 3 | 15,889 | 19.95 | 1,176 | 59.42 | 31.84 |
| Control 4 | 16,137 | 21.26 | 1,172 | 61.18 | 19.53 |
| Revised 4 | 16,384 | 14.28 | 1,051 | 59.22 | 39.08 |

The revised APIs accepted more work in three pairs. Workers completed
less work in three pairs. Across the four runs per build, clients
received 1,318 HTTP 503s for 63,660 accepted replacements on the
control and 1,084 for 64,419 on the revision. The mean of the
submission p95s fell from 1,169 to 1,082 ms.

| Seconds 120–360 | Control | Revised |
| --- | ---: | ---: |
| Successful commits/s | 61.34 | 58.23 |
| Receipts prepared across four runs | 62,048 | 62,957 |
| Receipts retired across four runs | 68,432 | 67,463 |
| Replacements ready across four runs | 62,066 | 62,919 |
| Replacements completed across four runs | 58,885 | 55,905 |
| Mean physical receipts, % of target | 83.62 | 84.92 |
| Mean tasks waiting for a lease | 677 | 1,113 |
| Prepared to ready p95, ms | 959 | 895 |
| Ready to lease p95, s | 20.69 | 37.55 |
| Lease to completion p95, ms | 84.17 | 86.95 |
| Mean time from last ready to last completion, s | 7.76 | 19.01 |

We counted each transition at its own commit. Preparing a receipt
reserves capacity. Activation makes its task ready to claim. The
mean shortfall between retired and prepared receipts fell from
1,596 to 1,127. Both sides contributed. The revised runs prepared
909 more receipts and retired 969 fewer.

Queue depth weights the number of waiting tasks by time. Latencies
follow all tasks that became ready inside the window through the final
drain. The last row uses the final two transitions of the full workload.
In every pair the gap between tasks made ready and tasks completed
was larger on the revision. The final drain took longer
in every pair. All **208,079** tasks passed activation, lease,
execution fence, completion, detail purge and receipt retirement checks.

The mean first PostgreSQL lock call for admission rose from 27.65 to
31.08 ms and for completion from 12.35 to 13.87 ms. These calls include
waiting and reading the retention header. The control and revised
completion holds averaged 3.64 and 3.75 ms after the call returned.
This is a separate lock from the checkpoint repository lock.

## Why the shorter sessions did not free the repository

The table shows the mean of the four run statistics per build during
the first expiry wave. A session opens and verifies the repository,
then selects up to 32 tickets. It can activate an already protected
prefix immediately. A remaining group needs one capture of the full
ledger and one publication before activation. A session with only
protected tickets skips both steps.

| API measurement, seconds 120–240 | Control | Revised |
| --- | ---: | ---: |
| Open per session, ms | 51.55 | 42.89 |
| Capture per publication, ms | 56.83 | 50.67 |
| Publish per publication, ms | 61.95 | 62.99 |
| Both activation phases per session, ms | 32.47 | 34.52 |
| Hold per session, ms | 187.91 | 176.60 |
| Selected tickets per session | 18.39 | 17.44 |
| New tickets per publication | 8.44 | 7.66 |
| Publications per 1,000 ready tasks | 47.18 | 49.70 |
| Publications with one to four new tickets | 48.75 | 77.00 |
| All publications | 389.25 | 415.00 |

Opening and capturing got faster in every pair. In the PostgreSQL
capture logs, decoding fell from 3.03 to 2.20 ms per MiB. Query and
transfer time stayed near 5.02 ms per MiB. The capture log and session
log each use their own completion time. One capture and its session
fell on opposite sides of a boundary.

Each revised run needed more publications per 1,000 ready tasks than
its control. Small publications grew by 28.25 per wave, more than the
net increase of 25.75. No session reached the 32-ticket limit. Larger
limits would have left the observed groups unchanged.

| Mean seconds holding the repository lock per first wave | Control | Revised |
| --- | ---: | ---: |
| API open | 22.99 | 20.43 |
| API capture | 22.14 | 21.02 |
| API publish | 24.11 | 26.07 |
| API activation | 14.48 | 16.41 |
| All API sessions including selection and close | 83.84 | 84.04 |
| Worker sweeps | 30.58 | 30.70 |
| API sessions and worker sweeps | 114.42 | 114.75 |

Opening and capturing saved 3.69 seconds per wave. Publishing and
activating took an extra 3.89 seconds. We assign whole holds when
sessions and sweeps finish, so the sums only approximate occupancy.
Over seconds 120–360, publishing averaged 64.85 and 64.76 ms per
publication. Total API hold time per ready task barely moved, from
10.62 to 10.61 ms.

The first revised run had 16 API publication phases longer than 200 ms
in seconds 120–360. Together they took 5.24 seconds, with a maximum
of 1.08 seconds. No other valid two-worker run exceeded 200 ms.
File write and sync counters also rose in that run. The counters
cover complete batches and cannot identify what delayed an individual
publication. We kept that run in every comparison.

## Scaling Hubuum workers during live refill

We held PostgreSQL at four CPUs and kept two API processes, 32 clients
and two slots per worker. The number of Hubuum worker processes varied
from one to eight. The [diagnostic driver](task_scaling.md#start-with-the-shared-expiry-wave)
now accepts a worker count and follows ready tasks through completion.
The tables show means of the per-run measurements in seconds 120–360,
including the two-worker deployments above. The one- and eight-process
rows have only one observation per build.

| Processes | Runs per build | Control tasks/s | Revised tasks/s | Control queue p95, s | Revised queue p95, s | Revised time with empty queue |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 32.21 | 32.70 | 196.20 | 192.97 | 0.00% |
| 2 | 4 | 61.34 | 58.23 | 20.69 | 37.55 | 0.80% |
| 4 | 2 | 59.16 | 62.30 | 0.54 | 0.55 | 27.13% |
| 8 | 1 | 45.94 | 46.44 | 0.09 | 0.09 | 65.58% |

With one process, some initial tasks were still running. Of 7,730
control and 7,847 revised commits in this window, 4,372 and 4,325
finished original tasks. Replacement throughput alone was 13.99
and 14.68/s. All commits in the other rows finished replacements.
The queue p95 measures the time from ready to lease for tasks made
ready during the window.

At four processes we repeated the pair in reverse order. The revision
improved completion throughput in both pairs, from 58.65 to 63.76
and from 59.68 to 60.84 tasks/s. The APIs accepted 30,354 replacements
against 29,983 and returned 15.85 HTTP 503s per 1,000 against 19.94.
The faster build for accepted replacements changed between pairs.

### Where the extra processes spent time

Each process runs [retention maintenance](../../src/tasks/worker/cleanup.rs).
These sweeps share the checkpoint repository with API publishers.
The table shows run averages for seconds 120–360.
A manifest records a group of tasks or outputs selected for purge.

| Revised build | Two processes | Four processes | Eight processes |
| --- | ---: | ---: | ---: |
| Worker sweeps | 109 | 165.5 | 259 |
| Sweeps with zero or one pending manifest | 51.25 | 106.5 | 201 |
| Repository hold for those sweeps, s | 19.64 | 35.45 | 78.21 |
| Repository hold for all sweeps, s | 63.25 | 74.33 | 111.45 |
| Repository hold for API sessions, s | 166.37 | 156.03 | 119.65 |
| Manifests removed | 234.75 | 242 | 236 |
| Tasks made ready per second | 65.54 | 62.32 | 46.40 |
| Physical receipts, % of target | 84.92 | 69.64 | 53.99 |

Between four and eight processes the number of sweeps with larger
groups barely changed, from 59 to 58. Sweeps with at most one
manifest used an extra **42.76 seconds** per window. They can still
protect pending admissions, repair checkpoints or retire receipts.

Across all sweeps, selecting pending admissions and expired receipts
took 18.49 seconds at eight processes, up from 6.84 at four. Preparing
purges rose from 9.35 to 16.13 seconds. Workers selected 1,930 pending
admissions, up from 1,188.5. The control followed the same pattern.
Total worker hold time rose from 75.49 to 103.64 seconds and
throughput fell by 22.4%.

At eight processes the revised workers reached all 15 ordinary leases,
but an empty queue left little room to improve steady throughput by
claiming faster. The p95 from lease to completion rose from 132 to
230 ms. Across all 16 live runs, **390,400** tasks completed and
passed detail purge and receipt retirement checks.

### Connection limits

We raised PostgreSQL `max_connections` from 100 to 160 for both
eight-process runs. The per-process pool size, CPU and memory quotas
stayed fixed. Two APIs and eight task workers can use up to
[106 connections](../distributed_deployment.md#capacity-planning)
before counting the observer and clients. During refill, spot checks
counted 101 connections on the revision and 103 on the control,
excluding the diagnostic query itself. Both included 18 listeners.
These samples give lower bounds on peak usage.

## Scaling Hubuum workers with a full queue

One API seeded 5,000 protected imports of one collection each before
the workers started. No details or receipts expired. Two runs per
build and process count gave the following means. The faster build
changed with the run order at both four and eight processes.

| Processes | Ordinary slots | Control tasks/s | Revised tasks/s | Control whole drain/s | Revised whole drain/s | Control completion p95, ms | Revised completion p95, ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 46.38 | 47.42 | 45.99 | 46.75 | 3.31 | 3.29 |
| 2 | 3 | 105.15 | 100.87 | 104.55 | 100.20 | 4.66 | 5.18 |
| 4 | 7 | 171.92 | 173.93 | 164.23 | 168.74 | 10.05 | 9.82 |
| 8 | 15 | 187.53 | 186.92 | 175.98 | 174.17 | 47.04 | 47.72 |

The [worker reader](../../tests/python/support/task_scaling.py) times
2,500 commits from the 40th percentile to just before the 90th.
All workers must have registered, every worker must contribute and
the queue must stay nonempty. The whole drain runs from the first
scheduler call to the last successful commit. Completion latency runs
from the first completion lock request to commit.

**Eight processes beat four on both builds in both passes.** On the
revision, doubling from four to eight gained 7.5% in the timed window
and 3.2% over the whole drain. The mean completion lock call rose
from 1.87 to 30.24 ms, while the mean hold rose from 3.68 to 4.38 ms.
Writers held the lock for 84% of the timed interval at eight processes.
Claim request to completion p95 rose from 42.59 to 91.60 ms.
Each revised worker at eight processes finished between 299 and 321
of the 2,500 timed tasks per run.

All 16 valid runs reached their ordinary slot limits. The 80,000
imports passed preparation, activation, lease, execution fence and
completion checks. The clients also verified 8,000 duplicates and
8,000 conflicts. Seeding returned no HTTP 503s.

## What changed

The [admission measurements](task_admission_contention.md#where-to-look-next)
showed that API checkpoint sessions and worker sweeps held the
repository lock for about 115 seconds of the first 120-second expiry
wave. Opening a checkpoint and capturing its successor both decode
the task ledger. The previous reader re-encoded every receipt solely
to check that it fit in 1,024 bytes.

The [receipt validator](../../crates/hubuum-storage-core/src/task_retention/record.rs)
now uses a conservative **878-byte upper bound** for a receipt without
archive scope. The widest shape has 379 bytes of JSON framing. Four
UUIDs, two 64-character digests, three UTC timestamps, two revisions,
two durations and the longest applicable labels add at most 499 bytes.
The values use a closed vocabulary or validated fixed-width formats.
Receipts with archive scope still pass through the bounded writer.
Callers that request an exact encoded length still get one.

Two temporary hash sets detect duplicate task and generation IDs
after the policy has bounded their sizes. Generation checks include
erased keys. The receipt vector still defines canonical submission
order. Digest serialization borrows the validated string.

The change is internal to `hubuum-storage-core`. It preserves the
storage contract, checkpoint format and 1,024-byte reservation.
Readers still check the on-disk files and authenticate the canonical
payload. Writers still check the current revision, sync and read back
the new checkpoint, publish the new HEAD and verify it independently.
Session ordering, execution fences, admission deadlines and recovery
rules are unchanged.

## Isolated receipt costs

The native release probe used 10,000 synthetic import receipts
for 32 principals. Half had finished and half could still execute.
Each figure is the median of four run medians in milliseconds. Each
run rotated method order, discarded five warmups and timed 30 rounds.
The two builds alternated first position.

| Work for 10,000 receipts | Control | Revised |
| --- | ---: | ---: |
| Decode the task control state | 15.33 | 9.53 |
| Decode just the receipt vector | 14.21 | 9.25 |
| Check the decoded state | 1.18 | 0.25 |
| Encode the task control state | 6.37 | 6.08 |
| Request exact receipt lengths | 4.38 | 4.14 |

The timings overlap. Decoding the task control state includes vector
decoding, validation and dropping the result. All three builds of the
probe, including a fresh consumer on Rust 1.88, wrote identical
7,359,406-byte states. Every receipt's reported length matched its
compact JSON encoding.

The [maximum-width tests](../../crates/hubuum-storage-core/src/task_retention/size_tests.rs)
compare actual bytes with the bound across task kinds, fingerprint
versions, outcomes, side effects and wide timestamps. The
[identity tests](../../crates/hubuum-storage-core/src/task_retention/tests.rs)
exercise duplicate tasks and generations across distinct submissions,
reserved generations and digest encoding in map keys.

## What to test next

Keep the four-process result separate from the two-process regression.
Decoding costs fell, but this change alone cannot guarantee better
throughput. For continuous refill, test whether workers can share a
maintenance schedule across processes. Start by measuring how many
sweeps find only a small purge group and how often another process
has just published. Check the effect on expiry lag, pending admissions
and recovery after a worker stops.

Keep the [publisher's bounded selection](../task_retention.md#checkpoint-publication),
per-ticket activation checks, execution fencing and durable recovery
in place. Compare four and eight processes on both the live and
preloaded workloads. Track queue wait and completions alongside
time spent holding the repository lock.

[Coordinating worker sweeps](task_sweep_coordination.md) follows up on
these measurements with a shared pause between cleanup passes.

## Excluded attempts

We retained the failed attempts separately. We repeated the timing
and startup failures with the same settings. The eight-process live
comparison needed a higher database connection limit. We included
every valid run.

- In one additional two-worker deployment, all 25,482 tasks completed
  and passed cleanup. The timing reader rejected an insert timestamp
  249 microseconds before its lock call returned, about 333 seconds
  into the run. We repeated revised run 4.
- In one revised two-process backlog test, PostgreSQL recorded a claim
  commit 145 microseconds before its execution fence finished. The
  reader rejected the trace despite all 5,000 tasks succeeding.
- In one control backlog test with eight processes, the last worker
  needed 43 startup attempts over 15.3 seconds. Registration finished
  after 2,556 commits, past the 2,000-commit cutoff. We already used
  the maximum seed. We repeated the run at 5,000 tasks and kept the
  same cutoff.
- The first eight-process live attempt stopped when the status
  command timed out acquiring a database connection. Its database
  had a 100-connection limit. The failed attempt has no complete
  timing window. Both measured builds use the higher limit above.

## Reproduction

Start at `a3a0fcc9` with the
[shared expiry setup](task_scaling.md#start-with-the-shared-expiry-wave).
The revised image adds only the storage-core changes described above.
Use the updated [diagnostic driver](../../tests/python/integration/task_retention.py)
for both builds. We replayed the original two-worker runs through the
new reader and checked that the existing aggregate measurements matched.
Both images use the same migration and release build with both TLS
features. See the [measurements](task_checkpoint_decode.json) for
image IDs, patch digest, configuration, per-run totals and timing
distributions. Keep individual task traces and credentials private.

Each deployment used a fresh PostgreSQL 18.7 database with four CPUs
and 4 GiB of memory on a 14-CPU Docker VM. Each application container
had two CPUs, 512 MiB and a main pool of eight connections. The live runs
used container snapshots and periodic sampling without host metrics.
They are diagnostic runs outside P6 acceptance.

Use new output directories for each run. Run the control, the revision,
the revision again and finally the control. Repeat those four runs
with the build order reversed. To change the number of workers, add
`--worker-processes` with one of `1`, `4` or `8` to `task-retention`.

```bash
image=hubuum-server:task-785-ledger
out=target/ledger-live-1
python3 -I -S tests/python/run.py integration task-retention \
  --trace-retention-locks --image "$image" --profile shared \
  --container-snapshots --sample-checkpoint-sessions \
  --scale-binary target/release/hubuum-scale-benchmark \
  --refill-max-batch 1000 --timeout 3600 --steady-seconds 360 \
  --output-directory "$out"
python3 -I -S tests/python/run.py integration task-scaling \
  --retention-run "$out/run-1" --output-directory "$out-analysis"
```

For the extra live runs, use four processes in both build orders,
then one process with the control first and eight with the revision
first. Each command needs a new output directory.

Use the [backlog setup](task_scaling.md#scale-worker-processes-with-a-backlog)
separately. Run eight, four, two and one process with the control
first at each count. Reverse both orders on the repeat.

```bash
python3 -I -S tests/python/run.py integration task-scaling \
  --image "$image" --worker-processes 8 --slots 2 --seed 5000 \
  --workload small --runs 1 --output-directory target/ledger-workers-8
```
