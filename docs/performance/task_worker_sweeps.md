# Worker cleanup and ordered receipt comparison

[Issue #785](https://github.com/hubuum/hubuum/issues/785) tracks how many tasks
can finish and become ready while cleanup is running. The
[previous measurement](task_checkpoint_sessions.md#which-processes-held-the-lock)
found a mean worker hold of 906 ms. API publishers have one second to
acquire that same repository lock. We measured which parts of a cleanup
pass take the most time, and tested a change to the way checkpoints are
compared during publication and recovery.

**Keep the ordered comparison on the issue branch.** Checking 10,000
unchanged receipts fell from 1.824 ms to 0.124 ms in isolation.
The binary skip also avoided the cost of scanning thousands of new
entries to find one old receipt. The change needs no migration.

**There was no consistent improvement during cleanup.** In the first
pair the candidate accepted 488 fewer replacements and needed 155 more
retries. Reversing run order gave 209 more replacements and 72 fewer
retries. All four runs drained. In every first expiry wave, even the
upper bound on new reservations fell short of physical retirements.
Sustained operation at 10,000 receipts remains unqualified.

**Why we tested smaller worker cleanup passes.** During refill, all 55
passes with five to eight pending batches held the repository lock for
more than a second. Just one of 163 passes with up to two did. A
[three-batch trial](task_cleanup_batches.md) tests whether APIs get
more chances to publish without building a backlog.

## The comparison

The current checkpoint and its proposed successor contain strictly
ordered, unique submission identities. Construction, replay and mutation
maintain that invariant. The control looks up each old receipt in the
new ledger by binary search and copies each match before checking that
only its outcome may have changed.

The candidate consumes matching entries in order. When new entries
precede an old key, a binary search skips just that prefix of the remaining
list. A greater key stays available for the next old receipt. The comparison
borrows unchanged receipts. A changed outcome is valid only when the
previous outcome allowed execution. It still checks every
immutable field, generation, expiry floor and erased-key reservation.
Only an independently authenticated successor can use the existing
recovery rules for missing generations.

Both builds retain the same publisher, three checkpoint formats, lock
scope, deletion budgets, scheduler reservations, status priority and
deadlines. There is no new runtime selection, storage API or migration.

## Reading worker timings

The diagnostic enables the [worker sweep event](../../observability/runbooks/task-queue.md#investigating-a-long-cleanup-pass)
on both workers. A monotonic clock starts at acquisition of the repository
lock and stops after closing it. The eight consecutive intervals include
database waits, scheduling and blocking I/O. The event is emitted after
release. Assign the whole interval to the window in which the worker
logged its completion. Failed sweeps, busy attempts and administrator
commands are outside the sample.

`initial_us` includes the first capture and publication. `protect_us`
includes receipt expiry and its acknowledgement, which can also protect
prepared purge intents. When only purges are pending it includes their
publication. `complete_us` includes publication of completed removals and
the final checks. These three durations can each include the cost of
reading the full database ledger. They overlap the existing publisher
counters. Use those counters separately to inspect encoding and I/O.

The [aggregate report](task_worker_sweeps.json) contains no task, worker
or principal identities. Worker numbers refer to positions in the fixture.
Keep individual event logs and native workloads on the measurement host.

## Isolating the receipt comparison

We timed `TaskControlState::covers` in an optimized local Rust harness
on Apple Silicon. Both snapshots held the same policy, lineage and epoch
and had consecutive revisions. One synthetic principal submitted canonical
import receipts with ascending fixed-width hexadecimal keys. Each new
ledger contained the indicated number of entries.

The first two cases used identical keys in both ledgers. For settlement
we changed the outcome of every hundredth entry, starting with the first,
from `MayExecute` to `RecoveryUnknown`. The sparse case had a single old
receipt matching the last entry in the successor. No database calls or
checkpoint encoding were timed.

We prepared each input once, checked that it was accepted and timed
300,000 divided by ledger size calls with both arguments passed to
`std::hint::black_box`. Each table entry is the median of 12 process
averages, in microseconds. All six execution orders ran twice.

| Successor entries | Old receipts | Control | Linear scan | Ordered with binary skip |
| ---: | --- | ---: | ---: | ---: |
| 32 | All unchanged | 2.541 | 0.375 | 0.398 |
| 32 | Settlement | 2.441 | 0.408 | 0.434 |
| 32 | One at the end | 0.093 | 0.107 | 0.074 |
| 1,000 | All unchanged | 137.518 | 11.703 | 11.906 |
| 1,000 | Settlement | 136.429 | 12.173 | 12.337 |
| 1,000 | One at the end | 0.158 | 2.291 | 0.144 |
| 10,000 | All unchanged | 1,824.128 | 128.486 | 123.659 |
| 10,000 | Settlement | 1,784.798 | 127.433 | 127.219 |
| 10,000 | One at the end | 0.243 | 26.319 | 0.225 |

A linear scan was expensive when almost every key was new. The ordered
comparison avoids that cost. The sparse case at 10,000 entries times only
30 calls per process. Sub-microsecond differences in that row are too
small to rank the control and the ordered implementation reliably.

A separate build from the two commits repeated the same experiment
while the host was running other checks. At 10,000 unchanged entries the
control took 1.913 ms and the ordered comparison took 0.129 ms. Both sets
of local timings are diagnostic. Use the service runs to assess retries.

The isolated saving is a few milliseconds for a full comparison at
10,000 entries. A successful cleanup pass can include several checkpoint
operations. The service measurements below capture what clients saw.

## Concurrent cleanup and admission

We ran the control first in pair 1 and the ordered build first in pair 2.
Each run used a fresh database and a fresh checkpoint directory. We kept
other builds, tests and measurements off the host during these runs.
The shared results use PostgreSQL 18.7 on Linux ARM64 in Docker Desktop.

| Build | Seed s | Refill | HTTP p95 ms | 503 retries | Detail p95 s | Receipt p95 s | Drain s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Control 1 | 89.18 | 12,789 | 1496 | 448 | 11.07 | 12.08 | 555.2 |
| Ordered 1 | 80.01 | 12,301 | 1573 | 603 | 9.67 | 10.18 | 551.5 |
| Control 2 | 90.52 | 12,059 | 1560 | 679 | 9.80 | 11.35 | 525.6 |
| Ordered 2 | 83.29 | 12,268 | 1580 | 607 | 9.88 | 11.01 | 541.4 |

Seed time covers the first 10,000 requests. The refill counts include
the last batch, even when it finished beyond the six-minute cutoff.
HTTP p95 includes retries of fresh refill requests. Detail and receipt
p95 measure the lag from expiry to verified removal for deadlines during
the six minutes. Drain time starts at observer startup, after seeding,
and ends at verification of the last removal.

The two candidate runs differed by only 33 replacements. The controls
differed by 730. Retries per thousand replacements rose from 35.0 to
49.0 in pair 1 and fell from 56.3 to 49.5 in pair 2. With two runs per
build we cannot distinguish a small service improvement from run-to-run
variation.

### Initial load before cleanup

All four initial loads completed without retries. We summed the two
API processes' successful timers during seeding. The hold includes
publication and activation. One hold can include two activation groups.

| Build | HTTP p95 ms | Holds | Held s | Publish s | Activation groups | Activate s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Control 1 | 457 | 573 | 85.99 | 34.72 | 1,140 | 34.96 |
| Ordered 1 | 405 | 570 | 76.84 | 35.32 | 1,137 | 25.00 |
| Control 2 | 466 | 576 | 87.25 | 35.16 | 1,146 | 35.73 |
| Ordered 2 | 420 | 566 | 80.12 | 35.39 | 1,128 | 28.39 |

The ordered builds completed the initial load 10.3% and 8.0% sooner.
Both spent less time activating admissions. The ordered comparison runs
during publication, outside the activation timer. Publication time was
slightly higher in both pairs. The timers do not establish that faster
receipt comparison caused the reduction in seed time.

### During the expiry wave

We count new reservations and physical retirements within each window.
The [bounds](task_scaling.md#start-with-the-shared-expiry-wave)
reflect uncertainty between observations. The minimum gap is the lower
retirement bound minus the upper admission bound. Occupancy is the mean
observed receipt count divided by the target of 10,000. Completions in
this table count only the original tasks that finished within the window.

| Build and window | New receipts | Retired | Minimum gap | Mean occupancy | 503s | Seed completions |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Control 1, 120–240 s | 6,018–6,372 | 8,649 | 2,277 | 85.0% | 213 | 1112 |
| Ordered 1, 120–240 s | 5,930–6,301 | 8,540–8,647 | 2,239 | 83.5% | 276 | 1156 |
| Control 2, 120–240 s | 5,868–6,055 | 8,831–8,875 | 2,776 | 83.0% | 294 | 921 |
| Ordered 2, 120–240 s | 5,891–5,999 | 8,484–8,776 | 2,485 | 83.9% | 315 | 1187 |
| Control 1, 120–360 s | 11,884–12,789 | 13,532–13,726 | 743 | 81.4% | 420 | 1112 |
| Ordered 1, 120–360 s | 11,795–12,301 | 13,608–13,704 | 1,307 | 79.9% | 536 | 1156 |
| Control 2, 120–360 s | 11,945–12,055 | 14,235–14,449 | 2,180 | 77.8% | 665 | 921 |
| Ordered 2, 120–360 s | 11,728–12,268 | 13,662–13,961 | 1,394 | 80.2% | 594 | 1187 |

In each pair the first-wave admission ranges overlap. Both candidate
runs had more 503 responses in that window. All 10,000 original tasks
had reached a terminal state by second 240 in every run. The largest
gap between occupancy samples over seconds 120–360 was 4.04 seconds.

The higher occupancy of Ordered 2 over seconds 120–360 deserves care.
Even its maximum retirement count was 274 below the minimum for Control 2.
The new reservation ranges overlap. More receipts stayed in the system
partly because fewer left.

### Time under the worker lock

Each row counts successful cleanup passes. The last column counts holds
strictly longer than the one-second API acquisition budget.

| Build and window | Passes | Total s | Mean ms | Median ms | p95 ms | Max ms | Over 1 s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Control 1, 120–240 s | 34 | 32.10 | 944 | 964 | 1412 | 1593 | 13 |
| Ordered 1, 120–240 s | 38 | 34.39 | 905 | 946 | 1325 | 1515 | 17 |
| Control 2, 120–240 s | 46 | 39.43 | 857 | 850 | 1400 | 1533 | 15 |
| Ordered 2, 120–240 s | 44 | 37.66 | 856 | 860 | 1394 | 1534 | 14 |
| Control 1, 120–360 s | 66 | 59.83 | 907 | 962 | 1412 | 1593 | 24 |
| Ordered 1, 120–360 s | 73 | 64.11 | 878 | 903 | 1391 | 1670 | 25 |
| Control 2, 120–360 s | 91 | 75.98 | 835 | 850 | 1400 | 1548 | 26 |
| Ordered 2, 120–360 s | 82 | 70.03 | 854 | 860 | 1353 | 1534 | 24 |

The first-wave phase shares below are percentages of total hold time
over seconds 120–240. The slow subset includes only passes above one
second. The [runbook](../../observability/runbooks/task-queue.md#investigating-a-long-cleanup-pass)
defines all eight intervals.

| Build and sample | Open | Select | Initial | Activate | Prepare | Protect | Purge | Complete |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Control 1, all | 6.2 | 3.0 | 18.2 | 6.9 | 26.4 | 14.3 | 15.0 | 10.0 |
| Control 1, slow | 5.1 | 1.7 | 14.0 | 3.4 | 33.1 | 11.2 | 21.5 | 9.9 |
| Ordered 1, all | 6.2 | 3.7 | 19.9 | 7.3 | 23.7 | 16.4 | 13.7 | 9.3 |
| Ordered 1, slow | 5.4 | 2.9 | 17.4 | 5.2 | 27.2 | 12.8 | 18.7 | 10.4 |
| Control 2, all | 7.0 | 3.2 | 19.6 | 7.9 | 23.6 | 15.5 | 12.7 | 10.5 |
| Control 2, slow | 5.3 | 3.0 | 14.6 | 5.1 | 30.1 | 11.3 | 20.3 | 10.4 |
| Ordered 2, all | 6.6 | 4.3 | 19.2 | 8.0 | 23.6 | 15.9 | 12.9 | 9.4 |
| Ordered 2, slow | 5.0 | 2.6 | 14.2 | 5.6 | 30.8 | 11.2 | 20.6 | 10.0 |

Preparation took the largest share of the first wave in all four runs.
Preparation and physical purge together accounted for 46–55% of time in
the slower passes. In pair 1, the average pass got shorter and workers
ran four extra passes. That added 2.29 seconds of total hold time. In
pair 2 the mean barely changed and the candidate ran two fewer passes.

### Pending purge batches

We grouped completed passes in seconds 120–360 by the number of pending
manifests available to the purge loop. This can include work prepared
earlier. We pooled the two runs for each build. Each fraction counts
passes above one second over all completed passes in its group. Hold,
preparation and purge times are means in milliseconds.

| Batches | Control >1 s | Hold | Prepare | Purge | Ordered >1 s | Hold | Prepare | Purge |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 0/44 | 501 | 53 | 0 | 0/46 | 506 | 68 | 0 |
| 1 | 0/14 | 689 | 106 | 37 | 0/11 | 736 | 82 | 43 |
| 2 | 0/26 | 867 | 198 | 76 | 1/22 | 839 | 171 | 76 |
| 3 | 5/25 | 969 | 231 | 142 | 7/33 | 995 | 237 | 137 |
| 4 | 16/19 | 1054 | 284 | 188 | 15/17 | 1046 | 270 | 183 |
| 5 | 14/14 | 1159 | 343 | 229 | 11/11 | 1222 | 340 | 233 |
| 6 | 5/5 | 1308 | 433 | 293 | 7/7 | 1264 | 367 | 290 |
| 7 | 4/4 | 1356 | 442 | 329 | 4/4 | 1355 | 439 | 341 |
| 8 | 6/6 | 1517 | 515 | 400 | 4/4 | 1493 | 472 | 396 |

Just one of 163 passes with zero to two batches exceeded a second.
The count rose to 12 of 58 with three batches, 31 of 36 with four
and all 55 with five to eight. The same pattern appeared on both builds.

In these runs a worker could prepare up to eight batches, selecting at most
64 tasks per batch. The [preparation loop](../../src/services/deletion_recovery/task_receipts.rs)
reads policy, checks existing work and gives expired output priority
on the second selection. The [PostgreSQL adapter](../../crates/hubuum-storage-postgres/src/operations/task_retention/purge.rs)
prepares each intent in its own transaction. Counts alone cannot
separate that cost from the amount of eligible work.

**Follow-up experiment.** The [worker cleanup trial](task_cleanup_batches.md)
compares a three-batch worker pass with eight. Both versions use one
checkpoint session per pass and the same row and byte budgets. They
preserve the turn for output-only work, rotation past held manifests,
lease checks, durable proof of removal and administrative cleanup.

Measure total time under lock as well as the longest holds. Shorter
passes may require more publications. Reject a change that reduces
retries by slowing detail cleanup, missing receipt deadlines or starving
older tasks. Check both the first wave and the full refill period, then
repeat the one-slot and mixed workloads before adoption.

### When clients saw a 503

In each deployment the API admission timeouts matched the client's total
refill retries. Both API logs accounted for every retry. We checked
whether responses completed while a worker was likely holding the lock.

| Build | 503s | During a pass | Sensitivity | During a pass over 1 s | During a pass with 5–8 batches |
| --- | ---: | ---: | ---: | ---: | ---: |
| Control 1 | 420 | 336 | 307–350 | 197 | 109 |
| Ordered 1 | 536 | 440 | 378–461 | 254 | 148 |
| Control 2 | 665 | 504 | 467–556 | 262 | 127 |
| Ordered 2 | 594 | 475 | 412–493 | 285 | 143 |

For each refill 503 completed in seconds 120–360 we counted one match if
its timestamp fell in any estimated worker interval. The end is the
worker log timestamp, rounded down to milliseconds. Subtract `hold_us` to
estimate the start and exclude the end. Include passes that straddle the
window. The last two columns can overlap.

We estimated 1,755 matches out of 2,215 responses (79%).
Shrinking both ends of every interval by 50 ms gave 1,564 matches.
Extending both ends by 50 ms gave 1,860. Each array under
`refill_503_completion_overlap` lists the shortened, original and extended
counts in that order.
This sensitivity check allows for some clock and logging delay. Other
API publishers can also hold the lock, and a request may wait through
several owners. We cannot assign an individual refusal to one pass.

Only 527 of the 2,215 responses fell within a pass with five or more
batches. Reducing the longest holds alone is unlikely to eliminate
retries.

### Process counters and resource use

The [session counters](task_checkpoint_sessions.md#reading-the-clocks)
use complete scrape intervals within seconds 120–240. Their start and
end times can differ from the exact sweep event window. Read and encoding
times use their own successful call counts.

| Build and role | Holds | Total s | Mean ms | Read ms | Encode and sign ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Control 1 APIs | 314 | 79.77 | 254.0 | 58.6 | 6.8 |
| Control 1 workers | 34 | 32.10 | 944.2 | 58.4 | 7.2 |
| Ordered 1 APIs | 313 | 77.75 | 248.4 | 58.4 | 6.8 |
| Ordered 1 workers | 37 | 33.89 | 915.9 | 56.9 | 7.2 |
| Control 2 APIs | 312 | 74.40 | 238.5 | 58.8 | 6.7 |
| Control 2 workers | 45 | 38.30 | 851.2 | 59.7 | 7.0 |
| Ordered 2 APIs | 314 | 75.14 | 239.3 | 58.0 | 6.8 |
| Ordered 2 workers | 43 | 37.09 | 862.5 | 56.0 | 7.1 |

CPU covers each container from registration through drain. This includes
seeding on the two APIs and PostgreSQL. The two workers and administrator
container start later. The native load driver runs outside those limits.
The observer measures database write-ahead log (WAL) growth from after
seeding through drain. We divide each total by all initial and replacement
tasks. DB max gives the slowest initial database round trip. Status
p95 covers administrator attempts, including busy responses.

| Build | Status successes | Status p95 ms | DB max ms | CPU s | CPU ms/task | WAL MiB | WAL KiB/task |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Control 1 | 157/159 | 1140 | 0.56 | 1847.0 | 81.05 | 1024.5 | 46.03 |
| Ordered 1 | 159/160 | 1171 | 0.55 | 1795.4 | 80.51 | 1005.0 | 46.15 |
| Control 2 | 147/149 | 1203 | 0.36 | 1779.1 | 80.65 | 988.9 | 45.91 |
| Ordered 2 | 153/154 | 1203 | 2.23 | 1808.5 | 81.21 | 997.4 | 45.86 |

The ordered repeat recorded a 2.23 ms maximum in the observer's ten
initial database round trips. One sample exceeded the
[2 ms limit](task_retention_measurement.md) for the shared qualification
workload. Keep this run as a diagnostic.

In that run, two security candidate cleanups and one authentication
interaction cleanup timed out during drain, between seconds 390 and
392. The last refill had registered at 369.6 seconds. None of the four
runs logged a worker iteration failure, lease recovery, pool acquisition
failure or unsettled registration at shutdown. All steady expiry
deadlines were known and verified. A complete drain establishes terminal
status and removal. It cannot establish that every task succeeded.

## One principal and repeated submissions

This was a correctness check on native PostgreSQL 18.7. Sixteen clients
shared one principal and two API processes. Each worker had one execution
slot. Starting from the standard import workload, we set the count to
256, concurrency to 16, `duplicate_every` to 1 and `conflict_every` to 2.
Refill used at most 128 tasks at a time for 360 seconds. These uncapped
runs overlapped other builds and tests, so we omit rates and latencies.

| Build | Fresh | Exact replays | Conflicts | 503 retries | Detail removals | Receipt retirements |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Control | 768 | 768 | 389 | 0 | 768 | 768 |
| Ordered | 768 | 768 | 393 | 0 | 768 | 768 |

Each refill batch starts its sequence at zero and checks conflicts on
even entries. The 18 control batches and 29 candidate batches produced
different numbers of even entries. All expected conflicts were rejected.
The observer verified complete cleanup on both builds.

## Replaying the earlier two-client runs

We replayed the PostgreSQL probe records from the
[small dry runs](task_checkpoint_sessions.md#small-dry-runs). These runs
compare the old and single-pass **encoders**. Both used the old receipt
comparison. Each worker processed 60 initial tasks and 300 replacements.
All 360 completion transactions had a recorded retention lock request.

The worker interval runs from the start of the first selection to the last terminal
commit. The second timing column sums the intervals from each claim commit
to the first retention lock request in its successful completion
transaction. The next column sums the idle gaps from each completion commit
to the next claim commit. All values are milliseconds, rounded separately.

| Slots | Run order | Worker interval | Claim to lock request | Gaps | Longest gap |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | Control first | 10,121 → 10,970 | 5,968 → 6,559 | 2,416 → 2,559 | 47 → 46 |
| 1 | Single pass first | 10,973 → 10,078 | 6,563 → 5,943 | 2,583 → 2,464 | 25 → 45 |
| 2 | Control first | 10,160 → 10,876 | 6,122 → 6,636 | 2,305 → 2,384 | 18 → 28 |
| 2 | Single pass first | 10,392 → 10,942 | 6,337 → 6,664 | 2,298 → 2,506 | 30 → 46 |

All arrows run from control to single pass, regardless of run order.
With two configured slots the extra 515 ms and 327 ms before the lock
request account for 72% and 60% of the longer worker intervals. Those
durations can include execution, scheduling, retries and other storage
operations. They cannot identify a particular slow call. At one slot,
the effect reversed with run order.

The peak number of simultaneous ordinary leases was one at both one
and two slots, three at four and seven at eight, consistent with
[worker reservations](../task_scheduling.md#worker-availability-and-reservations).
There is no per-worker identity in the probe. The replay leaves the
idle gap empty when leases overlap or have ambiguous durations. At four
and eight slots both builds finished the remaining queue within 30 ms
of the final ready commit.

## Reproduction

The production sources of the control and ordered images match
`7318ca91` and `8492417d` respectively. Only test modules differed
between each Rust source snapshot and the corresponding commit.
Both live runs in each pair used the Python driver from `7318ca91`.
Use the replay code alongside this report to group the original events
by the number of pending batches.
The [aggregate report](task_worker_sweeps.json) records image and client
digests. Keep the private logs and the per-task reports on the test host.

Build from the corresponding checkout for each value of `arm`, using
`control` or `ordered`. Build the images one at a time. Both use the same
local compiler settings, with one build job to limit peak memory.

```bash
docker build --build-arg 'CARGO_BUILD_FLAGS=-F tls-rustls -F tls-openssl --locked --release --config profile.release.codegen-units=32' \
  --build-arg CARGO_PROFILE_RELEASE_LTO=off --build-arg CARGO_BUILD_JOBS=1 \
  --tag "hubuum-server:task-785-sweep-$arm" .
```

Use a fresh output directory for each deployment and run one at a time
on an otherwise idle host. The [fixture](../../tests/python/integration/corpus.py)
pins PostgreSQL 18.7. Use the [same resource limits](task_scaling.md#local-environment-on-december-29)
as the earlier shared runs. The two workers have two slots each. Each
deployment starts with 10,000 protected dry runs from 32 clients on two
APIs. Detail and receipt lifetimes are 30 and 120 seconds.

```bash
cargo build --release --locked -p hubuum-scale-benchmark
for tag in control ordered ordered-repeat control-repeat
do
  arm=${tag%-repeat}
  dir="target/scaling-785-sweep-shared-$tag"
  python3 -I -S tests/python/run.py integration task-retention \
    --image "hubuum-server:task-785-sweep-$arm" --profile shared \
    --scale-binary target/release/hubuum-scale-benchmark \
    --container-snapshots --sample-checkpoint-sessions \
    --refill-max-batch 1000 --timeout 3600 --steady-seconds 360 \
    --output-directory "$dir"
  python3 -I -S tests/python/run.py integration task-scaling \
    --retention-run "$dir/run-1" --output-directory "target/scaling-785-sweep-waves-$tag"
done
```

The sampling flag sets the runtime filter on the disposable deployment.
The replay checks nonnegative integer counters, the exact sum of the
phases, completion clocks and the presence of both workers when sweep
events are available. In `waves.json`, look under each run's
`admission_sessions.windows` entry for `worker_sweeps.by_pending_manifests`.
Those groups use the same units and thresholds as the window totals.
Older sampled runs remain readable without sweep events. These Docker
Desktop runs lack the Linux host resource trace required for P6
qualification.
