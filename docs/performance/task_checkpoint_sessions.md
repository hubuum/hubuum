# Checkpoint session costs under task cleanup

[Issue #785](https://github.com/hubuum/hubuum/issues/785) tracks admission and
worker scaling separately from Project 3 release qualification. On December 30,
2026, we tested whether avoiding repeated receipt encoding could shorten the time
that other callers wait to open the checkpoint repository.

In the [aggregate report](task_checkpoint_sessions.json), `control` is the
previous encoder and `single` writes the payload once. The `-plain`
suffix identifies shared runs without periodic sampling.

**Keep the encoding change.** In both pairs of shared runs the new image
cut mean encoding and signing time by about 45%, shortened the final
successful session open by about 10 ms and admitted more replacements
over seconds 120–240 and 120–360. The size of the throughput improvement
varied substantially. The [smaller workloads](#short-workload-comparisons)
show a possible regression with two slots and two clients. Paired
throughput fell by 6.6% and 5.0% in that case.

**Sustained operation at 10,000 receipts remains unqualified.** Even with
faster publication, replacements still fell short of retirements. The
mean worker session lasted 906 ms in the sampled candidate run. The
[worker cleanup measurements](task_worker_sweeps.md) break down session
time by phase and pending purge batches in a new set of runs.

## What changed

The [batching experiments](task_admission_batching.md#publisher-timings)
placed most of the first-wave delay in the publisher's attempt to open
a session. This includes the time other processes spend working under
the same lock. Two operations repeated work as the ledger grew.

- Each validated receipt already fits in 1,024 bytes. The policy reserves
  two bytes for the array and 1,025 per slot, enough for every record
  and its separator. When no erased keys are present, the candidate uses
  that proof during capture and decoding. It retains the combined encoding
  check for a ledger with a separate erased-key map.
- The publisher previously encoded the entire payload for authentication
  and again to write its signed envelope. The candidate writes the compact
  JSON payload into the envelope once, authenticates those bytes in place
  and appends the tag.

The lock scope, retry schedule, admission deadlines, authorization,
transaction fences and durable publication sequence are unchanged. Readers
still reconstruct the canonical typed payload when verifying a signature.
There is no configuration switch, schema change, adapter API change or
checkpoint migration.

## Reading the clocks

Both images have the [same timers](../../observability/runbooks/task-queue.md).
The retry estimate is the difference between successful session time and
the final successful attempt, weighted by call count. It includes earlier
busy attempts, sleeps and scheduling. Check the failed acquisitions and
number of timed-out callers separately.

Each API and worker reports the read under lock when opening a session and
the duration of each completed hold. The read is part of the hold. These
series omit direct maintenance locks, unfinished sessions and process
crashes. Counters update at completion, so a hold that overlaps a boundary
can contribute its entire duration to one window. Use coverage per replica
before comparing totals.

Operators can use these [existing counters and dashboards](task_scaling.md#what-operators-can-see)
to distinguish admission timeouts from stalled workers. The new stage
labels describe a fixed set of operations and contain no task or principal
identifiers.

The shared runs use the [container observer](task_scaling.md#start-with-the-shared-expiry-wave).
A separate test on this Mac found that host and guest could take conflicting
locks on the same mounted file or directory. The new status process runs in
the same VM as the APIs and workers. Comparing against an earlier host
observer would change the lock contention as well as the software.

## First expiry wave

Each deployment started with 10,000 protected dry runs, 32 callers, two
APIs and two workers with two slots each. Each service had two CPUs,
512 MiB of memory and a pool of eight connections. PostgreSQL had four
CPUs and 4 GiB. Both images allowed one second to acquire a session
and kept details for 30 seconds and receipts for 120 seconds.
The first pair ran control then candidate, with staggered
counter sampling. The repeat reversed that order and omitted the periodic
scrapes. Both pairs kept the native before and after scrapes per producer.

The table covers seconds 120–240. The minimum gap is the lower bound on
retirements minus the upper bound on fresh admissions. HTTP 503 counts
use server completion times, including producers that crossed a boundary.
All four runs reconcile with the corresponding full client retry count.

| Image | Occupancy | Fresh | Retired | Minimum gap | Originals finished | 503s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Control, sampled | 80.46% | 5,368–5,603 | 8,740–8,941 | 3,137 | 1,055 | 329 |
| Candidate, sampled | 82.30% | 5,741–5,769 | 8,460–8,561 | 2,691 | 1,009 | 332 |
| Candidate, repeat | 83.72% | 5,917–6,139 | 8,563–8,782 | 2,424 | 1,195 | 310 |
| Control, repeat | 85.36% | 4,514–4,633 | 5,875–5,967 | 1,242 | 2,902 | 449 |

The candidate admitted at least 138 more replacements in the sampled pair.
It also retired at least 179 fewer receipts. In the repeat it admitted at
least 1,284 more and retired at least 2,596 more. The repeat control
had the highest occupancy and the fewest replacements. By 120 seconds it
still had 2,902 original tasks unfinished, compared with 1,009–1,195 in
the other runs. Every run finished all remaining originals in this wave.
The different starting backlogs limit the comparison of worker throughput.

### From first expiry to the end of refill

The next table covers seconds 120–360. The complete candidate admission
range is above the control range in both pairs. The minimum gain is 143
in the sampled pair and 1,806 in the repeat. Neither build kept up with
retirements. Even the better candidate run was at least 1,530 receipts
short of replacing every retirement.

| Image | Occupancy | Fresh | Retired | Minimum gap | Originals finished | 503s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Control, sampled | 72.78% | 10,669–11,307 | 14,227–14,424 | 2,920 | 1,055 | 676 |
| Candidate, sampled | 76.94% | 11,450–11,769 | 13,901–14,014 | 2,132 | 1,009 | 658 |
| Candidate, repeat | 79.78% | 11,439–12,295 | 13,825–13,943 | 1,530 | 1,195 | 637 |
| Control, repeat | 80.36% | 9,340–9,633 | 11,754–11,927 | 2,121 | 2,902 | 808 |

### Which processes held the lock?

Only the first pair used staggered three-second scrapes. Each replica
contributed between 116.1 and 119.3 seconds of first-wave coverage.
Means below are weighted by successful call count. The hold total sums
the two processes in the role. Intervals differ slightly between replicas.

| Image and role | Completed holds | Total held s | Mean hold ms | Mean read ms | Mean encode and sign ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Control APIs | 282 | 74.08 | 262.7 | 69.3 | 12.3 |
| Candidate APIs | 303 | 75.31 | 248.5 | 58.5 | 6.8 |
| Control workers | 38 | 37.96 | 999.0 | 65.2 | 12.9 |
| Candidate workers | 41 | 37.15 | 906.0 | 55.5 | 7.2 |

The APIs occupied the lock for more time overall. Workers opened fewer
sessions, but their mean hold approached the entire one-second acquisition
budget. A worker can make several publications and perform physical cleanup
in a single session. With the candidate, the APIs made 271 publications
and workers made 114. Signing covers both the large payload and the small
HEAD reference. The mean across those two calls understates the cost
of signing a full ledger.

The faster API holds did not translate directly into fewer refusals.
Across the sampled first wave the APIs spent 425.4 ms on average acquiring
a session on the control and 368.3 ms on the candidate. The successful
opening attempt took 70.0 and 59.1 ms. The rest was mostly prior attempts
and sleeps. Activation time per group rose from 31.5 to 38.0 ms.

### Within complete refill batches

These are mean milliseconds per successful operation on both APIs,
weighted by call count. Only batches that start and finish inside
120–240 seconds contribute. The crossing column counts batches
excluded from the timing comparison. Independent periodic scrapes
above include activity during those batches as well. Retry estimates
the time before the successful open. Held covers the entire session.
Encode measures a single encoding and signing operation, which can
cover the payload or its HEAD reference. These periods overlap.

| Image | Whole | Crossing | Retry | Open | Publish | Activate | Held | Encode |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Control, sampled | 8 | 2 | 354.2 | 70.1 | 154.3 | 31.4 | 263.3 | 12.3 |
| Candidate, sampled | 7 | 1 | 307.0 | 59.9 | 131.0 | 36.1 | 242.8 | 6.9 |
| Candidate, repeat | 8 | 2 | 324.1 | 60.1 | 130.3 | 35.8 | 239.5 | 6.8 |
| Control, repeat | 6 | 2 | 365.0 | 70.0 | 187.6 | 42.7 | 319.0 | 12.5 |

## Drain, status and resource use

Seed time covers initial admission. The replacements and retry totals
include the final batch, even if it crossed the cutoff. HTTP p95 includes
retries. The two expiry columns use deadlines in the 360-second steady
period. Drain time starts at observer startup after seed admission and
ends when the observer verifies cleanup of all tracked tasks.

| Image | Seed s | Replacements | Retries | HTTP p95 s | Detail p95 s | Receipt p95 s | Drain s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Control, sampled | 96.4 | 11,307 | 707 | 1.809 | 11.30 | 11.34 | 515.6 |
| Candidate, sampled | 92.8 | 11,769 | 692 | 1.623 | 10.30 | 11.76 | 541.3 |
| Candidate, repeat | 79.6 | 12,299 | 762 | 1.668 | 12.05 | 11.54 | 552.4 |
| Control, repeat | 95.4 | 9,633 | 821 | 2.015 | 14.59 | 16.99 | 534.2 |

All runs drained. The candidate improved HTTP p95 both times. Per thousand
replacements, retries fell from 62.5 to 58.8 with sampling and from 85.2 to
62.0 in the repeat. The first-wave 503 count rose by three in the sampled
pair. The second run of the candidate reached 14.90 seconds at p95 for
detail verification over 120–360 seconds. This is separate from the
steady-period figures above, which include the first 120 seconds.

Container CPU includes the database, both APIs, both workers and the
status container from registration through drain. WAL covers the native
observer's database interval. Status p95 includes command startup and
busy results. The CPU cost per tracked task fell from 82.3 to 81.4 ms
in the sampled pair and from 86.6 to 81.2 ms in the repeat. Total WAL
increased with volume. Per tracked task it rose from 44.6 to 45.0 KiB
and from 44.1 to 46.2 KiB, respectively.

| Image | CPU s | WAL MiB | DB p95 ms | Status calls | Busy | Status p95 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Control, sampled | 1,754.1 | 927.1 | 0.6 | 146 | 2 | 1064 |
| Candidate, sampled | 1,772.1 | 955.7 | 0.5 | 156 | 2 | 1069 |
| Candidate, repeat | 1,809.7 | 1005.2 | 0.6 | 162 | 7 | 1173 |
| Control, repeat | 1,700.0 | 846.3 | 0.5 | 156 | 5 | 1319 |

The sampled control had two connection-pool timeouts on one API near
second 295. One was a metrics refresh and the other coincided with a
2,005 ms import request that returned 503. That accounts for the difference
between 707 client retries and 706 admission timeouts. The other three
runs had exact matches. The timeouts occurred after the first wave.
These runs do not isolate the overhead of scraping.

Both controls logged a closed PostgreSQL connection during shutdown
after observation ended. Neither candidate did. No run logged a worker
iteration failure, a recovered lease, a rejected storage projection or a
retained runtime registration. Busy status calls still occurred on both
builds. The repeat candidate returned busy seven times in 162 attempts.

## Short workload comparisons

Each arrow goes from control to candidate. Paired throughput divides
the number of replacements by the time covering both worker and refill
activity, including the time to finish the remaining tasks.
The [metric definitions](task_scaling.md#reading-the-evidence)
explain the overlap and completion intervals. Each table has one run
per image and case. Treat small differences as inconclusive.

Across the 36 cases in the tables, all 11,520 tasks succeeded. The clients
verified 1,152 duplicate requests and 1,152 conflicts, with no HTTP 503
retries. A separate [failed attempt](#repeating-the-mixed-workload-at-eight-slots)
is recorded below.

The [aggregate report](task_checkpoint_sessions.json) retains the
case summaries, including queue depth and age, claim selection and lease
timings, lock waits and holds, discovery and capacity requests, per-principal
and per-kind waits, container CPU and WAL.

### Small dry runs

| Slots | Clients | Finished/s | Ready/s | Pairs/s | Ready p95 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 33.45 → 33.99 | 28.05 → 28.89 | 27.88 → 28.32 | 22.09 → 21.63 |
| 1 | 2 | 35.57 → 32.82 | 44.02 → 43.37 | 29.64 → 27.35 | 30.46 → 30.88 |
| 2 | 1 | 32.76 → 33.23 | 27.51 → 27.97 | 27.30 → 27.69 | 23.39 → 24.67 |
| 2 | 2 | 35.43 → 33.10 | 43.12 → 42.96 | 29.53 → 27.58 | 30.43 → 28.72 |
| 4 | 1 | 34.74 → 34.74 | 29.23 → 29.20 | 28.95 → 28.95 | 21.30 → 22.29 |
| 4 | 2 | 47.98 → 49.39 | 40.58 → 41.65 | 39.98 → 41.16 | 33.51 → 34.48 |
| 8 | 1 | 34.73 → 34.27 | 29.28 → 28.91 | 28.94 → 28.56 | 20.95 → 20.81 |
| 8 | 2 | 47.94 → 46.66 | 40.61 → 39.50 | 39.95 → 38.88 | 39.18 → 42.06 |

One client produced within 1.6% of the control's paired throughput at
every slot count. With two clients, four slots gave the best candidate
result. Adding four more slots lowered paired throughput by 5.5% and
raised readiness p95 from 34.5 to 42.1 ms. The scheduler claim lock was
held for about a quarter of the overlap at four and eight slots.

At one and two slots with two clients, the first candidate runs lost
7.7% and 6.6% in paired throughput. The time from the last ready
commit to the last completion rose from 3.24 to 4.00 seconds and from
3.15 to 3.84 seconds respectively. Both refill durations changed by
less than 0.11 seconds. Compare that with the four-slot case, which
finished within 30 ms of the last ready commit for both images.

### Repeating one and two slots

To check whether the longer worker tail persisted, the candidate ran
first on fresh deployments with the same recipe and slot counts.

| Slots | Clients | Finished/s | Ready/s | Pairs/s | Ready p95 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 33.75 → 34.23 | 28.40 → 28.70 | 28.13 → 28.52 | 21.66 → 21.79 |
| 1 | 2 | 32.81 → 35.72 | 44.33 → 43.87 | 27.34 → 29.77 | 28.45 → 27.71 |
| 2 | 1 | 32.78 → 33.47 | 27.60 → 28.09 | 27.32 → 27.89 | 21.21 → 20.92 |
| 2 | 2 | 34.64 → 32.90 | 43.43 → 42.81 | 28.87 → 27.42 | 29.96 → 29.88 |

At one slot with two clients the result reversed. The candidate gained
8.9% and finished 3.16 seconds after the last ready commit, compared
with 4.15 seconds for the control.

At two slots with two clients the candidate lost 5.0% on the repeat.
Readiness p95 improved slightly in both comparisons. During refill,
completions per second fell from 32.63 to 31.79 in the first pair and
from 33.44 to 31.11 in the repeat. At the last ready commit the two
controls had 133 and 129 tasks left to finish. The candidates had 138
and 141. In the repeat the control took another 3.42 seconds and the
candidate took 3.84 seconds.
The busiest principal's p95 wait rose from 3.84 to 4.25 seconds.

Treat the two-slot result as a possible regression. Compare worker
progress during refill and time to finish the remaining queue in the
next round. Neither the change in readiness nor the two observations
per build establish what caused the longer completion time.

### Mixed imports and exports

| Slots | Clients | Finished/s | Ready/s | Pairs/s | Ready p95 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 29.60 → 29.34 | 27.75 → 28.03 | 22.20 → 22.00 | 22.04 → 22.64 |
| 1 | 2 | 31.48 → 33.82 | 45.62 → 45.33 | 23.61 → 25.36 | 27.69 → 26.09 |
| 8 | 1 | 34.76 → 34.57 | 26.63 → 26.46 | 26.07 → 25.93 | 32.43 → 36.63 |
| 8 | 2 | 47.22 → 46.30 | 36.21 → 35.53 | 35.41 → 34.72 | 45.44 → 50.78 |

The mixed workload created collections and exported classes. At one
slot with two clients the candidate gained 7.4% in paired throughput.
Only one control detail purge and three candidate purges overlapped
refill. Receipt retirement counts were 47 and 51.

At eight slots with two clients the candidate lost 1.9% in paired
throughput. The busiest principal's 96 replacement imports waited
192 ms at p95 on the control and 371 ms on the candidate. Its 48
exports waited 13 and 132 ms. Each of the other principals submitted
12 imports and six exports. All started.

Seven of the nine slowest control admissions and five of the nine
slowest candidate admissions committed their reservations before the
last original task finished. For the remaining 168 and 164 reservations
made after that point, readiness p95 was 31.4 and 33.2 ms respectively.
Use the [same split as the previous round](task_admission_batching.md#mixed-imports-and-exports)
to compare those subsets. The full results include startup.

### Repeating the mixed workload at eight slots

The repeat ran the control first to check the higher queue waits under
the opposite run order.

| Slots | Clients | Finished/s | Ready/s | Pairs/s | Ready p95 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| 8 | 1 | 34.74 → 34.81 | 26.55 → 26.62 | 26.05 → 26.10 | 35.81 → 34.84 |
| 8 | 2 | 46.52 → 46.85 | 35.84 → 36.13 | 34.89 → 35.14 | 57.04 → 65.42 |

Paired throughput changed by less than 1% with either client count in
the repeat. At two clients the busiest principal's p95 wait increased
from 231 to 244 ms for imports and from 16 to 57 ms for exports.
The size of that increase varied, but the direction was the same in both
comparisons. All three principals started every replacement.

Readiness p95 rose in both two-client comparisons at eight slots. On
each image in the repeat, seven of the nine slowest reservations committed
before the last original task finished. For the 168 reservations on
each image that committed after that point, readiness p95 fell from
37.6 to 29.6 ms. Keep the full workload result alongside this split.

The first attempt at a reverse-order pair failed. On the one-client
control, 239 of 240 tasks succeeded. One initial export failed with
`Artifact operation failed`. The two-client control and both candidate
cases each finished all 240 tasks. The comparison tool rejected the
failed measurement. The report retains all four outcomes separately
under `excluded_attempts`. The table uses fresh deployments for both
images, with the same resource limits and order.

The failed export acquired its lease 593 ms after the first selection
began and failed at 648 ms. The first purge began at 1,073 ms. Three
other exports for that principal held leases at acquisition. This matches
the [earlier failure pattern](task_admission_batching.md#additional-correctness-checks).
The [storage limit test](../../src/tests/storage_contract/artifacts.rs)
shows why a fourth concurrent reservation can fail. Lease overlap does
not prove simultaneous reservations, and the public error omits the
specific cause. Leave the limit intact and capture the rejection category
in the next mixed-workload investigation.

## Compatibility and contention checks

The [publication regression](../../src/services/deletion_recovery/repository/publication_tests.rs)
uses the previous encoder as a reference for both HEAD and payload bytes
in formats 1, 2 and 3. All matched. Recovery completed a staged file
containing none, half or all of the expected legacy bytes. The production
publisher also round-tripped 10,000 receipts. A restored snapshot with
one live receipt and one erased key accepted the exact 2,052-byte reservation
and rejected a policy one byte short.

Separate candidate runs used the [replay and large-body workloads](task_scaling.md#workload-examples)
with one and two clients at one and eight slots. They overlapped other
verification work, so only their outcomes are retained.

| Workload | Tasks completed | Exact replays | Expected conflicts | 503 retries |
| --- | ---: | ---: | ---: | ---: |
| Repeated keys | 960 | 960 | 480 | 0 |
| 128 collections per import | 960 | 96 | 96 | 0 |

Every case included detail purges and receipt retirements during refill.
The one-slot, two-client large-body case overlapped only one detail purge.

## Next experiment

Instrument worker cleanup inside the held session. Measure selection,
protected publication, activation, purge preparation, physical deletion
and completion separately. The mean worker hold is close to an API
publisher's entire acquisition budget. Measure the distribution of
those holds and count the sessions that exceed one second before
changing cleanup batch size or lock ownership.

Preserve the status turn, admission deadline, held-task checks, lease
fences and recovery evidence. An earlier split of physical deletion
reduced retries but increased detail lag. Compare first-wave retirements,
verified expiry and status access alongside admissions in the next run.

## Reproduce the comparison

Use the [same host and resource ceilings](task_scaling.md#local-environment-on-december-29).
The [aggregate report](task_checkpoint_sessions.json) includes commit, image,
client and workload digests. It contains only aggregates. Keep the native
logs and working directories private.

Build each image from its own checkout with the same local compiler settings.
Set `arm` to `control` at `bfc3b9f9` and `single` at `b07e55dc`. The production
sources match those commits. Only tests changed between building the
candidate image and committing its source.

```bash
docker build --build-arg 'CARGO_BUILD_FLAGS=-F tls-rustls -F tls-openssl --locked --release --config profile.release.codegen-units=32' \
  --build-arg CARGO_PROFILE_RELEASE_LTO=off --build-arg CARGO_BUILD_JOBS=6 \
  --tag "hubuum-server:task-785-session-$arm" .
```

Use the same native client and the Python driver at `b288def1` for all runs. The
shared observer invokes the status command inside the tested image. Use
fresh output directories for repeats. Run one arm at a time with no
concurrent builds or tests.

```bash
cargo build --release --locked -p hubuum-scale-benchmark
for arm in control single
do
  dir="target/scaling-785-session-shared-$arm"
  python3 -I -S tests/python/run.py integration task-retention \
    --image "hubuum-server:task-785-session-$arm" --profile shared \
    --scale-binary target/release/hubuum-scale-benchmark \
    --container-snapshots --sample-checkpoint-sessions \
    --refill-max-batch 1000 --timeout 3600 --steady-seconds 360 \
    --output-directory "$dir"
  python3 -I -S tests/python/run.py integration task-scaling \
    --retention-run "$dir/run-1" --output-directory "$dir-waves"
done
```

Repeat in reverse order with `--sample-checkpoint-sessions` omitted
and `-plain` appended to both directory names. These local runs have
no Linux host resource trace and cannot qualify P6.

Use the [short workload commands](task_admission_batching.md#reproduce-the-comparison)
with the two images above. Use `small` with 300 replacements at one, two,
four and eight slots and `mixed` with 180 at one and eight. Each case starts
with 60 seed tasks. Run `large` and `replay` on the candidate with 180
replacements at one and eight slots to check outcomes.

The first short comparison ran the control first for small tasks and
the candidate first for mixed tasks. Reverse the order for the repeats.
Use `--slots 1 2` with the small recipe and `--slots 8` with the mixed
recipe. Omit `--baseline` when the candidate runs first. The native SQL
probes are present only in the short comparisons.
