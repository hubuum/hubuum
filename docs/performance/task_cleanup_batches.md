# Worker cleanup batch limits

**Keep eight manifests per pass.** In [issue #785](https://github.com/hubuum/hubuum/issues/785)
we tested whether workers could give clients more opportunities to
submit tasks by releasing the checkpoint lock sooner. Limiting each pass
to three manifests reduced the 95th percentile lock duration in both
pairs. It also delayed cleanup of expired task details in both pairs.

Over seconds 120–360, each build returned exactly **1,046 HTTP 503s**
across its two completed runs. The three-manifest build accepted 694
fewer replacements in the first pair and 635 more in the second, counting
the last batch. We saw no repeatable increase in the rate at which
workers finished replacement tasks. One extra candidate run
[stopped on HTTP 429](#one-candidate-run-stopped-during-refill).

We restored the original limit and kept the recovery tests and replay
measurements. No migration or configuration change is required. These
runs do not establish sustained operation at 10,000 receipts.

## What changed

The [previous comparison](task_worker_sweeps.md#pending-purge-batches)
found that all 55 passes with five to eight pending manifests held the
checkpoint lock for over a second. An API publisher waits up to a second
to acquire that lock. A smaller batch could reduce timeouts. It could
also make workers open, verify and publish checkpoints more often.

We tried a limit of three pending manifests in each worker pass. The
control allows eight. The limit applies to both reads of pending work
and to the number of new manifests prepared when the queue is empty.
Each manifest can select up to 64 tasks. A worker still tries to prepare
at least two batches when pending work fills the page. That gives expired
outputs a turn and lets new work pass previously attempted, held manifests.
A page of blocked work alone still waits for the normal poll.

All other limits stay in place, including eight manifests for an
administrator sweep, 1,000 physical rows and 16 MiB per pass, and up to
1,000 receipt retirements in a separate batch. The worker protects
intents before deletion and proves all completed removals before
acknowledging them. There are no schema, checkpoint, lease, scheduling
or permission changes.

The test for adoption was whether shorter holds let clients replace
more work with fewer retries. We also checked for worse cleanup lag,
slower completion of older tasks and regressions at one slot. A higher
receipt count caused by slower retirement would be a poor outcome.

## Replacing expiring tasks

On December 30, 2026 we ran two pairs in opposite order on Linux ARM64
in Docker Desktop.
Each fresh PostgreSQL 18.7 deployment started with 10,000 protected
dry-run imports from 32 clients on two APIs. Two workers had two
execution slots each. Task details expired after 30 seconds and receipts
after 120. After seeding, the observer requested replacements for six
minutes in batches of at most 1,000 and then waited for cleanup to finish.

Each API, worker and administrator container had two CPUs and 512 MiB.
PostgreSQL had four CPUs and 4 GiB. The native load driver ran outside
the containers. Both images used the ordered receipt comparison. Keep the
[aggregate data](task_cleanup_batches.json) with the results. Raw logs
and individual task records stay on the measurement host.

The first word in each row gives the worker limit. Pair 1 ran eight
then three. Pair 2 ran three then eight. Refill includes the final batch,
even if it crossed second 360. Each 503 is a refused attempt. HTTP p95
measures a fresh request including retries. Last batch and drain times
start after seeding and end at final registration and verified cleanup,
respectively.

| Limit and pair | Seed s | Refill | 503s | 503s per 1,000 | HTTP p95 ms | Last batch s | Drain s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Eight 1 | 80.5 | 13,118 | 495 | 37.7 | 1509 | 375.9 | 559.7 |
| Three 1 | 79.2 | 12,424 | 557 | 44.8 | 1516 | 369.5 | 549.7 |
| Three 2 | 87.3 | 13,283 | 542 | 40.8 | 1384 | 377.4 | 566.8 |
| Eight 2 | 90.7 | 12,648 | 642 | 50.8 | 1605 | 381.0 | 555.4 |

Across the four completed deployments we verified cleanup of 91,473
tasks, including 51,473 replacements. The client also checked 925
exact replays and 925 conflicting submissions. All initial submissions
succeeded without retries. Both builds took longer to seed in pair 2,
before either worker had started. With two completed runs per build,
small differences are hard to separate from run-to-run variation.

### How quickly workers finished replacements

The [replay](task_scaling.md#start-with-the-shared-expiry-wave) bounds
new reservations and retirements between observations. Occupancy is the
time-weighted mean receipt count as a percentage of 10,000. We count
503s at response completion and finished tasks at their terminal clock.
The final four rows combine the preceding two windows.

| Limit, pair and window | Admitted | Retired | Occupancy | 503s | Seed finished | Refill finished |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Eight 1, 120–240 s | 6,368–6,509 | 8,750–8,985 | 87.0% | 127 | 960 | 3,532 |
| Three 1, 120–240 s | 5,982–6,424 | 8,616–8,724 | 82.9% | 306 | 1,013 | 4,056 |
| Three 2, 120–240 s | 6,238–6,275 | 8,951 | 84.4% | 272 | 914 | 4,222 |
| Eight 2, 120–240 s | 5,867–6,257 | 8,297–8,470 | 84.9% | 292 | 1,481 | 3,627 |
| Eight 1, 240–360 s | 5,853–6,695 | 4,336–4,683 | 81.5% | 339 | 0 | 4,717 |
| Three 1, 240–360 s | 5,570–6,385 | 5,190–5,383 | 78.7% | 228 | 0 | 4,010 |
| Three 2, 240–360 s | 6,198–7,037 | 4,994–5,215 | 78.9% | 240 | 0 | 4,519 |
| Eight 2, 240–360 s | 5,462–6,732 | 5,005–5,281 | 78.6% | 288 | 0 | 4,777 |
| Eight 1, 120–360 s | 12,307–13,118 | 13,277–13,477 | 84.3% | 466 | 960 | 8,249 |
| Three 1, 120–360 s | 11,937–12,424 | 13,914–13,999 | 80.8% | 534 | 1,013 | 8,066 |
| Three 2, 120–360 s | 12,473–13,275 | 13,945–14,166 | 81.6% | 512 | 914 | 8,741 |
| Eight 2, 120–360 s | 11,670–12,648 | 13,475–13,578 | 81.8% | 580 | 1,481 | 8,404 |

Every original task finished before second 240. The smaller limit
allowed more replacements to finish during the first wave in both pairs.
In the next window that advantage reversed. Over seconds 120–360 the
rate of replacement completions went from 34.4 to 33.6 per second in
pair 1 and from 35.0 to 36.4 in pair 2. A terminal state can include
failure or cancellation.

In the first wave even the highest possible number of admissions fell
short of the lowest possible number of retirements by at least 2,040
tasks in all four runs. During seconds 120–360, the candidate retired
more receipts than the control in both pairs. The admission ranges
overlap in each pair. The longest gap between occupancy samples in
these windows was 2.87 seconds.

### What happened under the checkpoint lock

We assign each [successful worker pass](task_worker_sweeps.md#reading-worker-timings)
to its completion time. The last column counts manifests with a
protected removal. A pass can process fewer manifests than its limit.

| Limit, pair and window | Passes | Over 1 s | p95 ms | Max ms | Held s | Prepare and purge s | Removed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Eight 1, 120–240 s | 24 | 12 | 1522 | 1524 | 24.81 | 11.36 | 95 |
| Three 1, 120–240 s | 39 | 4 | 1048 | 1099 | 34.18 | 11.86 | 96 |
| Three 2, 120–240 s | 38 | 3 | 1035 | 1041 | 33.29 | 12.01 | 98 |
| Eight 2, 120–240 s | 45 | 15 | 1336 | 1466 | 38.71 | 13.93 | 108 |
| Eight 1, 120–360 s | 63 | 22 | 1455 | 1524 | 57.65 | 21.85 | 178 |
| Three 1, 120–360 s | 63 | 18 | 1170 | 1757 | 59.26 | 21.18 | 165 |
| Three 2, 120–360 s | 68 | 7 | 1024 | 1107 | 60.52 | 21.20 | 174 |
| Eight 2, 120–360 s | 86 | 25 | 1334 | 1466 | 73.68 | 25.39 | 199 |

The smaller limit reduced the number of holds over a second from 47 of
149 to 25 of 131 across the two refill periods.
The longest pass in the comparison lasted 1.76 seconds with three.
In the first wave of pair 1 the worker spent 9.37 more seconds under
lock across 15 extra passes for one additional manifest removal.

We [estimated the overlap](task_worker_sweeps.md#when-clients-saw-a-503)
between response completions and worker holds over seconds 120–360.
The range shrinks or extends each end of each hold by 50 ms. A slow
hold exceeds one second. Publication and session counters cover complete
scrape intervals inside this window. One API session can serve several
submissions.

| Limit and pair | 503s | During hold | Range | During slow hold | Worker publications | API session errors |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Eight 1 | 466 | 412 | 380–418 | 167 | 175 | 75 |
| Three 1 | 534 | 404 | 360–426 | 190 | 180 | 79 |
| Three 2 | 512 | 363 | 321–408 | 62 | 197 | 78 |
| Eight 2 | 580 | 510 | 440–554 | 280 | 236 | 90 |

During Three 2, only 62 of 512 responses completed during an estimated
slow hold. Another 301 completed during shorter holds. An API can wait
through several lock owners. Timing overlap alone cannot identify the
cause of a refusal.

### Detail and receipt expiry

Lag starts at each deadline during the six-minute workload, including
deadlines exactly at second 360. Absence is the first observation that
the data was gone. Verification also requires administrator evidence.
The table shows p95 lag in seconds and maximum verified lag. Every
deadline was known and all removals were verified by the end of drain.

| Limit and pair | Detail absent | Detail verified | Detail max | Receipt absent | Receipt verified | Receipt max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Eight 1 | 10.54 | 12.18 | 25.94 | 12.68 | 14.06 | 18.43 |
| Three 1 | 22.00 | 23.42 | 63.34 | 8.97 | 11.41 | 15.63 |
| Three 2 | 10.63 | 13.44 | 33.13 | 8.69 | 11.20 | 14.69 |
| Eight 2 | 6.53 | 9.28 | 13.64 | 7.70 | 10.05 | 14.05 |

Detail p95 increased even at first observed absence in both pairs.
In Three 1 the longest lag to observed absence was 57.52 seconds.
Verification pushed 39 detail observations past 60 seconds. The
[shared qualification workload](task_retention_measurement.md) uses
a percentile limit. These individual delays matter even when the
percentile is below the limit.

Each pair of counts below gives expired records awaiting observed
absence and those awaiting verification. The first three columns
give independent maxima sampled at whole seconds within each window.
The next shows a single snapshot at the end. The last counts verified
lags over 60 seconds across all eligible deadlines.

| Limit, pair and type | Peak 1–120 s | Peak 121–240 s | Peak 241–360 s | At 360 s | Over 60 s |
| --- | ---: | ---: | ---: | ---: | ---: |
| Eight 1, detail | 432 / 713 | 736 / 871 | 352 / 531 | 141 / 141 | 0 |
| Eight 1, receipt | 68 / 123 | 1,212 / 1,212 | 357 / 526 | 156 / 156 | 0 |
| Three 1, detail | 308 / 756 | 507 / 613 | 918 / 1,039 | 97 / 264 | 39 |
| Three 1, receipt | 99 / 124 | 624 / 838 | 628 / 741 | 85 / 396 | 0 |
| Three 2, detail | 353 / 775 | 557 / 741 | 524 / 618 | 179 / 371 | 0 |
| Three 2, receipt | 64 / 120 | 791 / 951 | 607 / 638 | 221 / 418 | 0 |
| Eight 2, detail | 405 / 711 | 449 / 737 | 463 / 512 | 91 / 512 | 0 |
| Eight 2, receipt | 73 / 73 | 633 / 1,062 | 531 / 562 | 103 / 562 | 0 |

The snapshot at second 360 would have hidden most of the backlog.
During the last window of Three 1, 918 expired details were awaiting
observed absence at the peak. Only 97 were still waiting at the cut.
In the same window 69 manifests were removed in 24 passes, compared
with 83 in 39 passes for Eight 1. Each pass could complete at most
three on the candidate, even with a queue of eligible tasks.

### Clients, administrators and resources

One principal submitted about 80% of the requests. Busy and others
show the p95 for that principal and for the remaining 31 pooled
together. Worst is the highest individual p95. Each principal submitted
at least 73 replacements per run. The maximum covers all fresh refill
requests. Administrator status attempts include busy responses through
drain. All durations in this table are milliseconds.

| Limit and pair | Busy p95 | Others p95 | Worst p95 | Max | Status successes | Status p95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Eight 1 | 1501 | 1548 | 1984 | 3148 | 156/158 | 1253 |
| Three 1 | 1502 | 1572 | 1897 | 3537 | 155/156 | 1241 |
| Three 2 | 1426 | 1289 | 1502 | 3691 | 160/161 | 1234 |
| Eight 2 | 1628 | 1478 | 1873 | 3892 | 160/162 | 1110 |

The worst individual p95 improved in both pairs. These aggregate
latencies do not measure scheduling fairness between task types.
Administrator calls succeeded on 631 of 637 attempts. Busy attempts
accounted for the remaining six.

DB max is the longest initial PostgreSQL round trip. CPU includes
all six containers from their registration through drain. PostgreSQL
write-ahead log (WAL) growth starts after seeding. Per-task values
divide by the total number of initial and replacement tasks.

| Limit and pair | DB max ms | CPU s | CPU ms/task | WAL MiB | WAL KiB/task |
| --- | ---: | ---: | ---: | ---: | ---: |
| Eight 1 | 0.55 | 1901.5 | 82.25 | 1065.1 | 47.18 |
| Three 1 | 1.00 | 1843.5 | 82.21 | 1012.9 | 46.25 |
| Three 2 | 0.56 | 1900.5 | 81.63 | 1051.2 | 46.23 |
| Eight 2 | 0.97 | 1885.2 | 83.24 | 1017.0 | 45.98 |

The completed deployments logged no worker failure, pool acquisition
error, lease recovery or unsettled shutdown. Three 2 recorded two
authentication cleanup timeouts during drain, at seconds 418 and 419.
The last refill registered at second 377.

### One candidate run stopped during refill

The first attempt at Three 2 did not finish. The client registered
4,032 replacements in ten batches. In the next batch 738 of 1,000
submissions completed and 262 returned HTTP 429 over 405 ms. We kept
this attempt under `interrupted` in the aggregate and repeated it on a
fresh deployment with identical limits. There is no verified drain or
expiry comparison for the interrupted attempt.

Both APIs reported deployment capacity refusals. The two increases in
`hubuum_api_errors_total{class="api_capacity_deployment"}` were 134 and
128. The fixture had read back a deployment limit and principal limit of
32 before starting 32 clients. These refusals are separate from the
HTTP 503 retries in the comparison. The
[client](../../crates/hubuum-scale-benchmark/src/task_retention.rs)
retries a 503 with the original key. A 429 fails that submission and
the client moves to the next key.

One API logged seven PostgreSQL connection timeouts of 2,001–2,003 ms
before the first 429. The `hubuum_db_connection_acquire_failures_total`
counter recorded six for HTTP requests and one for the restore coordinator.
The `settle_api_request` operation recorded six unavailable errors in
`hubuum_storage_operation_errors_total`. That API reported six requests
needing reconciliation and retained its protected registration on
shutdown. All three worker failure messages came later, during shutdown,
and identified tasks interrupted by the stop.

The [request middleware](../../src/middlewares/api_request_admission.rs)
settles a request before marking its work complete. The
[PostgreSQL capacity rules](../../crates/hubuum-storage-postgres/migrations/2026-11-03-000002_api_request_admission/up.sql)
keep the owner charged until settlement. Six outstanding owners would
leave only 26 of 32 slots available across both APIs. The evidence
does not show which operations occupied the eight connections on that
API, or whether changing the cleanup limit contributed to the timeouts.

A separate recovery test should hold a pool busy during settlement,
release it, and check whether one bounded retry with the same permit can
recover the slot. The [storage tests](../../src/tests/storage_contract/api_request_admission.rs)
already exercise settlement with a stale owner. Preserve the shutdown
guard and the reconciliation response when settlement remains uncertain.

## Small imports and mixed tasks

We ran one API and one worker with the indicated execution slots.
The small workload used 60 initial dry runs and 300 replacements.
The mixed workload used 60 initial tasks and 180 replacements, with
imports that created collections and exports that read classes.
The [SQL probes](task_scaling.md) record ready, claim and successful
completion commits. Cleanup runs with one-second detail retention
and two-second receipt retention. The API and worker each had two CPUs
and 512 MiB. PostgreSQL had two CPUs and 2 GiB.

Arrows show eight → three. Finished counts all tasks over the worker
interval. Ready counts replacements during refill. Paired divides the
replacement count by the time from the first worker selection or
refill preparation to the later of final readiness and final completion.
Ready p95 runs from committed preparation to committed activation.

| Workload | Slots | Clients | Finished/s | Ready/s | Paired/s | Ready p95 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Small | 1 | 1 | 32.94 → 34.64 | 27.75 → 29.1 | 27.45 → 28.87 | 21.6 → 21.5 |
| Small | 1 | 2 | 37.89 → 35.94 | 44.42 → 45.31 | 31.57 → 29.95 | 28.9 → 29.3 |
| Small | 2 | 1 | 33.54 → 33.41 | 28.19 → 28.05 | 27.95 → 27.84 | 22.2 → 21.9 |
| Small | 2 | 2 | 35.24 → 36.48 | 43.33 → 42.76 | 29.36 → 30.4 | 29.3 → 30.6 |
| Small | 4 | 1 | 34.48 → 32.96 | 28.95 → 27.67 | 28.74 → 27.47 | 22.7 → 24.1 |
| Small | 4 | 2 | 48.03 → 48.28 | 40.5 → 40.78 | 40.02 → 40.23 | 36.4 → 39.2 |
| Small | 8 | 1 | 34.54 → 34.21 | 29.17 → 28.89 | 28.78 → 28.51 | 20.4 → 21.2 |
| Small | 8 | 2 | 46.29 → 46.55 | 39.21 → 39.49 | 38.58 → 38.79 | 40.6 → 37.8 |
| Mixed | 1 | 1 | 31.05 → 28.57 | 29.44 → 26.95 | 23.29 → 21.43 | 22.4 → 21.8 |
| Mixed | 1 | 2 | 30.19 → 32.73 | 45.41 → 46.22 | 22.64 → 24.55 | 27.4 → 27.5 |
| Mixed | 8 | 1 | 34.44 → 33.45 | 26.24 → 25.53 | 25.83 → 25.09 | 27.8 → 25.7 |
| Mixed | 8 | 2 | 45.51 → 45.97 | 35.24 → 35.38 | 34.13 → 34.48 | 49.6 → 53.6 |

The small one-slot comparisons changed direction with submitter count.
With two submitters the busiest principal's p95 from ready to claim
increased from 3.47 to 4.10 seconds. Four slots gave the highest paired
rate with two submitters on both builds. At eight slots the busiest
principal waited at most 11 ms at p95 in those cases. Peak simultaneous
ordinary leases were one, one, three and seven as slots increased, in
line with [worker reservations](../task_scheduling.md#worker-availability-and-reservations).

Mixed throughput fell with one submitter and rose with two at both
slot counts. At eight slots with two submitters, paired throughput
rose from 34.13 to 34.48 per second and ready p95 rose from 49.6 to
53.6 ms. All 24 short runs completed with 7,680 successful tasks,
768 exact replays, 768 conflicts and no 503 retries. Every case
overlapped both physical purging and receipt retirement.

The table below shows maximum queue depth and oldest ready task during
overlap, then the highest case p95 for claim lock acquisition, hold
time, task discovery and administrator capacity reads. Times are in
milliseconds. CPU and WAL cover the interval after seeding until all
terminal commits, divided by all tasks. The SQL probes add overhead.

| Workload and limit | Peak queue | Oldest | Claim call | Held | Discovery | Capacity | CPU ms/task | WAL KiB/task |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Small, eight | 124 | 3686 | 32.1 | 5.2 | 14.7 | 10.9 | 52.25 | 45.42 |
| Small, three | 144 | 4101 | 32.0 | 5.2 | 17.1 | 11.7 | 52.15 | 44.57 |
| Mixed, eight | 137 | 4467 | 41.7 | 6.3 | 15.1 | 12.2 | 55.59 | 47.69 |
| Mixed, three | 140 | 4792 | 41.3 | 6.1 | 15.0 | 20.3 | 56.4 | 47.38 |

Each slot and submitter combination ran once per build. These smaller
queues check the cost at low concurrency. The data does not tell us how
often the manifest limit was reached. The aggregate includes each case's
overlap rates, queue depth and age, per-group waits, claim selection
and lease timings, and reads during refill.

## Next investigation

Compare the cost of preparing several purge intents in one bounded
transaction with the current sequence of individual preparations.
Measure the time spent holding database locks as well as the checkpoint
lock. Retain output priority, held-work rotation, lease fencing and
proof of every intent before deletion. Keep the current publication
and recovery rules. Check the effect on client retries and the peak
number of expired details awaiting removal before adopting any change.

## Reproduce the comparison

Build the control from `3f0a52f2` and the candidate from `fe08ba1c`.
The control image was reused from the [ordered comparison](task_worker_sweeps.md#reproduction).
Its production code matches the control revision. The candidate image
was built before the final test cases were added. Its only production
change was in [task receipt cleanup](../../src/services/deletion_recovery/task_receipts.rs).

From the issue checkout, build one image at a time. The release settings
match the earlier local comparison.

```bash
set -eo pipefail
build_task_image() {
  git archive "$1" | docker build \
    --build-arg 'CARGO_BUILD_FLAGS=-F tls-rustls -F tls-openssl --locked --release --config profile.release.codegen-units=32' \
    --build-arg CARGO_PROFILE_RELEASE_LTO=off --build-arg CARGO_BUILD_JOBS=1 \
    --tag "hubuum-server:task-785-$2" -
}
build_task_image 3f0a52f2 sweep-ordered
build_task_image fe08ba1c cap-three
cargo build --release --locked -p hubuum-scale-benchmark
```

Use the Python 3.11 or later driver alongside this report. Start each
run with a new output directory. The [fixture](../../tests/python/integration/corpus.py)
pins PostgreSQL 18.7. Run the deployments sequentially.

```bash
set -e
task_image() {
  case "$1" in
    eight) echo hubuum-server:task-785-sweep-ordered ;;
    three) echo hubuum-server:task-785-cap-three ;;
    *) return 1 ;;
  esac
}
prefix=target/scaling-785-cap
for tag in eight three three-repeat eight-repeat
do
  dir="$prefix-shared-$tag"
  python3 -I -S tests/python/run.py integration task-retention \
    --image "$(task_image "${tag%-repeat}")" --profile shared \
    --scale-binary target/release/hubuum-scale-benchmark \
    --container-snapshots --sample-checkpoint-sessions \
    --refill-max-batch 1000 --timeout 3600 --steady-seconds 360 \
    --output-directory "$dir"
  python3 -I -S tests/python/run.py integration task-scaling \
    --retention-run "$dir/run-1" --output-directory "$prefix-waves-$tag"
done
run_task_probe() {
  local arm=$1 workload=$2 count=$3
  shift 3
  python3 -I -S tests/python/run.py integration task-scaling \
    --image "$(task_image "$arm")" --workload "$workload" \
    --slots "$@" --count "$count" \
    --output-directory "$prefix-$workload-$arm"
}
run_task_probe eight small 300 1 2 4 8
run_task_probe three small 300 1 2 4 8
run_task_probe three mixed 180 1 8
run_task_probe eight mixed 180 1 8
```

The [replay guide](task_scaling.md#start-with-the-shared-expiry-wave)
explains the counts in `waves.json`. Inspect `windows`, `expiry_backlog_at_s`
and `admission_sessions.windows` for flow, cleanup lag and worker events.
Short runs write one `report.json` per workload and image. Docker Desktop
container snapshots lack the Linux host measurements required for
[P6 qualification](task_retention_measurement.md).
