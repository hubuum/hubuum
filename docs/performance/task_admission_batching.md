# Protected task admission under load

[Issue #785](https://github.com/hubuum/hubuum/issues/785) asks how quickly the
service can finish tasks and admit replacements while cleanup is running.
The [previous measurements](task_scaling.md#controlling-the-start-of-refill)
showed that reducing PostgreSQL reads made activation faster but left much
of the delay before that transaction. This experiment changes how long the
API waits for more reservations before opening a checkpoint session.

**Keep the shorter window for light traffic.** With one client, paired
throughput improved across every measured worker count and workload,
including the repeats. Two-client results varied. At eight slots with
mixed work, a single client saw higher p95 readiness latency in both
runs. The [shared expiry results](#first-shared-expiry-wave) show no
clear sustained gain. No release or qualification gate changes.

## What changed

The [control](https://github.com/hubuum/hubuum/commit/b2dfe84992ba889949be036626255460c8f96a91)
includes the activation optimization and the [four publisher timers](../../observability/runbooks/task-queue.md).
A publisher with fewer than 32 tickets waits 10 ms for more tickets to arrive.
A client issuing one request at a time pays that delay on every new task.

The candidate starts with 2 ms when one or two tickets are waiting and no
other local protected submission is reserving capacity. It checks again
after that short wait. If more work has arrived, it can use the balance
of the original 10 ms. With three to 31 tickets or a reservation in progress,
it starts with the full window. A full batch proceeds immediately.

The count is local to one API process. A guard releases it on completion,
error or cancellation. A stale count can affect when the publisher starts
looking for a session. It grants no capacity. The same publisher still takes
at most 32 tickets in queue order after opening and verifying the repository.
It keeps the one-second acquisition budget, ten-millisecond busy retry and
separate fenced activation transaction for each ticket. There is no schema,
client, storage adapter or configuration change.

## Small dry runs

Each arrow goes from control to candidate. The [metric definitions](task_scaling.md#reading-the-evidence)
explain the different time windows for completions, replacements and pairs.
The [aggregate data](task_admission_batching.json) include queue ages and
depths, foreground reads, claim timings, cleanup, CPU, WAL and waits by
task kind and principal. The first comparison used one run per case. All
5,760 tasks succeeded. Every case overlapped both cleanup paths.

| Slots | Clients | Finished/s | Ready/s | Pairs/s | Ready p95 ms | Activation p95 ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 27.66 → 33.38 | 23.24 → 28.09 | 23.05 → 27.82 | 25.64 → 21.17 | 4.82 → 6.54 |
| 1 | 2 | 35.08 → 33.38 | 40.60 → 44.31 | 29.23 → 27.82 | 32.40 → 28.80 | 6.85 → 7.36 |
| 2 | 1 | 28.09 → 32.69 | 23.60 → 27.52 | 23.41 → 27.24 | 25.49 → 21.84 | 4.66 → 6.42 |
| 2 | 2 | 35.70 → 36.32 | 39.41 → 43.80 | 29.75 → 30.26 | 33.70 → 29.77 | 6.52 → 6.89 |
| 4 | 1 | 28.36 → 34.92 | 23.78 → 29.43 | 23.64 → 29.10 | 25.82 → 20.27 | 4.29 → 5.72 |
| 4 | 2 | 46.39 → 48.33 | 39.07 → 40.86 | 38.66 → 40.28 | 39.94 → 36.08 | 10.58 → 10.48 |
| 8 | 1 | 28.33 → 33.75 | 23.85 → 28.48 | 23.61 → 28.13 | 26.09 → 21.80 | 3.83 → 4.60 |
| 8 | 2 | 45.59 → 45.59 | 38.66 → 38.58 | 37.99 → 37.99 | 44.87 → 37.97 | 7.34 → 8.94 |

With one client, mean gathering time fell from about 12.2 ms to 3.5 ms.
The measured duration includes waking the Tokio task. Paired throughput
rose by 16–23% even though p95 for the activation transaction increased at
every slot count. With two clients the paired change ranged from −4.8% to
+4.2%. The one-slot queue already stayed populated during overlap. Its
longest ready-to-claim wait increased from 3.91 to 4.30 seconds.

At eight slots with two clients, mean gathering time fell from 11.24 to
8.59 ms. Mean successful session acquisition fell from 7.64 to 7.10 ms.
Publication took 5.18 ms and activation 6.23 ms per successful group on the
candidate. Only groups needing a new checkpoint pay the publication cost.
During overlap the candidate finished 46.17 tasks/s and made 38.58/s ready.
The queue was empty 73.0% of the time and the claim lock was held for an
estimated 23.2%. The claim lock call took 32.21 ms at p95, selection
1.69 ms, lease recording 0.68 ms and the execution fence 0.07 ms.
Container CPU rose from 19.59 to 20.00 seconds. WAL rose from 16.01 to
16.04 MiB. Extra workers still spent much of their time waiting for work.

### Reversing the run order

The repeat ran the candidate first and started at eight slots. It used
the same 300 replacements and 60 seed tasks per case. All 2,880 tasks
succeeded. With one client the paired gains repeated at both slot counts.
With two clients the one-slot loss did not repeat. At eight slots paired
throughput differed by about 1%. Readiness p95 fell in all four comparisons.

| Slots | Clients | Finished/s | Ready/s | Pairs/s | Ready p95 ms | Activation p95 ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 1 | 28.00 → 33.56 | 23.55 → 28.32 | 23.33 → 27.97 | 26.89 → 21.72 | 4.07 → 4.62 |
| 8 | 2 | 46.33 → 46.80 | 39.28 → 39.75 | 38.60 → 39.00 | 43.55 → 39.38 | 7.72 → 8.86 |
| 1 | 1 | 28.85 → 33.40 | 24.18 → 28.13 | 24.04 → 27.84 | 25.71 → 23.01 | 5.72 → 6.36 |
| 1 | 2 | 35.29 → 35.29 | 41.56 → 43.28 | 29.41 → 29.40 | 33.32 → 30.86 | 7.15 → 7.31 |

## Mixed imports and exports

Real collection creation and class export used 60 seed tasks and 180
replacements per case. Both images started refill with 59 or 60 seed tasks
unfinished. All 1,280 imports and 640 exports succeeded. With one slot and
two clients, just one detail purge committed during overlap on the control
and six on the candidate. Receipt retirement counts were 48 and 50.

| Slots | Clients | Finished/s | Ready/s | Pairs/s | Ready p95 ms | Activation p95 ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 28.95 → 30.29 | 21.91 → 28.21 | 21.71 → 22.72 | 28.33 → 20.56 | 7.47 → 6.67 |
| 1 | 2 | 29.41 → 30.26 | 43.62 → 44.22 | 22.06 → 22.70 | 30.96 → 31.86 | 8.97 → 9.53 |
| 8 | 1 | 28.93 → 34.34 | 22.05 → 26.18 | 21.69 → 25.76 | 28.90 → 31.75 | 7.70 → 6.09 |
| 8 | 2 | 43.82 → 46.98 | 33.62 → 36.27 | 32.87 → 35.24 | 43.58 → 58.74 | 24.61 → 18.82 |

At eight slots with two clients, paired throughput rose 7.2%. Readiness
p95 rose 15.16 ms. The client saw fresh HTTP p95 rise from 97 to 122 ms.
The time from reservation commit to the start of activation rose from
33.21 to 41.01 ms at p95, although **mean** session acquisition fell from
9.92 to 6.54 ms. Stage means can hide slow individual requests.

Six of the control's nine slowest replacements and seven of the candidate's
committed their reservations while the seed was still running. To reproduce this split,
sort the 180 replacement tasks by descending time from reservation commit to
activation commit. Compare each reservation commit with the last seed
success commit. For the 168 control and 170 candidate reservations committed
after that point, readiness p95 was 33.92 and 37.51 ms respectively.
This split describes different subsets. The full comparison includes startup.

The busiest principal's 96 replacement imports waited 194 ms at p95 to
start on the control and 130 ms on the candidate. Its 48 exports waited
11 and 34 ms respectively. All three principals started all their requests.
Each lighter principal had only 12 imports and six exports.

### Repeating the mixed cases

With the candidate first, all 960 tasks finished and both throughput gains
repeated. With two clients the control's readiness p95 changed more between
runs than the candidate's. The first run's 15.16 ms gap reversed to a
1.38 ms advantage. Seven of the slowest nine reservations on both images
committed before the last original task finished. With one client the
candidate had worse readiness p95 in both runs, even though its p95 after
the last seed task finished was lower each time.

| Slots | Clients | Finished/s | Ready/s | Pairs/s | Ready p95 ms | Activation p95 ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 1 | 28.77 → 34.30 | 21.96 → 26.20 | 21.58 → 25.72 | 26.30 → 33.03 | 8.25 → 5.98 |
| 8 | 2 | 45.13 → 47.25 | 34.68 → 36.30 | 33.85 → 35.43 | 57.50 → 56.12 | 26.47 → 24.65 |

Across all 36 timed short cases, the service completed 11,520 tasks. The
clients confirmed 1,152 exact replays and 1,152 expected conflicts. No
request required a 503 retry. Clients sampled both discovery and capacity
1,379 times.

## First shared expiry wave

The [archived shared runs](task_scaling.md#replaying-the-archived-shared-runs)
had 18,991 HTTP 503 retries across ten runs. The admission timeout counter
matched the retry count in each run. The same was true of the 555 retries
on the [original local baseline](task_scaling.md#isolated-shared-baseline).
Those records lack separate publisher stage measurements.

Each new shared run used 10,000 protected dry runs, 32 callers, two API
replicas and two worker processes with two slots each. The observer started
after admission and worker startup. It allowed 360 seconds of replacement
traffic, then waited for cleanup to drain. The control ran first, followed
by the candidate and a fresh control. No other benchmark, Rust suite or
build ran during timing.

The first wave covers seconds 120–240. Each range independently bounds the
number of physical changes. Subtract the upper bound on fresh admissions
from the lower bound on retirements for the smallest possible shortfall.
Original completions exclude replacement tasks. The last column covers the
entire refill interval, from 120 to 360 seconds.

| Image | Mean occupancy | Fresh admissions | Retirements | Minimum shortfall | Original completions | Refill occupancy |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Control, first | 81.63% | 5,665–5,856 | 8,882–9,032 | 3,026 | 928 | 75.29% |
| Candidate | 81.96% | 5,628–5,929 | 8,749–8,938 | 2,820 | 1,029 | 76.83% |
| Control, repeat | 81.78% | 5,623–5,826 | 7,789 | 1,963 | 1,293 | 77.21% |

The first-wave admission ranges overlap. The repeated control had a smaller
shortfall because it retired at least 960 fewer receipts than the candidate.
The candidate replaced at most 67.8% of first-wave retirements. Across the
full 120–360 seconds the candidate admitted 11,207–11,271 replacements.
The repeated control admitted 10,814–11,826. A final batch of 1,000 in the
repeat crossed the cutoff. Counting it in full would overstate the evidence
for faster admission.

### Publisher timings

These are mean milliseconds per successful operation across both APIs,
weighted by call count. Only producers wholly inside the first wave
contribute. The last column counts callers that were refused after a
busy session. A single unsuccessful session can affect many callers.

| Image | Complete batches | Crossing batches | Gather | Session | Publish | Activate | Timed-out callers |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Control, first | 9 | 1 | 10.72 | 401.76 | 151.68 | 32.31 | 281 |
| Candidate | 9 | 2 | 10.55 | 401.96 | 149.39 | 36.04 | 228 |
| Control, repeat | 8 | 2 | 10.77 | 422.68 | 153.91 | 34.57 | 278 |

Counting all import 503 responses by server completion time in the same
window gives **283, 278 and 280** respectively. The candidate's crossing
batches account for 50 of those responses. The complete-batch count alone
overstates the reduction. The logs reconcile with the full refill retry
totals below.

In these three runs the host status process could acquire a lock even
while a container held it. The API and worker containers did exclude
each other. The [updated snapshot driver](task_scaling.md#start-with-the-shared-expiry-wave)
runs status in a sibling container. Repeat both arms with the same driver
before comparing status contention.

The candidate acquired 280 sessions and failed to acquire 42. It needed
243 fresh publications and activated 518 groups. These stages have different
denominators. Session acquisition includes retry sleeps and verification
when opening the repository. It does not isolate time spent waiting for the
lock. The separate `verify` series includes other checkpoints too.

### Drain and error review

These totals include producers that crossed the cutoff. The two expiry
columns give p95 verification lag for deadlines in the steady interval.
Drain time starts with the observer. The initial admissions precede it.

| Image | Initial seconds | Replacements | HTTP 503 retries | Detail p95 s | Receipt p95 s | Drain s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Control, first | 95.8 | 11,636 | 587 | 13.83 | 12.53 | 545.8 |
| Candidate | 86.1 | 11,271 | 619 | 12.12 | 11.45 | 530.6 |
| Control, repeat | 88.6 | 11,827 | 761 | 12.89 | 14.51 | 551.7 |

The first control had 586 admission timeouts and one failed activation group.
At 360.6 seconds one API logged a two-second PostgreSQL pool timeout. A
worker reported a projected task with a start time later than its update
at 361.0 seconds. Two authentication cleanup operations timed out. A worker
recovered an expired lease 60.7 seconds after the projection failure. The
logs do not establish the cause of the inverted timestamps or tie both
worker messages to one task. These errors occurred in the last batch
and drain. Keep the first control as a diagnostic. A drain confirms physical
cleanup and terminal status. It cannot establish that every task succeeded.

All three runs drained, with no censored or unknown steady expiry deadlines
and no reported unsettled work at shutdown. Neither the candidate nor the
repeat logged a worker iteration error or recovered an expired lease.
Every 503 retry in those two runs matched an admission timeout in the
aggregate. The candidate used 1,716 container CPU seconds and generated
946.7 MiB of WAL. The repeated control used 1,815 seconds and 976.5 MiB.
Those totals include different amounts of work and drain time.

**[Follow-up experiment](task_checkpoint_sessions.md).** Measure how long
the APIs and maintenance workers each hold the repository session.
On the candidate, successful session
acquisition took about 402 ms during the first wave, compared with
10.6 ms for gathering. Test whether less work can be done while holding
the session. Keep verification, durability, authority checks and ordered
activation intact. Track actual retirements alongside admissions and
original completions. Include a check for rejected worker claims before
treating a completed drain as a successful workload.

## Additional correctness checks

On the candidate, one and two clients at one and eight slots completed
960 large dry runs and 960 replay-heavy imports. The large requests each
planned 128 collections with 512-byte descriptions. The clients confirmed
1,056 exact replays and 576 conflicts across these two workloads. Both
cleanup paths ran in every case. No request needed a 503 retry. These
tests shared the host with the Rust suite. Exclude their timings.

The [earlier failed export](task_scaling.md#mixed-service-runs-on-december-29)
overlapped three other export leases for the same principal. Leases alone
do not prove simultaneous spool reservations. A [storage regression test](../../src/tests/storage_contract/artifacts.rs)
holds three bound outputs under the defaults. A fourth 256 MiB spool plus
reserved output and manifest space exceeds the principal's 1 GiB limit.
Both adapters reject the fourth binding, allow a different principal on
the same worker and accept the original retry after publication frees space.
The first failure's cause remains unknown. The limits are unchanged.

## Claim rollback after the comparison

The first control exposed a separate PostgreSQL failure path. The adapter
committed the scheduler turn and lease before converting the returned row
to a validated task. A rejected row could therefore leave a lease with
no worker to renew it.

The [regression](../../crates/hubuum-storage-postgres/tests/task_retention.rs)
uses a resumed reindex task whose valid original start and update timestamps
are ahead of the database clock. Claiming keeps the original start while
the trigger supplies an earlier update. Before the fix the call returned
an error, but the successful claim count increased from zero to one and
the scheduler advanced. This reproduces the failure mechanism without
assuming why the original control's timestamps were inverted.

The fix validates the projection and lease before commit. An invalid claim
rolls back the turn, lease, event and execution fence. It does not repair a
persistently invalid record or weaken timestamp checks. The timing results
above precede this correction.

## Reproduce the comparison

Use the [same environment](task_scaling.md#local-environment-on-december-29)
and the same host binaries for both images. The local ARM64 builds use the
production Dockerfile and both TLS features. For faster iteration, both
disable link-time optimization and use 32 code generation units. Compare
within this pair. The earlier service results used different compiler settings.

Build each image in its own checkout, the control at `b2dfe849` and the
candidate at `b94678e7`. Set `arm` to `control`
or `adaptive` to identify the image.

```bash
docker build --build-arg 'CARGO_BUILD_FLAGS=-F tls-rustls -F tls-openssl --locked --release --config profile.release.codegen-units=32' \
  --build-arg CARGO_PROFILE_RELEASE_LTO=off --build-arg CARGO_BUILD_JOBS=6 \
  --tag "hubuum-server:task-785-window-$arm" .
```

Use the current measurement driver for both. The local runs reused the
first round's native client and observer helper. Their digests are in the
aggregate data. Use fresh output directories and keep the host free of
other builds or tests during timed runs.

```bash
cargo build --release --locked -p hubuum-scale-benchmark
cargo build --release --locked --features embedded-migrations --bin hubuum-admin
for workload in small mixed
do
  for arm in control adaptive
  do
    args=()
    if [[ $arm == adaptive ]]; then
      args=(--baseline "target/$workload-control/report.json")
    fi
    if [[ $workload == small ]]; then
      args+=(--slots 1 2 4 8 --count 300)
    else
      args+=(--slots 1 8 --count 180)
    fi
    python3 -I -S tests/python/run.py integration task-scaling \
      --image "hubuum-server:task-785-window-$arm" --workload "$workload" \
      --output-directory "target/$workload-$arm" "${args[@]}"
  done
done
```

Repeat `small` in reverse image order with `--slots 8 1 --count 300` and
repeat `mixed` in reverse image order with `--slots 8 --count 180`. Use
fresh directories and omit `--baseline` when the candidate runs first. To
exercise the [other recipes](task_scaling.md#workload-examples), use
`--workload large` or `--workload replay` with `--slots 1 8 --count 180`.
For the shared runs, follow the [360-second procedure](task_scaling.md#start-with-the-shared-expiry-wave)
with `--container-snapshots` in control, candidate, control order. These measurements lack a
Linux host trace and cannot qualify sustained 10,000-task operation.
