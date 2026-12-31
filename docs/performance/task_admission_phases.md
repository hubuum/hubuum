# Where admission time goes

[Issue #785](https://github.com/hubuum/hubuum/issues/785) asks how quickly
clients can make replacements ready while workers finish tasks and retire
receipts. The [ordered purge query](task_purge_preparation.md) shortened
cleanup. The APIs still spent most of the first expiry wave holding the
exclusive checkpoint lock.

**The next target is contention on the retention authority.** In both
runs with database wait sampling, over 98% of observations of the API's
initial shared-lock call were lock waits. Waiting for an execution slot
and making that call accounted for 80–84% of cumulative ticket time.
The SQL that actually activates the ticket accounted for 2–3%.

Counting receipt bytes reduced capture decoding time per MiB by 11–14%.
Keep that result separate from capacity claims. The counted runs
completed fewer tasks per second in both comparisons. The direction
of the replacement count and HTTP 503 rates changed between comparisons.
One counted deployment also stopped on HTTP 429. The
[interrupted run](#interrupted-candidate-run) remains part of the evidence.

Treat the counted writer as an isolated optimization on this investigation
branch. The evidence supports cheaper decoding. It does not support a
rollout on throughput grounds.

## What we measured

We kept the ordered query and the consolidated Project 3 migration.
Each shared deployment started with an empty database, two APIs, two workers
with two slots apiece and 10,000 protected dry runs. Thirty-two callers
shared 32 principals. One principal submitted 80% of the initial requests.
Each application container had two CPUs, 512 MiB and a pool of eight.
PostgreSQL 18.7 had four CPUs and 4 GiB. The observer ran in the same VM.
Detail retention was 30 seconds, receipt retention 120 seconds and the
lock acquisition deadline one second.

- **Original** used the image from the integrated purge comparison. It
  establishes repeat variability and has no per-ticket debug events.
- **Profiled** added opt-in timing to that code. Both instrumented images
  emitted `hubuum::task_admission=debug` and `hubuum::task_sweep=debug`.
- **Counted** changed only the receipt size check in the profiled code.
  It feeds the same compact JSON serializer into a bounded counting
  writer. The previous implementation grew and discarded a byte vector
  on every validation, including every receipt decoded from a snapshot.
  Both enforce the same 1,024-byte limit and write the same checkpoint
  format. The change requires no schema or reader upgrade.

Read [the aggregate measurements](task_admission_phases.json) alongside
the [operator guide](../../observability/runbooks/task-queue.md#investigating-a-slow-admission).
The [shared diagnostic workload](task_scaling.md#isolated-shared-baseline)
uses the desktop container engine. These observations do not qualify
[P6](task_retention_measurement.md) or establish sustained capacity at
10,000 receipts.

## How to interpret the clocks

A publisher opens an exclusive session, selects up to 32 waiters and
activates the prefix already protected by the current checkpoint. It
captures and publishes once for any remaining live waiters and activates
them against that checkpoint. Each ticket retains its own transaction,
fence check and result. A caller can receive a result before the last
ticket in its group finishes.

1. Start with the API session events. Their adjacent phases include the
   authenticated read and release. Lock acquisition wait precedes them.
2. For capture, split the database call and transfer from typed decoding
   and validation. The separate publication phase includes signing and
   durable repository work.
3. For activation, compare the time to first and last completion within
   a group. The sum of concurrent transaction times can exceed the hold
   by several times. Pool wait is time before a connection is available.
   The initial lock call includes its round trip. Validation includes
   receipt, application, task and principal checks. The activation call
   performs its own checks. Finish includes result conversion and commit.
4. Attribute an event to the half-open interval in which it finished.
   This can place a group in a different interval from its session.
   Failed publications and rolled-back transactions omit their completion
   events. Group outcomes still count individual failures.

The original image exposes periodic counters. Only intervals with both
scrapes completely inside the window contribute to these totals. Native
before and after scrapes cover complete producer batches and also include
file operations. Neither counter series has the same coverage as the log
events. Replaying the four earlier purge deployments reproduced their
archived session summaries exactly.

## Six-minute refill

The five completed deployments verified terminal timestamps, detail
removal and receipt retirement for all **117,869** admitted tasks.
A sixth stopped before drain. Each rebuild used the same workload
binary. The two comparisons used one deployment per image and sampling
mode. We ran Original, Profiled and Counted, then Counted and Profiled
with PostgreSQL sampling, followed by a fresh Counted run to replace the
interrupted observation. All runs kept the periodic repository counters.
The completed runs recorded no failed settlements or failed worker
tasks. Their HTTP 503 counts match the clients' retry totals.

### Replacement and completion rates

Replacements, HTTP 503 responses per 1,000 accepted replacements and
fresh submission p95 include the entire last producer, including retries.
Completed tasks per second include original and replacement tasks that
finished in seconds 120–360. The last column shows elapsed time to register
the final producer relative to the start of the observation.

| Image | PostgreSQL sampling | Replacements | 503s per 1,000 | p95 ms | Completed/s | Last batch s |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Original | Off | 13,487 | 29.7 | 1,290 | 40.78 | 364.5 |
| Profiled | Off | 13,210 | 33.3 | 1,338 | 44.13 | 363.9 |
| Counted, repeat | Off | 13,912 | 29.5 | 1,298 | 42.90 | 369.1 |
| Profiled | On | 14,297 | 34.8 | 1,331 | 41.58 | 381.4 |
| Counted | On | 12,963 | 38.5 | 1,381 | 37.51 | 361.9 |

The last profiled producer with PostgreSQL sampling extended 21.4 seconds
past the nominal deadline. Compare the fresh and retired bounds inside
the fixed windows as well. In seconds 120–360 the counted image admitted
at least 255 more fresh tasks without sampling and at least 281 fewer with
sampling. Counts from the same original image also varied. In the
[previous integrated run](task_purge_preparation.md#shared-deployment-after-integration)
it accepted 14,065 replacements at 42.55 completed tasks/s.

### First expiry wave and recovery

The first two count columns cover seconds 120–240. The minimum shortfall
subtracts the upper fresh bound from the lower retirement bound. The last
column gives the minimum net gain in seconds 240–360.

| Image | PostgreSQL sampling | Fresh | Retired | Minimum shortfall | Next wave gain |
| --- | --- | ---: | ---: | ---: | ---: |
| Original | Off | 6,648–6,766 | 9,607–9,814 | 2,841 | 1,094 |
| Profiled | Off | 6,345–6,601 | 9,853–9,957 | 3,252 | 853 |
| Counted, repeat | Off | 6,918–7,046 | 9,901–9,987 | 2,855 | 1,057 |
| Profiled | On | 6,877–7,006 | 9,747–9,946 | 2,741 | 997 |
| Counted | On | 5,997–6,326 | 9,765–9,888 | 3,439 | 2,152 |

The counted image's detail and receipt expiry p95 improved in both pairs.
Without PostgreSQL sampling they fell from 13.76 and 12.20 seconds to
9.82 and 9.53 seconds. With sampling they fell from 12.47 and 11.48 to
11.63 and 10.75 seconds. The bounds still show a net loss of receipts
over seconds 120–360 for every completed deployment.

### Capture cost

The following times are from API capture events completed during
seconds 120–360. Dividing total decode time by total MiB transferred
helps account for a smaller ledger when fewer receipts are retained.
The database call includes transfer and can vary independently of decoding.

| Image | PostgreSQL sampling | Captures | Mean capture ms | Query ms/MiB | Decode ms/MiB |
| --- | --- | ---: | ---: | ---: | ---: |
| Profiled | Off | 651 | 60.79 | 5.78 | 3.49 |
| Counted, repeat | Off | 677 | 53.84 | 4.97 | 2.99 |
| Profiled | On | 666 | 57.57 | 5.11 | 3.45 |
| Counted | On | 656 | 53.99 | 5.20 | 3.07 |

## Where individual tickets wait

We ran the counted and profiled images in reverse order with an additional
read-only PostgreSQL observer. It sampled active calls from the two APIs
and two workers every 50 ms. This pair has 4,800 sampling instants per
deployment in seconds 120–360. The largest gap was 60 ms. Each active
backend at an instant contributes one observation, so a busy interval can
contribute several samples. Longer calls are more likely to be observed.

| Activation measurement, seconds 120–360 | Profiled | Counted |
| --- | ---: | ---: |
| Committed API transactions | 13,147 | 12,723 |
| Cumulative transaction time | 415.8 s | 483.9 s |
| Initial shared-lock call | 44.7% | 46.8% |
| API execution slot wait | 35.0% | 36.9% |
| Pool checkout | 0.8% | 0.6% |
| Transaction setup and execution checks | 5.3% | 4.4% |
| Ticket and identity validation | 4.5% | 3.7% |
| Activation SQL | 2.6% | 2.1% |
| Events | 3.9% | 3.2% |
| Conversion and commit | 3.3% | 2.4% |

On both images the median slot wait was one microsecond. Its p95 was
48.94 ms on the profiled image and 62.96 ms on the counted image.
Pool checkout p95 was below 0.6 ms in both. This describes successful
activations and does not rule out checkout failures during settlement.

The lock call includes a database round trip. To see how often PostgreSQL
was waiting, we inspected `pg_stat_activity` and `pg_blocking_pids` for
the calls to `hubuum_task_admission_lock()`. No statement text, backend
IDs, IP addresses or request identifiers enter the published aggregates.

| Active API lock-call observations | Profiled | Counted |
| --- | ---: | ---: |
| Total | 3,579 | 4,373 |
| Waiting on a tuple lock | 2,876 | 3,619 |
| Waiting on a transaction ID | 656 | 725 |
| Worker blockers only | 2,200 | 2,503 |
| API and worker blockers | 1,097 | 1,596 |
| API blockers only | 186 | 194 |
| Blocker no longer visible | 49 | 51 |

The last four rows partition the lock waits. A worker appeared in 93.3%
and 94.4% of these samples respectively. A reported blocker may be
waiting ahead of another transaction. The sample cannot identify the
ultimate holder or distinguish a worker claim from settlement. The APIs
and workers also waited on the exclusive retention call in over 99% of
its active samples in both runs.

### How long a group holds up the next operation

Each API allows seven productive database operations at once with this
pool size. Other requests compete for those slots. We grouped activations
by ticket count and measured from dispatch to the first and last results.
Times are separate medians in milliseconds. A group belongs to the
interval in which it finished.

| Tickets | Profiled groups | Profiled first | Profiled last | Counted groups | Counted first | Counted last |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1–7 | 457 | 12.4 | 15.3 | 519 | 16.6 | 21.5 |
| 8–14 | 809 | 15.7 | 43.5 | 726 | 25.9 | 55.4 |
| 15–21 | 118 | 11.2 | 57.4 | 116 | 13.1 | 69.1 |
| 22–32 | 11 | 13.8 | 60.6 | 13 | 13.9 | 69.4 |

Group setup, including the fence read, accounted for less than 1% of
group time. The delay **after the first result** accounted for 49% on
the profiled image and 44% on the counted image. The largest groups
were rare. Group size was observed under load, so the table cannot
predict the effect of changing the batch limit.

| API lock time for completed sessions | Profiled | Counted |
| --- | ---: | ---: |
| Open and authenticate | 36.73 s | 32.41 s |
| Activate covered tickets | 40.09 s | 44.91 s |
| Capture | 38.36 s | 35.37 s |
| Publish | 39.75 s | 37.36 s |
| Activate newly protected tickets | 16.58 s | 19.82 s |
| Total including selection and release | 171.66 s | 170.03 s |

The counted image spent 7.31 fewer seconds on opening and capture together.
Both activation phases combined took 8.06 more seconds. Each individual
ticket still completed in its own transaction, and no activation group
in these windows reported a failed ticket.

## Checking two snapshot costs in isolation

### Counting encoded bytes

We generated 10,000 import receipts for 32 principals in a native release
consumer. Half were terminal and half still permitted execution. We
compared every returned count with the length of the actual compact JSON.
We rotated the measurement order and discarded three warm-ups before
recording 30 measurements per method in each of three runs. The table
shows medians in milliseconds for all 10,000 receipts.

| Method | Run 1 | Run 2 | Run 3 |
| --- | ---: | ---: | ---: |
| Encode to a new vector and take its length | 7.22 | 7.20 | 7.24 |
| Count with the bounded writer | 4.29 | 4.38 | 4.35 |
| Decode the vector of receipts with the new check | 13.91 | 14.00 | 13.84 |

The size check alone took about 40% less time. Decoding includes this
check as well as allocation, parsing, validation and dropping the result.
The test suite also compares lengths for maximum-width receipts across
task kinds, fingerprint versions and outcomes, including archive scopes.

### Storing a pre-rendered receipt

A separate experiment used copies of the receipt table and indexes on
native PostgreSQL 18.7. A stored generated `json` column rendered the
authoritative `jsonb` material on writes. We aggregated either column
in principal and protected-key order and checked byte equality on every
pair. The fixture used varied synthetic keys, fingerprints and identities.
Each run inserted 10,000 records and settled the 5,000 remaining open
receipts. The transaction rolled back after the probe.

Each read figure is the median of three run medians. Each run alternated
order for 20 measured pairs after four warm-ups. Write figures come from
the top plan node in `EXPLAIN (ANALYZE, WAL, TIMING OFF)`. Relation sizes
include indexes and TOAST. MB here is 1,000,000 bytes.

| Work | Render on read | Generated column |
| --- | ---: | ---: |
| Aggregate with half terminal | 14.46 ms | 15.51 ms |
| Aggregate with all terminal | 26.07 ms | 16.92 ms |
| Insert WAL | 15.24 MB | 23.00 MB |
| Settlement WAL | 8.03 MB | 12.14 MB |
| Relation after insert | 13.14 MB | 23.38 MB |
| Relation after settlement | 19.82 MB | 34.44 MB |

**Keep the current schema.** Rendering on write improved the settled read
but slowed the mixed read in all three runs. It added about 51% to
insert and settlement WAL. The probe omits the surrounding authority
functions, locking and transfer to the application.

## Smaller deployments

Each case starts with 60 tasks. The short probes submit 300 small imports
at one worker slot or 180 mixed replacements at eight slots. The paired
rate divides the number of replacements by the time from the earlier of
worker and refill start to the later finish. The p95 columns measure time to ready. Each client count runs in
its own fresh deployment. The second pair reversed image order.

| One slot | One client, paired/s | One client p95 ms | Two clients, paired/s | Two clients p95 ms |
| --- | ---: | ---: | ---: | ---: |
| Profiled | 29.40 | 19.79 | 28.97 | 25.52 |
| Counted | 29.46 | 20.46 | 29.53 | 28.86 |
| Counted, repeat | 29.50 | 20.20 | 29.50 | 25.91 |
| Profiled, repeat | 29.84 | 19.89 | 30.95 | 26.37 |

The paired rate moved in opposite directions across the two comparisons
at both client counts. With one client the counted image took slightly
longer to reach ready at p95 in each pair. No small deployment retried a
503.

| Eight slots, mixed | One client, paired/s | One client p95 ms | Two clients, paired/s | Two clients p95 ms |
| --- | ---: | ---: | ---: | ---: |
| Counted | 26.97 | 21.94 | One failure | Incomplete |
| Profiled | 27.47 | 24.40 | 33.63 | 65.45 |
| Profiled, repeat | 26.52 | 22.27 | 35.98 | 49.13 |
| Counted, repeat | 27.74 | 23.55 | 36.93 | 44.55 |

One replacement export failed in the first counted deployment with
two clients. That deployment recorded 239 successes, one failed export
and one `task_capacity_resident_bytes` refusal. The export acquired its
lease 670 ms after the first selection began and failed at 725 ms.
The first purge committed at 1,293 ms and the first retirement at
2,335 ms. The repeat completed all tasks. Keep both outcomes when
assessing the change.

## Two different capacity failures

### Concurrent exports

In the [two earlier failures](task_purge_preparation.md#two-exports-failed-before-the-first-recorded-purge),
three other exports for the same principal held leases at each failed
claim. The leases alone cannot show which reservations were live. Of
640 exports in the eight original mixed deployments with eight slots, 36 acquired a lease
with three such peers. Two of those 36 failed. All 604 with fewer peers
succeeded. In the eight new mixed deployments, one of 41 exports
with three peers failed and all 599 with fewer peers succeeded.

The worker regression `overlapping_exports_exhaust_principal_bytes_until_one_publishes`
holds three real export drivers after they bind their output. Each
reservation includes a 256 MiB spool, 256 KiB for output and 256 KiB
for the manifest. Four need 1,026 MiB against the default 1,024 MiB
principal limit. The fourth bind returns `ResidentBytes` and the worker
records a failed task. Once one of the three finishes, a replacement
succeeds with the other two still paused. This establishes a mechanism.
The original logs cannot establish reservation overlap at the time of
either failure. Keep the existing limits when comparing admission.

### Settlement after a pool timeout

In [the interrupted refill](task_cleanup_batches.md#one-candidate-run-stopped-during-refill),
one API reported seven connection timeouts, six unavailable settlements
and six requests requiring reconciliation. The same API had no activation
longer than a second in the affected producer interval. The observation
does not tie a timeout to any individual transaction.

The PostgreSQL regression
`settlement_pool_timeout_preserves_owner_until_exact_retry` holds the
only connection through an actual settlement timeout. The original
owner still occupies capacity, so another request for the same principal
is refused. Retrying settlement with the original permit releases that
owner. Replaying the permit cannot release either the peer or its
replacement. The old owner can no longer execute work.

The middleware currently consumes the permit on the first attempt and
returns a reconciliation error on failure. A separate change could test
a bounded retry using that same permit after a transient failure.
This experiment leaves the retry policy unchanged. The regression does
not identify the cause of the original pool stall.

### Interrupted candidate run

The first counted deployment accepted 12,580 replacements in 18 complete
batches. Refill 253 then accepted 66 and returned HTTP 429 for 934.
This deployment has no verified drain. We kept its evidence out of the
completed-run rates and retained the failure in the aggregate report.

| During the interruption | API 0 | API 1 |
| --- | ---: | ---: |
| Pool checkout timeouts | 6 | 6 |
| Unavailable settlements | 5 | 6 |
| HTTP 429 responses | 462 | 472 |
| Completed activations from producer entry through shutdown | 35 | 25 |
| Longest of those activations | 42.74 ms | 26.69 ms |

The remaining checkout timeout affected logical identity resolution.
One worker held the repository for 4.43 seconds, including 3.03 seconds
in purge. The other worker then held it for 1.04 seconds. The first API
recorded four HTTP connections and four transactions taking over 2.5
seconds, including authentication reads and request admission. These
observations overlap. They cannot establish which connection or statement
started the stall. One worker reported a task interrupted by graceful
shutdown when the driver tore down the failed deployment.

## Following the lock waits

The [follow-up measurements](task_retention_locks.md) separate worker claims
and terminal settlement.
The [worker claim and completion paths](../../crates/hubuum-storage-postgres/src/operations/task_execution.rs)
and [API creation](../../crates/hubuum-storage-postgres/src/operations/task_queue.rs)
request the exclusive retention lock. The
[activation transaction](../../crates/hubuum-storage-postgres/src/operations/task_retention/admission.rs)
takes a shared lock. A long exclusive section can leave the API holding
execution slots and the checkpoint while waiting for PostgreSQL.

Claims take the lock before maintenance checks, waiting-task work, scheduling,
lease updates, events and fencing. Even empty polls spend time inside this
lock. The follow-up keeps pool size, execution slots and retry policy fixed.

A separate scheduling experiment could overlap capture with activation
of an already protected prefix. The two sampled runs had 654 and 642
sessions with both kinds of work. Summing the shorter of those two
phases per mixed session gives an optimistic ceiling of 30.9 and 30.0
seconds respectively in the 240-second window. This ignores extra
contention and cancelled waiters. Publication would still need to preserve
covered callers' results and checkpoint ordering.

## Reproducing the measurements

Use the [shared run prerequisites](task_scaling.md#start-with-the-shared-expiry-wave).
Start from a clean checkout of `a98f71c8` and build the counted image. To build the
profiled image in a disposable source copy, use the original receipt size
implementation from `230665c0`. The two builds must share the same
instrumentation, PostgreSQL version, workload generator and migration.

```bash
set -euo pipefail
umask 077
stage=$(mktemp -d)
cargo build --release --locked -p hubuum-scale-benchmark
git archive HEAD | tar -x -C "$stage"
tar -cf - src crates/hubuum-storage-{core,postgres}/src | tar -xf - -C "$stage"
execution=crates/hubuum-storage-postgres/src/operations/task_execution.rs
git show "230665c0:$execution" > "$stage/$execution"
migration=crates/hubuum-storage-postgres/migrations/2026-12-29-000001_workload_lifecycle/up.sql
git show "230665c0:$migration" > "$stage/$migration"
receipt=crates/hubuum-storage-core/src/task_retention/record.rs
for arm in counted profile
do
  if [ "$arm" = profile ]
  then
    git show "230665c0:$receipt" > "$stage/$receipt"
  fi
  docker build --build-arg 'CARGO_BUILD_FLAGS=-F tls-rustls -F tls-openssl --locked --release' \
    --build-arg CARGO_BUILD_JOBS=4 --tag "hubuum-server:task-785-$arm" "$stage"
done
prefix=target/scaling-785-admission
for arm in profile counted
do
  dir="$prefix-shared-$arm"
  python3 -I -S tests/python/run.py integration task-retention \
    --image "hubuum-server:task-785-$arm" --profile shared \
    --container-snapshots --sample-checkpoint-sessions \
    --scale-binary target/release/hubuum-scale-benchmark \
    --refill-max-batch 1000 --timeout 3600 --steady-seconds 360 \
    --output-directory "$dir"
  python3 -I -S tests/python/run.py integration task-scaling \
    --retention-run "$dir/run-1" --output-directory "$prefix-waves-$arm"
done
```

Inspect `admission_sessions.windows` in each `waves.json`. The
`api_admissions` section contains `sessions`, `captures`, `groups` and
`activations`. Use `groups.by_source` for covered and published tickets.
The replay checks the timing sums and outcome counts, and requires
evidence from both APIs. Older images omit this section. Retain raw
tokens, repository keys, logs and per-task data in private storage.

For the additional PostgreSQL pair, reverse the image order. After both
workers start, sample `pg_stat_activity` in the disposable database every
50 ms through second 360. Match the two API container addresses and
active statements beginning with
`SELECT public.hubuum_task_admission_lock()`. Record the wait type and
event. For lock waits, map the roles of all backends returned by
`pg_blocking_pids(pid)` using the same activity snapshot. Count each
waiting backend once per sample even when multiple blockers appear.
The observer adds one read-only session to these runs.

For short runs, use the [purge comparison commands](task_purge_preparation.md#reproducing-the-original-comparison)
with these two image tags. Test 300 small replacements at one slot
in both orders and 180 mixed replacements at eight slots in between.
Repeat the mixed tests in reverse order. Give each run a fresh output
directory.
