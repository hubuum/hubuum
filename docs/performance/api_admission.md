# Expensive API admission measurements

This report records the diagnostic baseline for [#521](https://github.com/hubuum/hubuum/issues/521).
The server now reserves shared capacity for authenticated aggregate, history,
audit, import and export requests. The [request admission guide](../api_request_admission.md)
describes the policy, error responses, packaged replica tests and upgrade steps.
The [lifecycle budgets](lifecycle_budgets.md) define H5 qualification.

## Selected operations and current bounds

Measure aggregates, retained history and audit reads first. These operations can
return a small page after doing substantial database or authorization work.
Import/export submission remains in #521's scope; measure its preparation work
separately from worker execution and coordinate its integration with #508.

| Operation | Existing execution and cost | Existing bound and measurement gap |
| --- | --- | --- |
| Class object aggregates | `src/services/object_aggregates.rs` delegates to the PostgreSQL aggregate operation. Locally authorized plain values use SQL aggregation; computed values and delegated authorization use candidate batches. Grouping and exact totals can process more source rows than the returned page. | At most three grouping dimensions and four measures. Production candidate pages target 500 rows, with one-row lookahead and an 8 MiB encoded batch bound; delegated intermediate aggregates have an 8 MiB bound. A request admits up to 10,000 source identities in the target class and token scope before applying item filters. Candidate reads across batches, including repeated lookahead, share a 64 MiB compact JSON ceiling. Local SQL grouping reserves 64 MiB against saved object charges across grouping, counted continuations and computed-predicate source checks. The PostgreSQL work table below measures buffer accesses independently. |
| Retained resource history | `src/services/history.rs` and `history/navigation.rs` authorize history reads. PostgreSQL list operations optionally count matching retained versions before fetching a cursor page; handlers enrich captured principal identities. | The six ordinary history lists share 10,000 selected versions and 64 MiB of logical input across page lookahead and delegated authorization fetches in one request. Exact counts separately stop at 10,001 visible matches. Selective predicate scans still need measurement. |
| Class population as of an instant | `src/api/v1/handlers/classes/history_population.rs` resolves the historical class, loads retained object versions and enriches names. Its cursor binds the instant, filters and authorization context. | Fetched object versions share the request’s row and byte allowance across authorization batches. Exact totals stop above 10,000. Effective-version selection and retained-gap correspondence need separate measurement. |
| Audit events | `src/api/v1/handlers/events.rs` resolves visible collections before `list_audit_events`; PostgreSQL counts, pages and enriches events within a read snapshot. | The page charges 256 bytes per event plus text, metadata, identity evidence, authorized snapshots and each use of a resolved principal name. PostgreSQL reads stored byte counts before selecting payloads. Related readers exclude source snapshots. The 64 MiB allowance covers cursor lookahead. Exact totals and unpaged selections stop after 10,001 visible matches. Predicate scan cost still requires measurement. |
| Import submission | `src/api/v1/handlers/imports.rs` validates the decoded request, handles credential approval when applicable, serializes/hashes it and captures scope before task submission. | Existing task admission applies when creating the durable task. It does not account for all preparation already performed by the HTTP request. Measure input size and preparation separately. |
| Export submission | `src/services/exports/submission.rs` serializes/hashes the request, prepares the runtime and validates it before finding or creating a task. After checking for a protected retry, template submission authorizes the stored name and collection, then reads the matching run settings in one snapshot. The 64 MiB allowance counts accepted request-body chunks, UTF-8 settings text, a four-byte class ID when present, and serialized JSON. PostgreSQL measures its JSONB text representation when a template is written. Submission reads the stored count before it selects the settings. The memory adapter measures compact JSON. The worker loads rendering text. | Task idempotency can avoid a second task reservation, but request preparation has already done work. Cumulative preparation costs across physical attempts still require workload qualification. |

The default page size is 100 and the default maximum is 250, configured through
`HUBUUM_DEFAULT_PAGE_LIMIT` and `HUBUUM_MAX_PAGE_LIMIT`. Cursor pagination may fetch
one additional row to detect continuation. A page size is not a scan budget.
Plain SQL aggregate queries still group their eligible source rows when exact
group totals are disabled. Computed/delegated batching bounds each batch, while
its loop can continue through the eligible source population.

These observations describe the checked-in implementation. Small test-only
aggregate batch limits are not production defaults. See the source bounds in
`crates/hubuum-storage-postgres/src/operations/object_aggregate.rs`,
`object_aggregate/bounded_json.rs`, `event_audit.rs` and `history.rs`.

A local PostgreSQL 18.7 upgrade rehearsal backfilled a 64 MiB JSON string
snapshot on one retained event in 71 ms, including index and trigger creation.
Its direct measurement was 67,109,271 bytes. The same event cost 405 bytes with
both snapshots redacted. Inserting 1,000 small events with the identity and
measurement triggers enabled took 126 ms. Both timings include a local psql
invocation. The fixture used a compressible snapshot and 32 MiB shared
buffers. These single-run figures describe the fixture only.

## Measurement contract

Use reproducible, isolated fixtures and preserve correctness checks alongside
cost evidence. Vary source population, retained versions, payload size, filter
selectivity, group cardinality and exact-total selection. Keep local and delegated
authorization results separate. Record warm-up and every measured sample; report
medians and tail observations without describing small samples as reliable
production percentiles.

| Evidence | Meaning and limits |
| --- | --- |
| Fixture recipe and counts | Expected source population, retained versions, payload shape and visibility. Fixture rows are not measured physical scans. |
| Elapsed time and SQL statement count | Application/storage cost for the declared boundary. Fixed round trips do not establish fixed scan, CPU or memory cost. |
| Returned rows and encoded result bytes | Size of the measured serialization only. State whether it includes HTTP enrichment, headers and framing. |
| PostgreSQL plan evidence | Record actual rows/loops, filtered rows, buffers and temporary I/O when collected. Do not sum parent/child plan rows as distinct source candidates. Buffer accesses are not unique encoded input bytes. |
| Memory and concurrency | Measure process RSS, active reservations and database work separately. A sequential request timing is not multi-replica admission evidence. |
| Environment | Record source revision, build mode, database version/settings, fixture size, authorization mode and concurrency. Unmeasured values remain unknown. |

Current query-budget regressions in `src/tests/storage_performance.rs` provide
instrumentation and correctness checks. They do not establish a safe concurrent
request limit. Measurements in this slice must identify any HTTP, authorization,
serialization or physical-I/O work outside their execution boundary.

### Reproducing the diagnostic run

The ignored `api_admission_measurement` test in `tests/api_platform_suite/`
exercises authenticated requests through the Actix test application and reads
each response body. Its initial cases are class aggregates grouped by name,
collection history and collection-filtered audit events. Each uses an ordinary
locally authorized principal, a page size of 25, 1,000 or 10,000 source rows,
and `include_total=false` or `true`. Each case has five fresh fixture rounds,
with two warm-up requests and ten measured requests per round. The emitted
evidence records those settings under recipe `api-admission-v1`. Format version 2
adds optional PostgreSQL statement counters to each measured request.

Seeding, `ANALYZE` and removal of retained fixture rows use the runner's migration
authority; timed requests use the runtime database role and ordinary user token.
History versions come from real updates with the installed triggers. History and
audit samples assert that actor names are resolved. Payloads contain 256 bytes of
deterministic fixture text. Rounds create new scoped fixtures in the same database;
they do not reset its physical allocation or caches. Inventory reads and warm-ups
precede timing, and SQL capture overhead is included.

Build before timing, then run through the repository runner so migrations and
test data live in its disposable databases. Configure `.env` with the test
PostgreSQL settings described in [testing](../testing.md).

```bash
source .env
cargo test --locked --features integration-test-support,embedded-migrations \
  --test api_platform --no-run
source .env && ./run_tests.sh api_admission_measurement \
  -- --ignored --nocapture --test-threads=1
```

Preserve the `API_ADMISSION_EVIDENCE` JSON lines with the source revision and
environment. Reports include elapsed samples through response-body reads,
SQL/control/domain query counts, connection checkouts, returned rows and response
body bytes. Fixture counts and `row_to_json` encoded source bytes are separate
from measured buffer activity. The number of distinct scanned rows and their logical bytes remain unknown. Do not label fixture
size as scanned work or use a small response body to claim H5 compliance.

For PostgreSQL statement counters, start an isolated disposable cluster with
`shared_preload_libraries=pg_stat_statements` and use the split-role fixture.
Set `HUBUUM_TEST_PG_STAT_STATEMENTS=true` when running the diagnostic. The
runner creates the extension in its disposable test database. A separate login
samples counters immediately before and after each measured request, outside
the timer. Keep other clients off the runtime login for that database while
sampling. The probe rejects a statistics reset, entry eviction, or a sample
without runtime calls.

Each `postgres_statement_work` record contains top-level calls, shared buffer
hits and reads, temporary blocks read and written, and the database block size.
The measurements include authentication, authorization, admission and settlement.
A buffer can be visited repeatedly, and the operating system may satisfy a
shared-buffer miss from its own cache. Report these counters separately from
logical input size, unique pages and device I/O.
[PostgreSQL statement statistics](https://www.postgresql.org/docs/18/pgstatstatements.html)

This test executes the real application request path in-process; it does not
exercise a TCP connection, client disconnects or multiple server replicas. Its
sequential local timings do not establish constrained-profile performance or
reservation correctness. No PostgreSQL plan or physical-I/O evidence is implied
by its statement counts. Delegated authorization, class population as-of and
import/export submission remain additional measurement cases.

### Recorded baseline

The [2026-10-29 baseline](api_admission_baseline.json) retains all 600 latency
samples from 60 fixture rounds, their query counts and byte measurements, the
probe checksum and environment. The run used Rust 1.98.0 with an unoptimized test
build and debug information disabled, and PostgreSQL 18.6 on the same host. The
host exposes 32 logical CPUs and about 62 GiB RAM; the database container had no
CPU or memory quota. Storage medium and database RTT were not independently
measured. This is warmed local diagnostic evidence, not a constrained acceptance
run or a basis for production concurrency defaults.

Each latency below is the median of five round medians, with ten measured
requests after two warm-ups per round. SQL counts include control statements
and were constant across both source sizes for each row. Every response contained
25 rows. The complete suite and both Clippy passes finished before these samples
were collected; exclusive use of the shared host was not established.

| Operation | Exact total | 1,000 source rows | 10,000 source rows | SQL statements per request |
| --- | --- | --- | --- | --- |
| Object aggregates grouped by name | No | 12.67 ms | 42.88 ms | 11 |
| Object aggregates grouped by name | Yes | 18.29 ms | 77.77 ms | 12 |
| Collection history | No | 17.57 ms | 18.44 ms | 17 |
| Collection history | Yes | 17.39 ms | 23.02 ms | 18 |
| Collection-filtered audit events | No | 15.06 ms | 15.05 ms | 12 |
| Collection-filtered audit events | Yes | 15.57 ms | 17.60 ms | 13 |

Aggregate response bodies remained exactly 2,251 bytes while source population
grew tenfold. With exact totals, the median increased about 4.3 times despite
the same twelve SQL statements. Counted 10,000-object aggregate round medians
ranged from 76.23 to 153.73 ms; the slower round is retained in the report.
Small differences between nearby history/audit timings should not be interpreted
as improvements or production tail guarantees.

These observations make aggregate source work the strongest first admission
candidate among the measured shapes. History and audit exact totals also add
work beyond their returned page. A fixed page size, response-byte limit or
statement-count allowance alone cannot bound these operations. Actual scanned
work, memory, delegated authorization, larger payloads and concurrent replicas
remain relevant to production sizing. The packaged replica test separately
exercises the shared occupancy ceiling, disconnect, crash and restore.

### PostgreSQL work per authenticated request

On 6 December 2026, the diagnostic exercised 600 requests on PostgreSQL 18.7
in a Docker container with two CPUs, 3 GiB of memory, 128 MiB of shared buffers
and 8 KiB blocks. The unoptimized Rust 1.99.1 Actix application ran on the macOS
arm64 host. Each row covers 50 measured requests across five fresh fixtures.
Every response returned 25 rows. The table reports the median and the 48th
ordered observation (nearest-rank p95). The [sample data](api_admission_postgres_work.json)
include all 60 rounds, source and binary checksums and the pinned database image.

| Operation | Source rows | Exact total | Calls | Shared hits, median / p95 | Shared reads, median / p95 | Elapsed ms, median / p95 |
| --- | --- | --- | --- | --- | --- | --- |
| Object aggregates | 1,000 | No | 72 | 880 / 890 | 0 / 0 | 34.0 / 51.3 |
| Object aggregates | 1,000 | Yes | 73 | 2,380 / 3,132 | 0 / 0 | 38.0 / 50.6 |
| Object aggregates | 10,000 | No | 72 | 7,131 / 9,630 | 19 / 8,470 | 51.7 / 58.3 |
| Object aggregates | 10,000 | Yes | 73 | 10,694.5 / 13,389 | 22,030.5 / 32,433 | 85.7 / 96.6 |
| Collection history | 1,000 | No | 107 | 233 / 237 | 0 / 0 | 50.8 / 55.9 |
| Collection history | 1,000 | Yes | 108 | 2,496 / 3,737 | 0 / 0 | 53.7 / 58.2 |
| Collection history | 10,000 | No | 107 | 739 / 2,245 | 0 / 0 | 51.3 / 56.9 |
| Collection history | 10,000 | Yes | 108 | 28,120 / 29,272 | 0 / 0 | 76.4 / 111.9 |
| Collection audit | 1,000 | No | 82 | 220 / 222 | 0 / 0 | 37.7 / 41.8 |
| Collection audit | 1,000 | Yes | 83 | 348 / 350 | 0 / 0 | 52.5 / 55.4 |
| Collection audit | 10,000 | No | 82 | 220 / 222 | 0 / 0 | 37.6 / 41.6 |
| Collection audit | 10,000 | Yes | 83 | 1,486 / 1,541 | 0 / 0 | 206.8 / 231.1 |

At 10,000 source rows, asking for the exact total added one database call in
each operation. The median number of shared reads for aggregates rose from 19 to
22,030.5. Collection history served all measured reads from PostgreSQL's shared
buffers, but the median hit count rose from 739 to 28,120. For collection
audit, the median rose from 220 to 1,486 hits. No measured statement used
temporary blocks. These visits include repeated work. H5 still needs a bound
on logical bytes and unique candidate identities for each operation.

#### Counting the first aggregate page

PostgreSQL can count the groups formed by the first page inside the same query.
The first page applies all source and authorization filters before grouping, then
counts groups before applying the limit. An empty first page reports zero.
Cursor pages still compute the full total separately because the continuation
predicate excludes earlier groups. Omitting the total skips both counting paths.

A fresh run of the four aggregate shapes used the same settings, two warm-ups
and 50 timed requests per shape. Each returned 25 rows and 2,251 response bytes.
At 10,000 objects with an exact total, median latency fell from 85.7 to 64.5 ms
and median shared reads from 22,030.5 to 14,508. PostgreSQL recorded 72 calls
per request in all four shapes. Every sample recorded zero temporary blocks.
Fixture allocation and cache reuse vary across rounds.

| Source rows | Exact total | Shared hits, median / p95 | Shared reads, median / p95 | Elapsed ms, median / p95 |
| --- | --- | --- | --- | --- |
| 1,000 | No | 888 / 1,390 | 0 / 0 | 34.9 / 39.7 |
| 1,000 | Yes | 2,138 / 2,380 | 0 / 0 | 38.3 / 41.2 |
| 10,000 | No | 7,018 / 8,772 | 0 / 6,188 | 49.1 / 56.9 |
| 10,000 | Yes | 6,264 / 7,764 | 14,508 / 20,466 | 64.5 / 75.9 |

The [sample file](api_admission_postgres_work.json) includes the follow-up
rounds, implementation checksum and executable checksum under
`aggregate_first_page_comparison`.

#### Reserving the SQL source passes

The same four aggregate shapes ran again with the 64 MiB conservative input
check. The request read stored sizes for the scoped candidate IDs in its
existing admission statement. Every response returned 25 rows and 2,251 bytes.
All 200 requests used 72 top-level PostgreSQL calls and zero temporary blocks.

| Source rows | Exact total | Shared hits, median / p95 | Shared reads, median / p95 | Elapsed ms, median / p95 |
| --- | --- | --- | --- | --- |
| 1,000 | No | 900 / 1,402 | 0 / 0 | 39.7 / 47.3 |
| 1,000 | Yes | 2,149 / 2,652 | 0 / 0 | 40.3 / 44.2 |
| 10,000 | No | 7,710.5 / 7,790 | 0 / 4,386 | 66.8 / 75.8 |
| 10,000 | Yes | 6,878.5 / 8,449 | 4,290 / 7,218 | 61.1 / 66.4 |

At 10,000 rows without a total, median time rose from 49.1 to 66.8 ms.
With a total it moved from 64.5 to 61.1 ms. Cache state and physical
allocation differ between rounds. The [sample file](api_admission_postgres_work.json)
retains each request under `aggregate_logical_input_comparison`.

The write-side measurement used native PostgreSQL 18.7. Each pair inserted
1,000 objects with 256-byte JSON strings in separate rolled-back transactions
on the same host. The original object and history triggers ran for both
variants. Only the size trigger changed. One pair warmed the database.
Execution order alternated, and other builds ran on the host.
Each time comes from PostgreSQL `EXPLAIN ANALYZE`.

| Pair | Trigger disabled, ms | Trigger enabled, ms | Time in size trigger, ms |
| ---: | ---: | ---: | ---: |
| 1 | 394.009 | 420.434 | 15.322 |
| 2 | 392.472 | 407.138 | 14.744 |
| 3 | 388.317 | 408.940 | 14.620 |
| 4 | 398.291 | 427.290 | 15.029 |
| 5 | 1219.992 | 1231.316 | 41.465 |

Median insert time was 394.0 ms without the size trigger and
420.4 ms with it. The 10,000-object lifecycle scale fixture
loaded all 10,000 object, 1,000 audit event and 16 export template measurements.

### Authenticated request memory in a fresh API process

At `c3a39f42`, 50 measured native API processes each served one authenticated
request after a warm-up. The largest sampled RSS increase was 5.73 MiB for the
six read shapes and 36.88 MiB for submission. A matching retry of a 1,720,054-byte
import reused the task while still growing process RSS by a median 33.25 MiB.
The [individual measurements](api_admission_process_memory.json) include exact
byte counts, sample counts, response lengths and the server binary checksum.

| Operation | Request | Median RSS increase (MiB) | Max RSS increase (MiB) | Max lifetime RSS (MiB) | Median elapsed (ms) |
| --- | --- | --- | --- | --- | --- |
| Object aggregates | Page only | 4.28 | 4.31 | 199.45 | 41.86 |
| Object aggregates | Exact total | 4.30 | 4.31 | 200.98 | 42.47 |
| Collection history | Page only | 5.67 | 5.70 | 201.86 | 32.69 |
| Collection history | Exact total | 5.69 | 5.73 | 201.94 | 57.21 |
| Collection audit | Page only | 5.62 | 5.66 | 201.42 | 28.82 |
| Collection audit | Exact total | 5.64 | 5.66 | 201.25 | 32.84 |
| Dry-run import | New key | 32.47 | 36.30 | 230.88 | 395.68 |
| Dry-run import | Matching retry | 33.25 | 36.88 | 230.98 | 293.64 |
| Object export | New key | 6.59 | 6.61 | 201.89 | 41.87 |
| Object export | Matching retry | 6.27 | 6.28 | 201.75 | 34.32 |

Use an API-only dev build with debug symbols disabled and embedded migrations.
The measured host ran macOS arm64, native PostgreSQL 18.7 with 128 MiB of shared
buffers and split database roles, two Actix threads and a six-connection pool. The recovery repository was
configured. Task receipt retention was initially disabled.
For reads, seed 10,000 objects with distinct names, 10,000 history versions of
one collection and 10,000 events in another. Each fixture had a 256-byte
repeated-digest field. Use a local administrator token, group aggregates by
name, sort history and audit by descending identity and request 25 rows.
Consume and decode each full response. For submission, use a dry-run v2 graph
of 10,000 distinct collections with 128-byte descriptions or an objects-in-class
export with `sort=name` (70 body bytes). Use a new key for each fixture. For
retries, create the original task from a separate process before measuring.
Check HTTP 202, the task identity and the change in persisted task count.

Run each shape five times, rotating the order. Start a fresh server and wait
for readiness before each trial. Use one authenticated ordinary collection GET
to warm the connection. Record process RSS immediately before the measured
request, sample with macOS `proc_pidinfo(PROC_PIDTASKINFO)` on a 1 ms timer
and read once more after consuming the response. Record lifetime maximum RSS
from `wait4` after process exit. Each database stays in place across its
measurement series. Short-lived allocations can fall between samples. These
figures include the server allocator and runtime. PostgreSQL, workers, delegated
authorization, concurrency and larger response bodies require separate measurements.

### Import receipt fingerprint preparation

The import API reuses the JSON it prepares for the legacy digest and eventual
task payload when authenticating the protected receipt. The receipt writer
buffers its output and preserves the version-one canonical JSON encoding.
Other submission types retain their typed input. The same control key and
original request must yield the same fingerprint across an upgrade.

Forty fresh processes compared the original and updated binaries after enabling
protected retention through its preview and confirmation. The policy retained
details for two hours and deduplicated for four. Each binary used an independent
database. For each matching retry, the original binary first submitted the same
request to that database. Each measured response reused its original task ID or
created exactly one new task, as applicable. All 20 protected receipts were
present at the end of each series. The table reports medians from five requests
per shape in the order original / updated.

| Operation | Request | Elapsed ms | Sampled RSS increase (MiB) |
| --- | --- | --- | --- |
| Dry-run import | New key | 544.92 / 506.56 | 31.92 / 32.44 |
| Dry-run import | Matching retry | 283.23 / 254.14 | 34.12 / 33.62 |
| Object export | New key | 104.31 / 94.30 | 6.98 / 7.17 |
| Object export | Matching retry | 35.87 / 30.49 | 5.70 / 5.88 |

The 10,000-collection import saved 38 ms at the median on a new key and 29 ms
on a retry. Median RSS increased by 0.52 MiB on new imports and fell by 0.50
MiB on retries. Before activation, another 20 fresh processes exercised the
same four shapes on the updated binary. The median matching import retry moved
from 293.64 to 265.45 ms and from 33.25 to 33.31 MiB. The complete trials
and binary identities accompany the
[request memory measurements](api_admission_process_memory.json).

### Ordinary history pages and continuation

A native PostgreSQL 18.7 fixture recorded 10,000 versions of one collection
using the installed history triggers. Five rounds alternated which server binary
ran first. An authenticated administrator fetched two consecutive 25-row pages
with exact totals enabled and disabled. All 40 responses preserved row content,
ordering and continuation, with a total of 10,000 on every counted response.
The application ran on an ARM64 macOS development host alongside other tests.
These observations verify paging behavior under the new allowance. Timing on
this shared host cannot establish a production latency change.

A second collection held 30 versions with 2.25 MiB descriptions, an initial
version and a small latest version. A one-row page returned the latest version
and an exact total of 32. A 30-row page crossed the 64 MiB allowance and
returned HTTP 413 with `api_capacity_source_bytes`. The next one-row request
succeeded. Database-side predicate work and peak process memory for the
oversized selection remain unmeasured.

A separate native fixture returned a 9 MiB historical class schema and a
one-object page from a population of 31, with the correct exact count. With
`limit=25`, the selected object versions and lookahead fit within 64 MiB on
their own. Including the class snapshot crossed the limit and returned
`api_capacity_source_bytes`. A fresh one-row request succeeded.

### H5 and physical work

Lifecycle budget H5 proposes ceilings of 10,000 candidates, 64 MiB of
captured/scanned input and 16 MiB of results per task. These are downstream
engineering targets, not limits currently enforced on every synchronous endpoint.
The request-admission implementation must define which selected operations use
these ceilings and how each unit is observed before claiming compliance.

Keep request occupancy, resident bytes and cumulative work distinct. Release
occupancy when execution is settled; release resident storage when its actual
owner is cleaned up. Neither action refunds cumulative work already performed.
Count repeated physical work on retries. Returned rows, task request JSON bytes,
an SQL statement count and planner estimates cannot stand in for actual scanned
input. An unknown estimate must reject or use a documented conservative bound;
it must not silently admit unbounded work. Budget exhaustion must remain an
explicit failure or incomplete/planning outcome, never a complete empty result.

### Historical member lookup

A PostgreSQL 18.7 fixture contained two historical collections with overlapping
versions, plus 100,000 unrelated expiry members and 100,000 unrelated erasure
members. After eight warm-up calls per selector, the resource-only, version-only
and exact-pair queries each used 17 shared buffer accesses according to
`EXPLAIN (ANALYZE, BUFFERS)`. The query returned the original audit event
identities for both supported expiry encodings. A mismatched pair and a scope
without access returned no members. These measurements cover the database
lookup on a warm cache. HTTP admission and sustained mixed traffic have
separate qualification.

## Acceptance matrix for shared request reservations

The baseline above measures one request at a time. The
[packaged two-replica test](../api_request_admission.md#packaged-replica-and-recovery-test)
exercises occupancy, cancellation and recovery. The table identifies the
evidence needed for each case, including the remaining physical-work limits.

| Case | Required result | Evidence owner |
| --- | --- | --- |
| Concurrent replicas and one principal | Atomic admission cannot exceed the configured shared ceiling, including simultaneous requests to different replicas. Captured principal UUIDs prevent integer reuse from transferring ownership. | Rust PostgreSQL concurrency and shared storage-contract tests; live replica exercise. |
| Different principals and operation classes | Per-principal and deployment ceilings compose; a saturated expensive operation cannot consume reserved operational/task-control capacity. | Rust admission contracts and live overload exercise. |
| Cheap endpoints | Health/readiness and ordinary cheap reads avoid blanket expensive-request charging. Saturated expensive work leaves the reserved operational path usable. | API regressions and live overload exercise. |
| Cancellation or client disconnect | Stop/fence ongoing work and settle the reservation; disconnect alone is not proof that database or spawned work stopped. Retried cleanup cannot release a newer owner. | Rust cancellation/fencing tests; real socket disconnect integration. |
| Replica crash and abandoned work | Recovery reclaims occupancy only after fencing or establishing that the old execution cannot continue. Late completion cannot publish under a replacement reservation. | PostgreSQL recovery tests and process-kill integration. |
| Logical restore and reused IDs | Restore reconciliation preserves the authority of captured identities and cumulative accounting; old occupancy cannot revive or attach to replacement principals. | Rust isolated restore contracts. |
| Retry or duplicate submission | Reuse recognized logical ownership where appropriate, without erasing cumulative charges. Repeated preparation, scans or transfers add their physical work. | Rust admission and endpoint regressions. |
| Unknown or exceeded cost | Reject or use a documented finite conservative bound. Exact-limit and one-unit-overflow cases stop before an invalid publication; partial work is never reported as a complete empty result. | Rust domain, storage and API tests with measured units. |
| Policy changes during execution | Reductions prevent new admissions while existing occupancy drains under documented rules; replicas observe one authoritative revision. | PostgreSQL concurrency and shared storage-contract tests. |
| Rejections and diagnostics | Public reasons are stable and bounded, without other principals' identities or usage. Metrics use bounded operation/reason labels and record recovery and releases. | API and observability regressions. |

Reuse shared validated count/byte values and captured identity proof types.
Choose request reservation ownership and recovery semantics with a real consumer;
do not represent synchronous requests as a fabricated task kind. A process-local
semaphore cannot establish a deployment-wide ceiling. Keep authorization checks
and existing query semantics intact while adding admission.

## Remaining delivery

The server enforces shared occupancy, execution deadlines, request ingress
and response publication limits. PostgreSQL and storage-contract tests cover
reservation ownership. The packaged replica test exercises disconnect, process
death and restoration of an older backup.

H5 qualification still requires measurements of database input, intermediate
memory and repeated work for each operation. Import and export preparation have
separate costs from their durable workers. The [resource acceptance table](../api_request_admission.md#remaining-h5-resource-acceptance)
lists the enforced bounds and the remaining measurements per path.

## Project 3 measurements on 17 December 2026

At `c07eed8c`, the [60 rounds and 20 packaged requests](api_admission_lifecycle.json)
used macOS arm64 and disposable PostgreSQL 18.7 containers. Other tests and
builds ran on the host, so these elapsed times are diagnostic. The split-role
`api-admission-v1` probe used a separate database with statement tracking.
Each table cell gives the nearest-rank p95 over 50 measured requests.
A block visit counts a shared hit or read, including repeat visits.

| Operation and fixture rows | Page visits | With total visits | Page time (ms) | With total time (ms) |
| --- | ---: | ---: | ---: | ---: |
| Collection audit, 1,000 | 222 | 350 | 50.377 | 61.888 |
| Collection audit, 10,000 | 222 | 1,484 | 47.494 | 245.056 |
| Collection history, 1,000 | 246 | 3,742 | 79.707 | 78.247 |
| Collection history, 10,000 | 2,254 | 29,067 | 157.356 | 109.480 |
| Object groups, 1,000 | 1,402 | 2,652 | 81.505 | 49.973 |
| Object groups, 10,000 | 10,344 | 20,503 | 71.374 | 131.842 |

None of the 600 samples recorded temporary block I/O. At 10,000 history
versions the exact total added one PostgreSQL call and increased p95 block
visits almost thirteenfold. Those visits do not measure distinct rows or
logical input. The aggregate sample with the most shared reads recorded
16,320. Cache state and host contention varied across fixtures.

### Larger packaged history pages

The locked dual-TLS image ran in API-only mode with the single-role disposable
deployment from `tests/python/integration/api_admission.py`. An ordinary member
read one collection with 10,000 versions after 9,999 updates. Each update set
the description to the hexadecimal MD5 of the update number repeated 256 times,
giving 8,192 bytes. After `ANALYZE`, rotate the four cases below over five rounds.
Use a fresh process for each case. Warm it with a collection GET, then request
history in descending history ID order. Verify every description, page size
and the presence or absence of the exact total. The client reads and decodes
the entire response.

| Rows | Exact total | Largest body (bytes) | Largest high-water mark (bytes) | Largest increase over warm RSS (bytes) |
| ---: | --- | ---: | ---: | ---: |
| 25 | No | 217,504 | 178,073,600 | 3,690,496 |
| 25 | Yes | 217,504 | 178,462,720 | 3,637,248 |
| 250 | No | 2,175,229 | 182,562,816 | 7,884,800 |
| 250 | Yes | 2,175,229 | 180,609,024 | 7,847,936 |

For each process subtract warm `VmRSS` from post-request `VmHWM` in
`/proc/1/status`. The high-water mark includes startup. These are single-reader
measurements. Delegated authorization, simultaneous large responses and
cumulative scan and retry costs still need H5 review. Separately the packaged
two-replica check verified shared denial, ordinary-read availability, disconnect
settlement, recovery after process loss and preservation of charges on restore.
