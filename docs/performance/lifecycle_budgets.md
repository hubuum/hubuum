# Lifecycle inventory and initial budgets

Budget revision **1**, dated **2026-10-27**, for
[#504](https://github.com/hubuum/hubuum/issues/504). These are initial engineering
ceilings and acceptance targets, not production defaults or a claim that future
archive paths already meet them. The [delivery plan](../lifecycle_delivery_plan.md)
tracks their consumers.

## Storage inventory and restore dependencies

The inventory enumerates every ordinary table in PostgreSQL's `public` schema,
including empty tables. It reports rows, logical encoded bytes, largest encoded
row, table allocation and index allocation separately. This discovers new tables
without a manually maintained SQL allowlist. Names appear only in offline
reports, never metric labels. Payloads and resource/principal identifiers never
leave the aggregate query.

| Family | Current storage and dependencies |
| --- | --- |
| Tasks/outcomes | `tasks`, `import_task_results`, `remote_call_results`, `schema_profile_outputs`, `schema_validation_work`, `schema_impact_findings`, `schema_repair_reports`; preserve provenance, deduplication and authorization semantics. |
| Artifacts | `export_task_outputs` stores JSON/text and metadata; `backup_task_outputs` stores bytes. Whole-output compatibility paths are #508's baseline. |
| Resource history | `collections_history`, `hubuumclass_history`, `hubuumobject_history`, `hubuumclass_relation_history`, `hubuumobject_relation_history`; preserve intervals, memberships and endpoints. |
| Definition/schema history | `computed_field_history`, `export_templates_history`, `remote_targets_history`, `class_schema_history`; retain historical definitions, `class_schema_revisions`, schema state and object evidence. |
| Audit/delivery history | `events`, `event_deliveries`; event identity, actor attribution, sink/subscription dependencies and remote-effect recovery remain significant. |
| Restore/staging | `restore_artifact_chunks`, `restore_jobs`, `restore_success_receipts`, `system_maintenance`, authorization generations; physical stage ownership has a different lifetime from tasks. |
| Live restore dependencies | Principals/users/service accounts, groups/memberships, identity scopes, permissions/hierarchy, resources, definitions, templates, targets, subscriptions, sinks and grants. Existing backup rules still determine inclusion/exclusion. |
| Derived structures | Computed indexes, relation closure, schema indexes and query usage declarations; measure them even when restore rebuilds them. |
| Local spools | Backup replay and verification/restore files lie outside PostgreSQL. Measure peak temporary-directory allocation and process RSS separately. Database inventory does not imply zero spool use. |
| Future structures | Catalogs, block manifests, provider caches and independent deletion authority are not measured yet; consumers must add their measurements. |

Logical bytes mean `octet_length(to_jsonb(row)::text)` over complete rows in one
repeatable-read snapshot, including metadata and field names; `bytea` is hex
encoded. This is an inventory encoding, **not** the future archive/backup stream.
Measure those final stream sizes separately. `pg_table_size` includes TOAST and
auxiliary forks; `pg_indexes_size` supplies the relation's indexes. Their sum is
allocation, not reclaimable space. Physical sizes are not MVCC snapshots; use
an otherwise idle disposable database. WAL is cluster-wide and is contaminated
when other writers run concurrently.

## Named environments and fixtures

Inputs are `scale-benchmarks/lifecycle/dataset-v1.toml` and `workload-v1.toml`.
The dataset reuses the scale generator's `large` name with a custom specification;
identify it by the full specification and manifest digest, never `large` alone.

It contains 32 collections, 128 classes, 10k objects, 20k object relations, 1,000
available principals, definition/schema history and 10k tasks. Eight classes
contain 60% of objects. The overlay adds 256 payload bytes per ordinary object
and 64 KiB every hundredth object, retaining prior versions through real triggers.
Payloads are deterministic MD5-derived hexadecimal fixture text, not production
data or integrity evidence. Every hundredth task receives a 1 MiB text output:
100 MiB in total.

Shape and payload recipes are deterministic. Generated timestamps, credential
salts and PostgreSQL allocation can vary between loads; compare row counts and
the manifest before interpreting small byte differences. The fixture validates
matching corpus/task counts and caps both added object payload and task outputs
at 1 GiB before the adapter starts loading.

Task recipes use 32 submitting principals; one supplies 80% of arrivals. Every
tenth task takes 30 seconds and others 100 ms. The storage fixture records
terminal timestamps, **not measured scheduler performance**. #507 must execute
the recipe with real workers, also at 1k and 100k backlog sizes, all-overdue
arrivals and continuously replenished work. Count starts and occupancy separately.

| Profile | Database and worker resources | Topology/storage | Workload |
| --- | --- | --- | --- |
| `lifecycle-local-v1` | PostgreSQL 18.6, 2 vCPU/2 GiB DB; worker 2 vCPU/512 MiB RSS; pool 8 | One API/worker replica, one slot; local SSD, same-host DB | Checked-in dataset/recipe; storage baseline and single-worker fallback. |
| `lifecycle-shared-v1` | PostgreSQL 18.6, 4 vCPU/4 GiB DB; each worker 2 vCPU/512 MiB RSS; pool 8 per process | Two API/two worker replicas, two slots each; SSD, DB RTT at most 2 ms | Same dataset; 1k/10k/100k backlogs, 80% principal skew, 30 s/100 ms mix, overdue saturation. |
| `artifact-slow-v1` | Same as shared; four concurrent producers | Directly readable destination at 1 MiB/s per stream, then interrupted; same bound for read-back | 1 GiB output, 4 MiB single encoded row, 64 KiB large rows, empty output, cancellation, spool loss. |
| `archive-exact-v1` | Same as shared | Initially uncompressed 64 MiB segments, 1 MiB independently verified blocks | 10k/100k retained versions, skewed classes, exact/as-of reads, 1% subset rewrite. |

Record versions/features, CPU/memory limits, filesystem/storage, worker settings,
DB settings and RTT with every acceptance run. Other environments are diagnostic
until equivalence is justified. Single-worker operation and nonpreemptible long
tasks cannot promise prompt start latency.

## Hard resource ceilings

Exceeding a ceiling must reject or stop cleanly before publication, regardless of
throughput. RSS includes process baseline; a two-slot worker still has one
512 MiB ceiling. These are profile contracts, implemented by their consumers.

| ID | Profiles/issues | Ceiling | Measurement and pass rule |
| --- | --- | --- | --- |
| H1 | All; #508/#514/#515/#519 | 512 MiB worker RSS | Process-only RSS at 20 ms plus allocator/high-water instrumentation; both below the ceiling with concurrency, slow consumers and largest rows. Report DB memory separately. |
| H2 | Artifacts/archives; #508/#514/#516 | 2 GiB resident spool/staging per worker; 8 GiB deployment-wide | Count live files, reserved chunks and pending cleanup obligations at every transition. Release accounting only after physical cleanup. |
| H3 | Artifacts/archives; #508/#514 | 1 GiB artifact, 4 MiB encoded row, 1 MiB block, 1,024 blocks, 256 KiB manifest | Exact-limit and one-unit-overflow tests include framing overhead. Rows may span verified blocks with bounded decode state. No whole artifact/hash-array allocation. |
| H4 | Archives; #513/#514/#515/#518 | 1,000 rows and 16 MiB input per claimed batch, whichever comes first | Enforce before capture/transfer; explicit oversized-item outcome. Resume only a fixed claimed manifest. |
| H5 | Archives/API; #514/#519/#521 | 10k candidates, 64 MiB captured/scanned input, 16 MiB result per task | Charge physical retries. Exhaustion is an explicit incomplete/planning outcome, never a complete empty result. |

Resident space and cumulative transferred bytes have different lifetimes.
Artifacts larger than H4 stream across bounded batches without memory aggregation.

### Gated scoped-history worker qualification

`tests/python/run.py integration history-expiry` runs the production task claim,
heartbeat, dispatch and finalization pipeline through a test-only integration
entry point. Production registration and the standard worker kind set stay
gated. The dedicated workflow uses `ci:validate` temporarily to measure local
and shared profiles, with one warm-up and five fresh processes per input shape.
Each measured process has two CPUs, a 512 MiB memory ceiling and total pool
capacity eight (two administrative/control connections and six runtime
connections). Local runs use one combined API/worker process with one task slot;
shared runs use two separate combined API/worker processes with two slots each.
Both run the ordinary HTTP router and middleware with two HTTP workers.
PostgreSQL has the declared profile resources. A separate unmeasured fixture
coordinator prepares the shared database and later performs offline restore;
its memory never substitutes for worker RSS evidence.
Before task execution, each replica opens a real authenticated, near-4 MiB
collection response through a constrained receive window. The recipe requires
native admission with no physical removals while these earlier responses remain
blocked, then drops the clients and requires both worker replicas to execute
queued work, retire their HTTP publications and finish all original tasks.
Every retained admitted batch must also have complete receipts before workers
stop. Shared runs retain native database round-trip samples and require their
p95 to remain within the profile's 2 ms ceiling.

The coordinator records PostgreSQL WAL insertion positions immediately before
task admission and after all replica processes report completion. The
`worker_window_wal` byte difference includes concurrent tasks, HTTP activity,
checkpoint publication and cleanup on that isolated instance. Fixture seeding
and the later restore fall outside the interval. The report preserves both
positions and summarizes measured repetitions using median and p95. A single
completed batch gives a conservative upper bound for that batch. For
overlapping batches the difference applies to the whole interval.

On 2026-12-06, commit `d2584cfb07d0` ran the large-row shape on macOS
with one API/worker process, one task slot and a fresh PostgreSQL 18.7
instance per repetition. After one warm-up, the five measured worker windows
generated 1,713,168, 3,047,392, 2,474,792, 2,105,968 and 2,962,176 WAL bytes
in run order. The median was 2,474,792 bytes and nearest-rank p95 was
3,047,392 bytes. Each window removed four rows in one batch. Native input
ranged from 8,375,441 to 8,375,454 bytes. All five runs preserved the
receipts on restore and released quarantine. This measures finite hot expiry.
P5 sustained archive movement and the named Linux profiles need separate
measurements.

The row shape reaches 1,000 scanned native source rows, recorded in committed
task events. Ineligible baseline rows still consume the scan budget, so selected
membership may be smaller. The byte shape approaches 16 MiB using full
native encoded-row sizes, independently summed before deletion. The large-row
shape exercises supported rows approaching the 4 MiB backup ceiling. The
oversized shape retains a row above the 16 MiB expiry ceiling, verifies an
explicit task warning and verifies backup rejection before publication.
Selection also stops before exhausting the retained journal or control envelope,
including reserved removal/cancellation and hold completion evidence. Concurrent
workers can therefore admit smaller fixed manifests without evicting earlier
obligations or increasing any ceiling. An eligible first member that cannot fit
has an explicit capacity failure; an empty scan needs no new journal capacity.
The authority shape measures the real composite publisher with 10,000 task
receipts, maximum-count task/deletion fixtures and history filled to its actual
completion-reserved admission ceiling, then populated with terminal receipts.
It records encoded sizes and includes fixture construction in RSS and elapsed
time. This supported count/reservation shape does not represent every possible
4 MiB history encoding; its synthetic receipts provide serialization and resource
evidence.
The supported worker shapes also restore the actual full-history image through
signed coordinator replay and check original receipts and quarantine release.
Unsupported backup rows and the authority serialization probe do not claim that
replay evidence. Raw samples retain
20 ms RSS and kernel high-water measurements, including process baseline, and
reject unexpected child processes. Build features and binary digests accompany
the results. These finite runs do not establish P6's steady-state lag or orphan
cleanup target.

The `census` shape additionally keeps 100,800 unselected collection-history
versions (100,400 closed and 400 open) beside the ordinary scoped workload.
The versions come from normal native writes on distinct resources. Every original
age-or-size task must record unavailable size accounting, admit age-only members
and finish under the existing phase bounds. The combined processes retain the
same HTTP slow-consumer, slot, pool, CPU and memory requirements. Signed
full-history restore must preserve the filler version fingerprint, original
removal receipts, active hold and unchanged pressure state. Current/open exposure
must remain within the existing 1,000-row/1-MiB recovery budget; no limit is raised.
Larger live inventories still require explicit reconciliation under quarantine.
The narrow
`ci:history-envelope` label measures this row-census shape only; it does not
qualify the full thirteen-shape profile or the combined maximum-metadata and
maximum-count authority envelopes.

### Large-row diagnostic on 1 January 2027

A single uncapped macOS debug run per topology used PostgreSQL 18, a
blocked HTTP reader and the native `large_row` fixture. The local worker
had one slot. The two shared workers each had two slots. Both runs retired
the reader, preserved the original receipts through signed full-history
restore and released quarantine. Native and reported input sizes agreed.

| Topology | Admitted and removed | Largest batch input (bytes) | Peak worker RSS (bytes) | Cluster WAL delta (bytes) |
| --- | --- | --- | --- | --- |
| Local | 4 of 4 closed versions | 8,375,453 | 204,374,016 | 2,374,736 |
| Shared | 13 of 16 closed versions | 8,375,458 | 207,831,040 | 5,811,336 |

The shared manifests contained 4, 4, 1 and 4 versions. The driver stops
when the original tasks finish and admitted members have receipts. It
does not establish why one scope admitted a single version or whether
later passes would remove the other three. The RSS column uses the
highest kernel high-water mark for any one worker. WAL covers the
observed cluster interval, including concurrent work. Neither run
enforced resource caps or sampled RSS every 20 ms.
[Release verification](https://github.com/hubuum/hubuum/issues/796)
requires a subsequent-pass check and the full Linux matrix on the
rollout candidate.

### Warm movement on the publication lease

On 2026-12-06 the ordinary worker moved one closed collection version to a
registered filesystem on macOS arm64 with split-role PostgreSQL 18.7. Each
variant ran one warm-up and five measurements, each on a fresh database. The
fixture released the earlier reader before admission. Each transfer accounted
for 3,146,487 logical source bytes and published 3,148,647 artifact bytes.
The timer and cluster WAL positions bracketed task admission through confirmed
hot-source retirement. Each run then checked the removal receipt and reopened
the original filesystem publication.

| Worker behavior | Elapsed seconds, in run order | Median / p95 seconds | Median logical MiB/s | WAL bytes, median / p95 |
| --- | --- | --- | --- | --- |
| Wait for the retirement poll after every publication | 35.354, 35.777, 36.309, 36.011, 35.670 | 35.777 / 36.309 | 0.084 | 3,584,624 / 3,647,112 |
| Retire on the publication lease when earlier readers have drained | 5.596, 5.412, 5.446, 5.359, 5.426 | 5.426 / 5.596 | 0.553 | 3,546,880 / 3,546,936 |

The five first-lease WAL deltas were 3,546,872, 3,545,744, 3,546,880,
3,546,936 and 3,546,896 bytes. Both variants stayed below the 64 MiB WAL
ceiling for these single-row transfers. Logical throughput in this unoptimized
test build was below the 4 MiB/s sustained P5 target. Artifact size counts
stored bytes once. Measuring repeated verification traffic and sustained
movement on the named Linux worker profiles remains open.

The optimized test executable at `41ce4f37` used optimization level 3 and
disabled LTO. The same fixture ran once for warm-up and five more times with
fresh PostgreSQL instances. Every transfer finished on its first lease.
Other builds were active on the host. Kernel peak RSS covers the test process,
including fixture creation and post-transfer verification.

| Run | Elapsed seconds | Logical MiB/s | WAL bytes | Process peak RSS (bytes) |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 2.454 | 1.223 | 3,546,896 | 95,256,576 |
| 2 | 3.779 | 0.794 | 3,545,712 | 95,961,088 |
| 3 | 2.146 | 1.398 | 3,546,320 | 99,500,032 |
| 4 | 1.863 | 1.611 | 3,545,768 | 102,514,688 |
| 5 | 1.941 | 1.546 | 3,546,920 | 106,708,992 |

Median elapsed time was 2.146 seconds and nearest-rank p95 was 3.779 seconds.
Median logical throughput was 1.398 MiB/s. The p95 WAL delta was 3,546,920
bytes and p95 process RSS was 106,708,992 bytes. All five used executable
SHA-256 `03404da5304519285a0ae942295e740266e37e0642839059697cf30c6e06e367`.

On the same host, the worker then reused the verified manifest from its own
seal while reading and checking the sealed bytes again before publication.
Recovery from a lost seal still reconstructs the expected manifest from the
original capture. The same optimized fixture used a fresh database for each
run. The native correctness suite was active on the host.

| Run | Elapsed seconds | Logical MiB/s | WAL bytes | Process peak RSS (bytes) |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 1.713 | 1.751 | 3,546,896 | 98,598,912 |
| 2 | 1.697 | 1.768 | 3,546,296 | 98,516,992 |
| 3 | 1.862 | 1.612 | 3,546,880 | 99,713,024 |
| 4 | 3.876 | 0.774 | 3,546,896 | 100,253,696 |
| 5 | 1.730 | 1.735 | 3,546,912 | 100,761,600 |

Median elapsed time was 1.730 seconds and nearest-rank p95 was 3.876 seconds.
The median transfer rate was 1.735 MiB/s. The lower median and higher p95
than the preceding five runs leave sustained throughput unqualified. Median
WAL was 3,546,896 bytes and p95 process RSS was 100,761,600 bytes.
Executable SHA-256 was
`d575141393cede286e5b59a98a6a6b0a6c1e9b38efe3452a74fd3135348a9d33`.

This command reproduces one transfer on an isolated, idle PostgreSQL instance.

```bash
source .env && ./run_tests.sh warm_worker_wal_and_logical_throughput -- --ignored --test-threads=1 --nocapture
```

### Warm backlog on one worker

On 2027-01-01 the ordinary worker processed four consecutive scheduled
transfers on macOS arm64 with a local filesystem and a separate, otherwise
idle split-role PostgreSQL 18.7 instance. Each claim covered one closed
collection version with a distinct 3 MiB description. The default single
slot became available after each retirement. One timer and cluster WAL
interval covered the first submission through the last completion, including
the three intervening admissions. The worker had no earlier readers to drain.

Each run moved 12,585,948 logical bytes and published 12,594,588 stored
bytes. The handoff and retirement readbacks accounted for at least 25,189,176
additional bytes. This lower bound excludes sealing, retries and any other
reads. Only the original logical bytes count toward throughput. After the
timed interval the test reopened each artifact, matched the removal receipt
and checked for residual publication claims, owners and claimed captures.
These checks do not measure physical erasure or orphan cleanup.

The unoptimized test executable ran once for warm-up (27.234 seconds)
and five times in fresh processes and databases. Other builds ran on the
host. The executable SHA-256 was
`cec3f63dc93f3fbe9e356e8151995771a4b9e68da69e10869dad9f73eaf0cef1`.

| Run | Seconds | Logical MiB/s | WAL bytes | Kernel peak RSS bytes | Sampled peak RSS bytes | Longest sample gap µs | Oldest retirement ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 23.460 | 0.512 | 15,785,856 | 160,022,528 | 160,022,528 | 27,211 | 23,570 |
| 2 | 29.028 | 0.413 | 14,633,688 | 135,708,672 | 135,692,288 | 146,799 | 29,119 |
| 3 | 25.735 | 0.466 | 15,943,240 | 164,380,672 | 164,298,752 | 28,306 | 25,899 |
| 4 | 23.593 | 0.509 | 16,159,528 | 160,759,808 | 160,759,808 | 29,046 | 23,718 |
| 5 | 27.722 | 0.433 | 14,635,128 | 143,622,144 | 143,622,144 | 50,744 | 27,944 |

Median and nearest-rank p95 elapsed times were 25.735 and 29.028 seconds.
Median throughput was **0.466 MiB/s**, below P5's 4 MiB/s target. The p95
was 0.512 MiB/s. Comparing this debug run with an optimized single transfer
would confound build settings and workload. Median and p95 WAL were 15,785,856
and 16,159,528 bytes. Even the combined four claims stayed under 64 MiB in
each run. The largest kernel peak was 164,380,672 bytes. The kernel figure
includes process setup through the end of the measured interval. Sampling
requested 20 ms intervals and missed that cadence under load.

Across the 20 versions the median time from version closure to retirement
was 17.717 seconds and p95 was 27.944 seconds, including fixture preparation.
The longest interval was 29.119 seconds. These measurements leave the Linux
profiles, full H4 load, slow and concurrent readers, steady 10k expiry and
recovery cleanup unqualified. Keep the H1, P5 and P6 gates in place.

Run this once for warm-up and five more times on an isolated instance.

```bash
source .env && ./run_tests.sh warm_worker_backlog_throughput -- --ignored --test-threads=1 --nocapture
```

### Optimized Linux worker

The [January 2027 release-profile runs](warm_archive_movement.md) on
PostgreSQL 18.6 moved 32 versions at a median 5.116 MiB/s. The largest
one-version claim generated 8.02 MiB of WAL. Both P5 limits held for this
shape. P6 failed in every 10,000-version refill run. Even the best run had
9,423 initial versions still pending after an additional minute. The shared
profile and recovery under load remain unqualified.

## Performance targets

Use five fresh runs after declared warm-up; report all samples and median/p95
where applicable. Failure blocks dependent acceptance until fixed or explicitly
revised with evidence, and cannot waive H1–H5.

| ID | Profiles/issues | Target | Method and pass rule |
| --- | --- | --- | --- |
| P1 | Archive exact; #514/#519 | Catalog at most 5% of retained encoded bytes plus 1 MiB fixed overhead | Include every online catalog/index/manifest dependency at 10k/100k versions after identical maintenance. |
| P2 | Archive exact; #514/#519 | Exact read at most max(2 MiB, result bytes + 2 MiB) and 8x result bytes + 1 MiB; as-of at most max(4 MiB, result bytes + 4 MiB) and 16x result bytes + 2 MiB | Satisfy both bounds, counting verification and dependency reads. The absolute allowance accommodates H3's 4 MiB row. |
| P3 | Local/shared; #507 | Claim p95 at most 25 ms, p99 100 ms; coordination-lock p95 10 ms | Real claims with releasing capacity; at most 12 round trips and 1,024 examined candidates including retries. Report empty/failed polls separately. |
| P4 | Shared; #507 | Ordinary-lane shares within 5 percentage points of weights over 10k selections with all compared classes continuously eligible; promotion at most one in eight successes | Also measure skew, unequal durations, caps, reservations, overdue saturation and shrinking pools, reporting cap-blocked time and per-principal opportunities separately. At least 85% utilization of eligible non-reserved slots while runnable work exists. Starts are not CPU shares. |
| P5 | Archive exact; #513/#515/#518 | At most 64 MiB WAL per H4 batch; sustained movement at least 4 MiB/s | Isolated cluster LSN deltas include publication/retirement/cleanup. Separate logical throughput from verification traffic. |
| P6 | Local/shared; #512/#513/#515 | Eligible expiry p95 lag at most 60 s; orphan cleanup within 300 s after recovery | Steady 10k workload with releasing capacity; separately report outages, holds, recovery drain and oldest outstanding age. |
| P7 | Artifact slow; #508 | At least 0.8 MiB/s upload throughput per 1 MiB/s stream | Report producer/upload/verification/publication separately, count upload and full read-back, preserve H1/H2. Publication still requires completed verification. |
| P8 | Archive exact; #518 | At most 128 MiB source-plus-destination bytes per touched 64 MiB segment, plus reported verification traffic | Erase 1% of records; report all touched segments instead of extrapolating one segment's cost to the dataset. |

For the PostgreSQL short collection fixture in #514, see
[revision 3](#revision-3-for-short-collection-histories) for the two
adjustments to P1 and P2. The table retains the original comparisons.

The task-retention observer writes its raw report before returning failure when
steady detail or receipt expiry misses P6, or lacks complete eligible evidence.
This stops later output-expiry and recovery probes from running after a known
latency failure. A bounded smoke drill without a steady phase remains a
correctness check and cannot establish P6 acceptance.

On 2026-11-01, the maintainer approved completing the functional task-retention
implementation in [#544](https://github.com/hubuum/hubuum/pull/544) while deferring
P6 qualification to [#561](https://github.com/hubuum/hubuum/issues/561), after
reviewing the failed diagnostic bounds and successful full drain/resource checks.

On 2026-12-29, the maintainer [closed #561 by scope](https://github.com/hubuum/hubuum/issues/561#issuecomment-8194706578)
and accepted task retention for Project 3. P6 remains unqualified. Its targets
and resource ceilings still apply. The [latest diagnostics](task_retention_measurement.md#29-december-2026-scope-decision)
leave the performance sign-offs for #513 and #515 outstanding.

P4 proposes an eight-claim promotion interval for evaluation, not shipped defaults.
Catalog/segment limits reflect bounded block reads and an initial 5% online
metadata envelope. Memory/spool ceilings support four concurrent streams without
retaining four 1 GiB artifacts. WAL limits allow write amplification up to four
times bounded input; latency/throughput targets remain hypotheses to validate.

## Reproduction and current evidence

Use Python 3.11+ for tooling. Build the existing binaries and migrate a fresh
local disposable database:

```bash
cargo build --locked --release -p hubuum-scale-benchmark
cargo build --locked --release --features embedded-migrations --bin hubuum-admin
createdb hubuum_lifecycle_504
target/release/hubuum-admin --migrate \
  --database-url postgres://localhost/hubuum_lifecycle_504
/usr/bin/time -v target/release/hubuum-scale-benchmark lifecycle-inventory \
  --database-url postgres://localhost/hubuum_lifecycle_504 \
  --profile-spec scale-benchmarks/lifecycle/dataset-v1.toml \
  --output target/lifecycle-504/inventory.json
dropdb hubuum_lifecycle_504
```

The loader rejects populated domain databases; every reproduction needs a fresh
database and permission to set `session_replication_role` for the existing scale
loader. Reports include full specifications, base manifest, DB identity/settings,
before/after relation sizes and load-plus-inventory WAL. The manifest identifies
the base corpus; the workload describes the overlay. No API or worker runs in
this offline inventory. Preserve `/usr/bin/time` output alongside the JSON.

The [recorded baseline](lifecycle_baseline.json) uses
`lifecycle-unconstrained-local-v1`: PostgreSQL 18.6 in a separate rootless Podman
instance, pool 8, 256 MiB shared buffers, local loopback and an unoptimized Rust
1.98 build. No API/worker processes run. The host exposes 32 logical CPUs and
about 62 GiB RAM; it cannot enforce rootless CPU cgroups. Storage medium and RTT
were not independently measured. It is diagnostic storage evidence, not a run
of the constrained acceptance profiles. Concurrent compilation makes elapsed
time unsuitable for latency comparisons.

| Measurement | Base corpus | After lifecycle overlay |
| --- | --- | --- |
| Inventoried relations | 71 | 71 |
| Rows | 89,998 | 100,098 |
| Encoded logical bytes | 37,965,571 | 168,506,283 |
| Table/TOAST/auxiliary allocation bytes | 16,932,864 | 155,713,536 |
| Relation index allocation bytes | 30,973,952 | 46,981,120 |

The complete load and two inventories took 48,366 ms and generated 276,133,408
WAL bytes on that isolated instance. This is whole-fixture setup work, not P5's
bounded lifecycle batch. Inventory-client peak RSS was 36,687,872 bytes, not
worker RSS. Object history increased from 10,884 to 20,884 rows; 100 MiB of task
output was added. Allocated sizes include update churn and retained history;
the report does not promise that deleting equivalent logical bytes reclaims the
same disk space. Empty result/staging tables remain unmeasured workload costs.

Reproduce the diagnostic run with the exact image and build mode below. The
known password is solely for this disposable fixture. The database and container
names must be unused before starting:

```bash
cargo build --locked -p hubuum-scale-benchmark
docker run --detach --rm --name hubuum-lifecycle-baseline \
  --env POSTGRES_PASSWORD=lifecycle-disposable --publish 127.0.0.1::5432 \
  docker.io/library/postgres@sha256:0377e72c5289ed2f98cf61b1a9c2db9eb9d300317fe14244492fbc94343b3d04 \
  postgres -c shared_buffers=256MB -c max_connections=200
export PGHOST=127.0.0.1 PGUSER=postgres PGPASSWORD=lifecycle-disposable
export PGPORT="$(docker port hubuum-lifecycle-baseline 5432/tcp | cut -d: -f2)"
# Wait for pg_isready to succeed before creating the database.
pg_isready
createdb hubuum_lifecycle_504
export LIFECYCLE_DATABASE_URL="postgres://postgres:lifecycle-disposable@127.0.0.1:$PGPORT/hubuum_lifecycle_504"
diesel migration run --locked-schema \
  --migration-dir crates/hubuum-storage-postgres/migrations \
  --database-url "$LIFECYCLE_DATABASE_URL"
/usr/bin/time -v bash -c \
  'exec target/debug/hubuum-scale-benchmark lifecycle-inventory --database-url "$LIFECYCLE_DATABASE_URL" --output target/lifecycle-504/inventory.json'
dropdb hubuum_lifecycle_504
docker rm --force hubuum-lifecycle-baseline
```

The JSON summary records input hashes, manifest identity, environment, aggregate
sizes, selected families and the complete relation coverage list. Raw reports
belong with benchmark artifacts; they are not committed. Existing
[backup memory evidence](backup_memory.json) remains a separate baseline for the
250k-object/1m-relation fixture on its recorded environment. It measures
capture/restore, not #508 verified task-output streaming. No archive/catalog path
was measured in that inventory. See the [later collection measurements](history_archive_budgets.md).

## Revision ledger and downstream gates

| Revision | Previous target | New target | Evidence and rationale |
| --- | --- | --- | --- |
| 1, 2026-10-27 | None | H1–H5, P1–P8 above | Initial one/four-slot profiles and bounded-block contracts. Latency/throughput targets are hypotheses, not measurements of unimplemented archives. |
| 2, 2026-10-29 | #508's `artifact-slow-v1`, H2 2 GiB/worker | `artifact-remote-v2`, H2 4 GiB/worker, 8 GiB/deployment; H1 and P7 unchanged | Separate repeated slow transfer from maximum-row/output qualification; account for two overlapping spool/output reservations per worker. See the profile and evidence below. |
| 3, 2026-12-30 | #514 short collections on PostgreSQL, P1 5% + 1 MiB and P2 exact 8× + 1 MiB subject to the absolute bound | Allow up to 5% of stored chunk bytes for chunk overhead and 64 additional shared pages per cold exact query within the same absolute bound | [Five paired runs](history_archive_budgets.md) isolate storage overhead and cold reads. Provider and reply limits stay fixed. |

Never overwrite a target to make a failing measurement pass. Append old/new
values, fixture, evidence, rationale and approval context, retaining this revision.
Issue #507 must cite P3/P4 and real concurrent-worker runs. #508 must cite H1–H3/P7
through real export hydration/rendering, backup capture/serialization, verification
and download. #514 adds H1–H5/P1/P2; movement/erasure/cleanup add P5/P6/P8.
Legacy-reader exceptions require finite limits and separate measurements. Empty
tables and synthetic timestamps cannot satisfy those implementation gates.

## Revision 3 for short collection histories

The Project 3 maintainer allowed evidence-based budget adjustments during
[draft #790](https://github.com/hubuum/hubuum/pull/790). This branch applies
the two changes below to #514 on PostgreSQL 18 with 8 KiB pages. The
[paired measurements](history_archive_budgets.md) retain the original
comparisons. We fixed both formulas after warm-up and before scoring the
five measured pairs. These are engineering targets for this fixture.
Production rollout and qualification remain separate decisions.

**P1 applies to the PostgreSQL-backed catalog with 100 versions per
collection at 10,000 and 100,000 versions.** Let F be the framed record
bytes, C the sum of stored chunk column sizes and Q the allocation of the
chunk relation including TOAST and indexes less C. Record the whole
physical allocation separately. Include Q in the metadata charge along with
the packed online catalog, destinations, attempts including manifests, and
all segment headers, indexes and footers.

- Keep the original allowance A = floor(F / 20) + 1 MiB for all charges
  except Q. Cap the inclusive charge at A + min(Q, floor(min(C, F) / 20)).
- This limits the adjustment to actual storage overhead at the original
  5% rate, capped by both stored and logical size. Lower compression
  increases PostgreSQL page and index costs even for the same catalog.
  To prefer another layout, also require a physical saving on matched inputs.

**P2 applies to cold exact collection lookups including verified ancestor
reads.** For R result bytes, compare PostgreSQL shared reads against
min(R + 2 MiB, 8 × R + 1.5 MiB). The fixed part of the second bound
increases by 64 pages (512 KiB), halfway from 1 MiB to 2 MiB. This covers
the extra pages observed on small results without increasing either slope
or the absolute bound. Apply it once across the query including dependencies
and retries. Report cold and warm retries separately. Cache misses in
PostgreSQL do not establish physical disk reads.

Keep the original exact comparison min(R + 2 MiB, 8 × R + 1 MiB) for
provider bytes and PostgreSQL replies. All as-of comparisons keep
min(R + 4 MiB, 16 × R + 2 MiB). Other workloads, engines and issues
including #519 keep their existing targets. H1–H5, authorization,
integrity checks and retry charging remain unchanged.

## Revision 2: artifact acceptance and production tuning

Revision **2**, dated **2026-10-29**, applies to #508. Other consumers retain
revision 1 until their own measured revision. The issue's acceptance ceilings are
engineering profiles; administrators can tune production admission within the
stable format envelope described in [verified task artifacts](../artifact_staging.md).
Changing write policy cannot weaken verification, invalidate retained output, or
release outstanding cleanup obligations.

| Contract | Revision 2 for #508 | Reason |
| --- | --- | --- |
| H1 | Keep 512 MiB per two-slot worker, including renderer children and process baseline. Require both 20 ms RSS sampling and native process/child high-water measurements. | A separate renderer must not hide memory outside the parent process. |
| H2 | 4 GiB spool/staging reservations per worker; keep 8 GiB deployment-wide. Include abandoned attempts through local-producer quiescence and physical cleanup. | Two concurrent 1 GiB outputs can each overlap a replay spool. Revision 1's 2 GiB worker allowance could not admit both full reservations. |
| H3 | Keep the 1 GiB qualification ceiling, 4 MiB encoded row, 1 MiB block, 1,024 blocks and 256 KiB manifest for this profile. | The finite 64 GiB reader envelope permits production tuning; it is not a claim that the largest format value was benchmarked. |
| P7 | Keep at least 0.8 MiB/s upload per stream with a 1 MiB/s artificial destination rate. | Report capture/render, upload, independent verification, publication and download separately. |

`artifact-remote-v2` measures these contracts on a macOS 27.2 ARM64 host
(Mac14,12, 12 logical CPUs, 32 GiB RAM), Rust 1.99, local APFS temporary storage,
and a remote PostgreSQL 18.6 server. Each process has a pool of eight connections, a 30-second acquisition timeout,
a 30-second statement timeout, and two executing output slots; two fresh worker processes share each disposable
database. The driver sets the persisted deployment/principal/collection/kind
resident limits to 8 GiB. Worker CPU and cgroup memory limits are not imposed;
the 512 MiB RSS ceiling is an asserted measurement. The server reports 128 MiB
shared buffers, 4 MiB work memory and 100 connections. Server CPU/memory limits
and peak server RSS are unavailable and are recorded as unknown, separately from
worker RSS. Connection-plus-query wall time is sampled five times per database;
it includes process and connection setup and must not be described as pure RTT.
Results apply to this named remote profile; they do not qualify the original
constrained local host.

The acceptance fixture separates sustained slow transfer from maximum-size
qualification:

- One warm-up and five fresh measured runs use 1,024 rows with 64 KiB source-row
  targets, a 128 MiB output ceiling, and four concurrent real producers: JSON,
  two text templates, and a backup. Exports contain about 63 MiB; the backup
  captures both worker datasets and contains about 127 MiB. Writes, independent
  read-back, and streamed download each receive the 1 MiB/s delay.
- Fresh bulk runs use 4 MiB source-row targets and a 1 GiB-minus-1 MiB output
  ceiling, leaving a small allowance for task metadata in shared admission.
  Two export workers use 255 rows each; a mixed export/backup pair uses 127 rows
  each so the backup of both datasets fits. These runs remove artificial delay
  to exercise producer memory at full speed near the output ceiling.
- Exact 4 MiB encoded-row and one-byte-overflow tests include JSON framing.
  Protocol tests separately cover empty output, final partial blocks, exact and
  exceeded manifest/block limits, interrupted verification and corruption.
  Lifecycle contracts cover cancellation and worker loss at publication phases.

The smaller repeated slow fixture still traverses dozens of full blocks per
stream and hundreds of blocks for the backup's upload/read-back/download. The
bulk runs prevent that smaller fixture from concealing an output-sized allocation.
Five-run throughput distributions apply to the sustained slow fixture; bulk runs
are resource/integrity qualification, not a latency distribution. This reduces a
multi-hour throttled repetition while preserving separate pressure from slow
consumers, maximum rows, maximum profile output, and concurrent production paths.
Production sizes, deadlines, storage media or concurrency beyond this profile
require rerunning the driver with those settings; integrity and finite admission
bounds remain mandatory at every setting.

Reproduce the profiles with Python 3.11+ and the test connection variables from
`.env`. The account needs `CREATEDB` and does not need `CREATEROLE`:

```bash
source .env
python3 -I -S tests/python/run.py integration artifact-pipeline \
  --release --runs 5 --warmup 1 --output /tmp/artifact-slow.jsonl
python3 -I -S tests/python/run.py integration artifact-pipeline \
  --release --modes export export --rows 255 --row-bytes 4194304 \
  --output-limit 1072693248 --rate 0 --runs 1 --warmup 0 \
  --output /tmp/artifact-large-exports.jsonl
python3 -I -S tests/python/run.py integration artifact-pipeline \
  --release --rows 127 --row-bytes 4194304 --output-limit 1072693248 \
  --rate 0 --runs 1 --warmup 0 --output /tmp/artifact-large-backup.jsonl
```

The resource driver invokes real task executors and production download streams;
it does not run a complete HTTP server or initialize the global metrics exporter.
Legacy inline readers remain the separately documented finite compatibility
exception. Protocol, application/API, migration, split-role and production
container checks remain independent required gates.

## Recorded revision 2 results

The [complete report](artifact_pipeline.md) records one warm-up, five fresh
slow-transfer samples, and two separate maximum-row/output runs. All runs use
two worker processes with two concurrent production paths per process.
Across the five measured samples and both bulk cases, native worker-plus-child
peak RSS was **428.95 MiB** and the largest 20 ms RSS sample was
**394.09 MiB**, both below H1's 512 MiB ceiling. Peak deployment
reservation was **7.9932 GiB**, below H2's 8 GiB limit.

| Slow-transfer path | Minimum upload (MiB/s) | Median upload (MiB/s) | p95 upload (MiB/s) |
| --- | --- | --- | --- |
| backup/backup | 0.886 | 0.907 | 0.927 |
| backup/template | 0.874 | 0.899 | 0.932 |
| export/json | 0.886 | 0.902 | 0.933 |
| export/template | 0.880 | 0.904 | 0.932 |

Every measured stream exceeds P7's 0.8 MiB/s target. Upload, independent
read-back and download were each throttled to 1 MiB/s; upload throughput
excludes capture/render and independent verification. The raw report records
every phase and all five samples. With five observations, nearest-rank p95
is the maximum observation; it is not a high-confidence tail estimate.

| Bulk fixture | Largest JSON output (bytes) | Largest template output (bytes) | Backup output (bytes) |
| --- | --- | --- | --- |
| Two export workers | 1,069,338,784 | 1,069,286,655 | — |
| Export and backup workers | 532,572,704 | 532,546,687 | 1,061,086,443 |

Bulk fixtures use 4 MiB source-row targets and verify publication and complete
download near the profile output ceiling. Exact encoded-row and one-byte
overflow behavior remain covered by the separate boundary tests. These
runs do not qualify 64 GiB artifacts or the original constrained-host profile.

Slow samples were measured at `e9efba53f867becbbf31c3cc853981302e23fecd`.
Bulk export qualification includes the export compatibility fixes at
`6c1187916dac097345b409e826a68ec1fc3854c4`; the mixed bulk run uses
`3ffc7ebcb5e4d16f308afbf13d96d7af906410c9`. The intervening
changes add an optional functional-test polling budget, restore the hydration
progress event, preserve the existing oversized-template error mapping, and
accept format 12 at the restore boundary. That version guard is outside the
measured creation/download path.
The report pins the revision for every raw sample.

The driver sets a one-hour export stage timeout and 10,000,000 template fuel
units for these large remote fixtures; the isolated renderer retains its
five-second deadline and 128 MiB heap ceiling. Output/spool limits vary by
fixture as shown in the reproduction commands. These are explicit profile
settings, not new production defaults.

Repository tests ran concurrently in separate databases on the same PostgreSQL
server, with local compilation during parts of qualification. The measurements
include that contention; they do not establish dedicated-host latency.

An earlier diagnostic series accidentally inherited the general fixture's
20-connection pool and later hit a two-second pool acquisition timeout.
Those samples are excluded. The reported runs use an actual eight-connection
pool with explicit 30-second acquisition and statement timeouts. Legacy
inline output readers remain outside the new streaming memory guarantee; see
[the finite compatibility exception](../artifact_staging.md#integrity-and-downloads).
