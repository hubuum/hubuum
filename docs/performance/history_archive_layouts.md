# Archive block size and catalog growth

**Keep 64 KiB blocks as the default.** The 16 KiB option cuts the bytes
charged for small, isolated reads, especially when a record lies beyond the
first block. Applied to every collection it can exceed the metadata budget.
It also more than doubles the PostgreSQL statement count for the 3 MiB rows.

This [#514](https://github.com/hubuum/hubuum/issues/514) experiment follows
the [offline dependency comparison](history_segment_prototype.md#smaller-dependency-segments).
It measures authorized collection reads and filesystem rewrites. See also the
[follow-up on small indexes and linked reads](#small-indexes-and-linked-collection-reads).
A dependency-bearing descriptor still cannot establish complete coverage
for a collection query.
The results do not authorize deleting hot rows or enabling live providers.

## Catalog cost

Each row summarizes five fresh allocations. Sizes are nearest-rank p95 bytes,
so with five samples each column shows its maximum. KiB denotes block size.
The total includes the online catalog, embedded segment indexes and provider
metadata. Individual maxima can occur in different runs.

| Versions | Per resource | KiB | Artifacts | Online catalog | Provider metadata | Total | P1 limit | Over / 5 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 10,000 | 100 | 64 | 100 | 696,320 | 410,852 | 1,143,872 | 1,834,346 | 0 |
| 10,000 | 100 | 16 | 100 | 696,320 | 426,975 | 1,160,522 | 1,834,346 | 0 |
| 10,000 | 1,000 | 64 | 10 | 614,400 | 427,079 | 1,084,848 | 1,833,972 | 0 |
| 10,000 | 1,000 | 16 | 10 | 622,592 | 492,116 | 1,150,031 | 1,833,972 | 0 |
| 10,000 | 5,000 | 64 | 2 | 622,592 | 443,831 | 1,107,703 | 1,834,365 | 0 |
| 10,000 | 5,000 | 16 | 10 | 614,400 | 492,969 | 1,150,564 | 1,834,365 | 0 |
| 100,000 | 100 | 64 | 1,000 | 6,438,912 | 2,019,427 | 8,825,280 | 8,916,091 | 0 |
| 100,000 | 100 | 16 | 1,000 | 6,438,912 | 2,532,067 | 9,337,920 | 8,916,091 | 5 |
| 100,000 | 1,000 | 64 | 100 | 5,496,832 | 2,139,317 | 8,068,529 | 8,911,141 | 0 |
| 100,000 | 1,000 | 16 | 100 | 5,496,832 | 2,752,083 | 8,673,732 | 8,911,141 | 0 |
| 100,000 | 5,000 | 64 | 20 | 5,423,104 | 1,902,544 | 7,731,525 | 8,911,719 | 0 |
| 100,000 | 5,000 | 16 | 100 | 5,431,296 | 2,645,081 | 8,491,505 | 8,911,719 | 0 |

The distribution of versions matters. At 100,000 versions across 1,000
resources, smaller blocks exceeded the allowance in all five runs. The worst
overrun was 421,829 bytes. At 20 resources with the same total versions, the
smaller layout fit even with five locations per resource. A test with only
long histories would miss the failure.

Every hundredth description is 64 KiB. The other 99 are 256 bytes and all
are highly compressible. Each pair uses the same identities, intervals and
payloads. At 100 and 1,000 versions both layouts have one artifact per
resource. At 5,000 versions both take five 1,000-descriptor catalog additions.
The default references one artifact throughout. The smaller layout references
five, so this comparison measures segmentation and block size together.
The fixture compares digests of the framed input, checks each distinct
location against its manifest and reconciles PostgreSQL block counts and
encoded bytes in the 5,000-version case.

The [P1 comparison](lifecycle_budgets.md#performance-targets) uses 5% of framed
record bytes plus 1 MiB. Fresh temporary tables use the application schema
and identical `ANALYZE` steps. The online catalog includes the packed table,
description history, TOAST and indexes. Provider metadata includes destinations,
attempts with manifests, and chunk storage with TOAST and indexes, less the
physical chunk column bytes. This counts manifests once. The table
uses the earlier index-only convention for segment overhead. Counting the
scope header and footer too adds 101 bytes per artifact. In the 1,000-resource
case this consumes the default's 90,811 bytes of headroom at p95 and pushes
four of five default runs over the same limit, by up to 10,189 bytes. No
other pass count changes. Allow for that cost before treating either layout
as qualified.
These allocations exclude update bloat, live pin graphs and concurrent writes.

## Authorized reads

The service publishes the same 100 closed collection revisions twice, swapping
the order of the two layouts in a separate database. A directly authorized
reader uses both the exact version and the start of its validity interval for
as-of selection. Each lookup goes through capture, execution and final access.
Checks require complete coverage, the expected catalog generation and the
original row. Separate PostgreSQL and memory tests revoke the local grant
between execution and access and require denial for both query types.

Each row below covers ten lookups across five runs and two publication
positions. Values are p95 bytes or statement counts. The allowance column
uses the smallest limit observed for the row. Each of the 200
lookups stayed within its own P2 allowance on every measured dimension.

| Description | Lookup | KiB | Provider | Replies | Shared reads | Statements | Min P2 limit |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Early 256 B | as-of | 64 | 117,177 | 194,688 | 991,232 | 430 | 2,110,128 |
| Early 256 B | as-of | 16 | 45,913 | 123,511 | 983,040 | 430 | 2,110,128 |
| Early 256 B | exact | 64 | 117,177 | 196,501 | 1,015,808 | 430 | 1,055,064 |
| Early 256 B | exact | 16 | 45,913 | 125,320 | 1,007,616 | 430 | 1,055,064 |
| Interior 256 B | as-of | 64 | 182,713 | 260,892 | 1,105,920 | 437 | 2,110,144 |
| Interior 256 B | as-of | 16 | 62,297 | 140,473 | 1,114,112 | 437 | 2,110,144 |
| Interior 256 B | exact | 64 | 182,713 | 261,036 | 933,888 | 437 | 1,055,072 |
| Interior 256 B | exact | 16 | 62,297 | 140,591 | 942,080 | 437 | 1,055,072 |
| Repeated 3 MiB | as-of | 64 | 3,262,905 | 3,371,972 | 1,097,728 | 766 | 7,340,586 |
| Repeated 3 MiB | as-of | 16 | 3,191,641 | 3,391,480 | 1,122,304 | 1,774 | 7,340,586 |
| Repeated 3 MiB | exact | 64 | 3,262,905 | 3,372,084 | 950,272 | 766 | 5,243,434 |
| Repeated 3 MiB | exact | 16 | 3,191,641 | 3,391,648 | 974,848 | 1,774 | 5,243,434 |
| Low compression 3 MiB | as-of | 64 | 3,328,441 | 3,438,132 | 4,366,336 | 773 | 7,340,588 |
| Low compression 3 MiB | as-of | 16 | 3,208,025 | 3,408,542 | 4,431,872 | 1,781 | 7,340,588 |
| Low compression 3 MiB | exact | 64 | 3,328,441 | 3,438,260 | 4,194,304 | 773 | 5,243,436 |
| Low compression 3 MiB | exact | 16 | 3,208,025 | 3,408,640 | 4,259,840 | 1,781 | 5,243,436 |
| 64 KiB | as-of | 64 | 248,249 | 392,439 | 1,114,112 | 444 | 3,154,640 |
| 64 KiB | as-of | 16 | 127,833 | 273,825 | 1,097,728 | 465 | 3,154,640 |
| 64 KiB | exact | 64 | 248,249 | 392,496 | 1,073,152 | 444 | 1,577,320 |
| 64 KiB | exact | 16 | 127,833 | 273,945 | 1,056,768 | 465 | 1,577,320 |

Provider bytes measure the charged manifest and whole blocks including
verification. PostgreSQL replies already include the bytes returned by the
provider. Shared reads count pages brought into PostgreSQL shared buffers,
which may come from the operating system cache. Compare these three measures
independently. Adding them would double count work. Request traffic and
reply bytes by phase are in the dataset.

The exact allowance is the smaller of `payload + 2 MiB` and
`8 × payload + 1 MiB`. As-of uses the smaller of `payload + 4 MiB` and
`16 × payload + 2 MiB`. Payload is the serialized result, including fields
besides the description. The early row starts in the header block. The
interior row is at zero-based index 96. For the repeated 3 MiB description,
smaller provider reads still produced more reply traffic because more blocks
went through the database protocol.

Before each lookup the probe evicted the disposable database's application
and control relations, indexes and TOAST from shared buffers. It rejected
skipped buffers, counter resets and statement eviction. No temporary blocks
were read or written. This measures database and provider work. It excludes
HTTP delivery and streaming to a slow consumer.

### Publication

Each column gives the p95 across five publications for that layout and
position. First and replacement use the same closed revisions in a given
database. PostgreSQL wire counts include staging,
verified artifact publication and catalog access. They exclude creation of
the original revisions. Stored bytes include the manifest.

| KiB | Publication | Blocks | Manifest | Stored | Requests | Replies |
| --- | --- | --- | --- | --- | --- | --- |
| 64 | First | 99 | 3,681 | 6,474,155 | 7,155,224 | 13,315,265 |
| 64 | Replacement | 99 | 3,681 | 6,474,169 | 7,200,080 | 13,327,788 |
| 16 | First | 395 | 14,337 | 6,484,825 | 7,986,641 | 13,791,601 |
| 16 | Replacement | 395 | 14,337 | 6,484,811 | 8,016,884 | 13,804,175 |

### Resuming an authorized capture

A separate warm-cache experiment discards an authorized exact read of the
interior 256-byte description and resumes the same capture in a newly admitted
execution. Both reads must match the original row, identity, scope, generation
and published location. The first measurement includes the query, retrieval
enrollment and a simulated direct provider observation. The second includes
admission, resume and final access. Both exclude settlement and reservation
inspection. Each row reports p95 bytes over ten pairs.

| KiB | First provider | Retry provider | Both provider reads | First replies | Retry replies |
| --- | --- | --- | --- | --- | --- |
| 64 | 182,713 | 182,713 | 365,426 | 282,457 | 245,049 |
| 16 | 62,297 | 62,297 | 124,594 | 162,018 | 124,609 |

Each pair reserved 33,554,432 bytes, two 16 MiB attempts against the 64 MiB
capture budget. The reservation persists even when actual reads cost less.
This exercise covers a successful re-read. It cannot establish outage recovery,
a retry from cold storage or end-to-end dependency read costs.

## Rewriting a 1% subset

The filesystem fixture removes 1% of object versions across 32 collections
with seed 514. It holds the identities, payloads and target set fixed. Every
replacement uses the default writer. Only the source layout changes.
All five runs produced identical per-segment measurements. File counts include
regular files for blocks and metadata. Other columns give bytes.

| Versions | KiB | Touched | Source files | New files | Peak per segment | Source + writes | Verification | Untouched | Total |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 10,000 | 64 | 32/32 | 346 | 345 | 4,622,985 | 28,268,072 | 15,481,154 | 0 | 43,749,226 |
| 10,000 | 16 | 34/36 | 955 | 335 | 4,577,613 | 24,001,994 | 14,280,172 | 1,325,008 | 39,607,174 |
| 100,000 | 64 | 36/36 | 2,101 | 2,085 | 45,516,363 | 256,469,752 | 129,739,572 | 0 | 386,209,324 |
| 100,000 | 16 | 100/120 | 8,345 | 2,194 | 31,508,155 | 232,211,632 | 123,720,678 | 13,250,080 | 369,182,390 |

P8 limits source open, frame scan and replacement writes to 134,217,728 bytes
per touched segment. All 1,010 observations fit. The total also includes
destination verification and reads of untouched sources. It excludes fixture
creation, subsequent correctness checks and filesystem overhead. At 100,000
versions the smaller sources reduced peak bytes per segment but increased
the number of touched segments from 36 to 100. The file count and extra
reads of untouched segments matter when budgeting a complete rewrite.

Source batches allow up to 10,000 records and 64 MiB by default, or 1,000
records and 16 MiB for the dependency layout. Both reserve space for the
header, the full 1 MiB v3 index allowance and footer before adding frames.
A preliminary warm-up exposed an oversized group when splitting only by row
count. The corrected fixture resumes at the first deferred frame and checks
the result against the same limits.

## Reproduction and scope

The [per-run dataset](history_archive_layouts.json) records the source commits,
column names and observations. `default` denotes 64 KiB blocks and
`dependency_batch` denotes 16 KiB blocks. Position 0 is the first publication,
position 1 its replacement. Retry positions follow the corresponding publication
in the same process. `lookup.block_bytes` is the PostgreSQL page size.
`touched_per_run` stores the common 202 segment rows once, after comparing
them across runs.

Use the [split-role test setup](../testing.md) on disposable PostgreSQL 18.
Load `pg_stat_statements` at startup, enable planning statistics and make
`pg_buffercache` available. The measured instances ran PostgreSQL 18.7
with two CPUs and 2 GiB each. Autovacuum was disabled only on those instances
to isolate relation eviction after a preliminary run skipped two buffers.
A separate database per order avoids collisions between fixtures. No limits
or eviction checks were relaxed. The host used macOS on arm64 and Rust 1.99.1.
Other verification ran concurrently, so these results make no latency claims.

Run each command once to warm up, then five times with fresh test databases.
The 5,000-version diagnostic ran separately with the extended allocation
fixture. Each invocation creates and drops its own database.

```bash
source .env
./run_tests.sh --lib -- --ignored --nocapture --test-threads=1 \
  postgres_archive_service_layout_traffic::case_1_default_first
./run_tests.sh --lib -- --ignored --nocapture --test-threads=1 \
  postgres_archive_service_layout_traffic::case_2_batch_first \
  postgres_archive_catalog_allocation filesystem_dependency_rewrite_traffic
./run_tests.sh --lib postgres_split_archive_catalog_allocation -- \
  --ignored --nocapture --test-threads=1
```

## Small indexes and linked collection reads

The [follow-up samples](history_archive_coverage.json) come from
[the archive diagnostics](https://github.com/hubuum/hubuum/commit/e9c1dedcad8e5692c554f4f2816e8f18df7c1d9f)
with five measured runs per case after warm-up. Each table reports the
nearest-rank p95 across runs. Totals are calculated within each run before
taking percentiles. These measurements leave #514 open.

### Cost including segment framing

Fresh v3 staging tries Zstandard level 11 alongside level 3 for index columns
of at most 8 KiB before compression. It keeps the original bytes on ties or
growth. Larger indexes, durable claims, migrations and survivor rewrites
retain their existing encoding. No reader change or data migration is needed.

The 100,000-version pair keeps the same records, 1,000 resources, 3,000
blocks and manifest sizes. The new frame was shorter for 4,990 of 5,000
indexes. The other ten matched byte for byte. The totals below include all online and
provider metadata plus the index and 101 bytes
of header and footer per artifact. Each resource has 100 versions.

| Versions | Block KiB | Index writer | Embedded index bytes | Total bytes | P1 limit | Over / 5 |
| --- | --- | --- | --- | --- | --- | --- |
| 10,000 | 64 | Fresh | 36,128 | 1,153,939 | 1,834,346 | 0 |
| 10,000 | 16 | Fresh | 36,128 | 1,178,604 | 1,834,346 | 0 |
| 100,000 | 64 | Level 3 | 368,990 | 8,943,099 | 8,916,091 | 5 |
| 100,000 | 64 | Fresh | 354,997 | 8,940,596 | 8,916,091 | 4 |

The indexes saved 13,835–14,110 bytes per pair. PostgreSQL provider overhead
increased by 10,990–11,404 bytes under the same physical-column subtraction
as above. Online allocation was unchanged within each pair. Net savings
were only 2,503–3,003 bytes. The closest passing run had 349 bytes to spare.
The largest overrun was 24,505 bytes. This leaves too little margin to
rely on compression for short histories. The additional encoding CPU cost
remains unmeasured. The comparisons use matched inputs within a pair.
Allocation varies across runs and the earlier series used different inputs.

### Following a collection to its ancestors

Each lookup starts with a 791-byte leaf payload. The reader follows the
parent collection ID and the logical identity captured in each verified row.
It reads the parent and ancestor at the leaf's start time, stopping before
the built-in root. Each of the three queries checks access and discovers
its manifest through the original capture. The test simulates direct
availability of block zero. After moving each source from 64 KiB to 16 KiB
blocks, new execution owners resume the same captures. Every row, generation
and original pin must still match.

| Leaf lookup | Pass | Provider bytes | Reply bytes | Shared read bytes | Statements | Leaf P2 limit |
| --- | --- | --- | --- | --- | --- | --- |
| Exact | First | 69,891 | 448,301 | 696,320 | 1,843 | 1,054,904 |
| Exact | Cold retry | 69,396 | 258,505 | 434,176 | 1,108 | 1,054,904 |
| Exact | Both | 139,287 | 706,806 | 1,130,496 | 2,951 | 1,054,904 |
| As-of | First | 69,891 | 448,187 | 811,008 | 1,843 | 2,109,808 |
| As-of | Cold retry | 69,396 | 258,446 | 425,984 | 1,108 | 2,109,808 |
| As-of | Both | 139,287 | 706,633 | 1,236,992 | 2,951 | 2,109,808 |

Provider totals include discovery once on the first pass. The dataset stores
discovery separately from the three per-capture charges in leaf-to-root order.
The database measurements include authorization, enrollment on the first
pass, execution, final access and settlement. Relocation and the final
reservation audit fall outside the samples. Each pass starts with cold
application relations. PostgreSQL shared reads can hit the host cache.
Replies include provider data, so the columns cannot be added together.

All three measures fit on each individual pass. Charging both passes to a
single leaf exceeded the exact shared-read allowance in five of five runs.
The as-of comparison fit throughout. This is a sensitivity check for a
future combined operation. The actual six 16 MiB reservations total 96 MiB
across **three independent captures**, 32 MiB each. Combining them unchanged
would exceed the 64 MiB per-task H5 ceiling.

Both adapters rejected the ancestor after its grant was revoked while
allowing the two descendant reads. Both also returned
`DependencyIncomplete` with no row and zero charged read bytes for an
exact or as-of descriptor that listed an independently readable version.
Separate access to a version cannot establish atomic dependency coverage.

### Worker memory and paced downloads

One release-mode worker process ran three standard scheduler loops against
the default policy. The scheduler reserves one slot for internal work.
The initial two-slot preflight ran the ordinary tasks sequentially and
failed the overlap check. The measured runs kept the reservation and
required two overlapping ordinary tasks. Both tasks succeeded on their
first attempt in all five runs. Their recorded lifetimes overlapped for
860–942 ms. This measures overlapping leases, without assuming simultaneous
CPU use.

The exact and as-of tasks read the same 4,190,971-byte encoded row with
a repetitive description. A separate process served the immutable outputs.
Two clients each logged in again, found their task and consumed its result
at 1 MiB/s. They repeated the downloads with fresh logins. All 20 responses
matched the expected digest, task identity, generation, coverage, version
and description. The measured worker stayed registered during the downloads.
The clients paced their reads after publication, so this exercises output
replay separately from task execution.

| Process | Median native peak bytes | Max native peak bytes | Max sampled bytes | Longest sample gap |
| --- | --- | --- | --- | --- |
| Worker | 99,811,328 | 102,252,544 | 102,154,240 | 37.250 ms |
| Download API | 114,540,544 | 115,638,272 | 115,621,888 | 37.587 ms |

Each process sampled its own RSS at a target period of 20 ms and recorded
the kernel high-water mark including startup. The worker reported zero
child-process peak bytes. The test excludes fixture setup, PostgreSQL and
the HTTP clients from the two process readings. The 97.5 MiB worker peak
is below H1's 512 MiB ceiling for this fixture. The test uses the release
test harness on macOS arm64. It does not enforce deployment CPU or memory
limits, capture database peak memory, stress a slow remote provider or
cover all row shapes and simultaneous work across replicas. H1 remains open.

### Repeating the follow-up

Use the PostgreSQL setup above. Reset statement statistics only on a
dedicated disposable server between invocations. A preliminary warm-up
detected statement eviction and was excluded. No measured interval permitted
eviction, skipped buffers or a counter reset.

```bash
source .env
./run_tests.sh --lib -- --ignored --nocapture --test-threads=1 \
  postgres_archive_catalog_allocation::case_1_ten_thousand \
  postgres_archive_small_index_allocation postgres_archive_hierarchy_traffic
```

Run the worker probe on a separate disposable PostgreSQL 18.7 instance
with two CPUs, 2 GiB and normal autovacuum. The split-role integration
runner uses a test provisioning URL in `HUBUUM_DATABASE_URL`. Run each
probe once to warm up and five more times with fresh databases.
Use the repeated near-limit case for this comparison. The
[Linux follow-up](history_archive_relocation.md#concurrent-tasks-under-linux-limits)
also covers low-compression text and two short-history layouts.

```bash
cargo build --locked --bin hubuum-admin --features embedded-migrations
python3 -I -S tests/python/run.py integration rust-tests \
  --admin-binary "$PWD/target/debug/hubuum-admin" -- \
  cargo test -p hubuum --lib --release --locked \
  --features integration-test-support,embedded-migrations \
  archive_worker_memory_and_slow_downloads::case_1_near_limit_repeated \
  -- --ignored --nocapture --test-threads=1
```

The [short history comparison](history_archive_budgets.md) measures the
whole PostgreSQL allocation for two description profiles. It also tests a
shared retry allowance across three reads. The subsequent
[combined read](history_archive_budgets.md#combined-version-dependencies)
uses a durable group and verifies dependency UUIDs before releasing rows.
