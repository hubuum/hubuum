# Offline history segment prototype

The first implementation slice of [#514](https://github.com/hubuum/hubuum/issues/514)
exercises a retained segment format and bounded exact/as-of record lookups. It
lives under `services::history::segments`, with the existing
`benchmark_support::history_segments` import retained for diagnostics. It remains
outside the storage SDK and HTTP API. It does not complete #514 or enable source retirement.

## Format and limits

All versions store uncompressed record frames. `HUBH` plus a one-byte version precedes a
length-prefixed JSON scope: one history family and stable collection UUID.
Length-prefixed JSON records preserve stable resource/version UUIDs, closed
half-open validity intervals, dependency version UUIDs, and payloads. Mixing
scopes, duplicate version UUIDs, and overlapping intervals of one resource fail
staging.

An offset index follows the records. Its four-byte little-endian length and
`HUBI` plus the matching header version terminate the stream. Version 1 stores
JSON entries. Version 2 stores one 64-byte entry per record in physical order.
Version 3 begins its index with the version key width, followed by one
dictionary-free Zstandard frame. The writer takes a prefix of each version
UUID of length 1, 2, 4, 8 or 16 bytes, choosing the smallest width
that distinguishes every version in this segment. All other fields use their
v2 field encodings. Each byte position across the entries forms one column, in
physical record order. Each column starts with its first byte and then stores
the difference from the preceding byte modulo 256, including across wraparound.
The frame contains the columns consecutively.
A shortened key locates one candidate. Exact lookups verify the full
UUID in the decoded record before returning it, including when an absent UUID
shares a key. Catalogs, query pins, and the records themselves retain full
identities. The reader checks the single-segment flag, frame boundary and
declared size before allocating space for the entries. The window and decoded
index are both bounded by that declared size.
[Zstandard frame header](https://www.rfc-editor.org/rfc/rfc8878#section-3.1.1.1)

| Bytes in a v2 entry | Value |
| --- | --- |
| 0–15, 16–31 | Resource and version UUIDs in RFC byte order |
| 32–43, 44–55 | Start and end, each signed 64-bit Unix seconds and unsigned 32-bit subsecond nanoseconds, little-endian |
| 56–59, 60–63 | Unsigned 32-bit frame offset and length including prefix, little-endian |

The reader reconstructs the full index on open. The count comes from the
decoded length divided by the entry width, 64 bytes in v2 and 48 bytes plus
the key width in v3. Readers reject partial entries, duplicate version keys, invalid
intervals and discontinuous record boundaries.
The existing artifact manifest binds every byte,
including the header, framing, index, and footer. The producer uses the existing
bounded channel and independent full read-back verification; it does not
publish the artifact. Catalog owners must fence publication separately.

Readers reconstruct the index from verified blocks, reject unknown versions,
validate contiguous frame coverage, and bind each decoded record to its indexed
identity, interval, and segment scope. They verify every fetched block before
decoding. The caller supplies cumulative physical-read accounting: a repeated
read is charged again, including bytes outside the selected record in a fetched
block. A lookup miss describes only this segment, not complete query coverage.

| Input | Prototype ceiling |
| --- | --- |
| Complete segment, including index and framing | 64 MiB |
| Encoded record, including its four-byte length | 4 MiB |
| Artifact block | 64 KiB by default, 16 KiB for opt-in dependency batches, retained reader ceiling 1 MiB |
| Records per segment | 10,000 |
| Encoded index | 4 MiB for v1, 640,000 bytes for v2, 1 MiB stored and 640,000 bytes decoded for v3 |
| Scope header | 512 bytes |
| Dependency version references per record | 128 distinct, non-self references |

These finite format-reader ceilings are prototype choices. They do not replace
the [lifecycle budgets](lifecycle_budgets.md), including H4's smaller capture
batches, task-level H5 limits, or production admission/accounting. The producer
receives one record at a time; the caller still owns input capture and payload
allocation bounds.

## Published-reference reader foundation

`RetainedHistorySegment::open` accepts the existing trusted catalog
`ArtifactReference`, resolves durable publication, checks its exact immutable
location and manifest digest, and reconstructs the index from verified blocks.
It does not need the producer's in-memory verification proof. Serialized reference
roundtrips exercise exact and half-open as-of reads, including the original
1 MiB and 512 KiB v1 blocks.
Unpublished attempts, changed locations and wrong manifest digests fail closed.

Before external I/O, the reader requires the artifact contract's full 4 MiB
retained manifest envelope to fit the remaining budget. Successful fetches charge
actual manifest bytes; failed fetches charge the full envelope. Every fetched
index/data block also charges the same cumulative budget. History decoding still requires a manifest
within 256 KiB and a segment within 64 MiB. This conservative charge is explicit;
it does not establish P2 acceptance for the complete query pipeline.

The segment reader establishes inclusion within one published segment. The
[gated collection-history service](../history_archive_reads.md) owns catalog
selection, capture, authorization, result lifetime and coverage.

## Reproduction

Run the offline diagnostic with 1–10,000 records:

```bash
cargo run --locked --example history_segments -- 10000
```

The fixture streams 4 KiB JSON payloads into the in-memory artifact store. It
measures exact and as-of reads with the index already loaded, then publishes
the segment in that store and repeats each query from a fresh reader. It
reports encoded sizes and physical bytes fetched. UUIDs vary between runs and
have constant encoded widths.

One unoptimized Rust 1.99.1 diagnostic with 512 KiB write blocks on
2026-10-31 produced:

| Measurement | Bytes |
| --- | --- |
| Complete 10,000-record segment | 46,267,575 |
| Embedded offset index | 2,157,478 |
| Artifact manifest | 3,321 |
| Sample exact/as-of encoded record | 4,407 |
| Exact physical block read, index already loaded | 524,288 |
| As-of physical block read, index already loaded | 524,288 |

The segment includes the index. These counts exclude database/catalog
allocation and index-open traffic; they cannot establish P1/P2 acceptance for
the eventual complete query pipeline.

Later version-1 writes used 512 KiB blocks. Two full blocks then cost 1 MiB, so a small
record crossing a block boundary fits P2's `8 × result bytes + 1 MiB`
exact-read allowance. Larger contiguous frames add less than two blocks of
rounding to their framed size, including the four-byte length prefix. The
`cross_block_reads_fit_p2_budget` regressions check exact/as-of reads where the
prefix or payload crosses a boundary, including block-sized and maximum-sized
frames. Each read receives the smaller of P2's absolute and proportional limits;
full physical blocks are still charged.

The reader retains version 1's independent 1 MiB block ceiling and reads the
original 1 MiB-block segments. The artifact manifest binds the block size. Existing segments can
still exhaust the smaller exact-read allowance at a boundary. They remain
readable with a sufficient explicit budget; changing the write policy does not
waive physical-read accounting or turn exhaustion into a complete empty result.

These checks cover selected-frame traffic with the index already loaded. The
smaller write blocks increase the manifest entry count from 45 to 89 at this
scale. The table includes that cost.

## Cold index and record reads

Opening a published segment reads its manifest, scope header, footer and index.
The header and footer each have a nine-byte framing marker. The reader keeps
the verified blocks containing those markers until it has assembled the index.
This avoids fetching a block again when it also contains scope or index bytes,
including when the footer crosses a block boundary.

For a point lookup during the same open, the reader keeps at most two verified
blocks that overlap the record area. These can contain the end of the header or
the start of the index. The bound is 128 KiB with current writes and 2 MiB at
the retained block ceiling. The lookup checks the expected format and scope,
verifies any additional blocks and validates the complete frame against the
index. An exact lookup still checks the full version UUID. The reader discards
the blocks after this first lookup. Later reads with the loaded index and
fresh opens independently verify and charge the blocks they fetch.

On 2026-11-27 the 10,000-record fixture above produced these physical byte
counts for the same 4,407-byte result and 512 KiB write blocks.

| Operation | Before block reuse | With block reuse |
| --- | ---: | ---: |
| Open the published index, including its manifest | 3,409,511 | 2,754,992 |
| Open and read the exact record | 3,933,799 | 3,279,280 |
| Read the exact record with the index loaded | 524,288 | 524,288 |

A separate cold as-of lookup also fetched 3,279,280 bytes. The applicable P2
limits for this result are 1,083,832 bytes for exact and 2,167,664 bytes for
as-of. Both cold reads exceed those limits. The embedded index alone occupies
2,157,478 bytes. These measurements include the fetched manifest, framing,
index and selected data blocks. Database catalog traffic and dependency reads
remain outside this fixture.

## Compact index measurements

On the same 10,000-record fixture, a fresh version-2 reader returned the
same 4,407-byte record for exact and as-of lookups. Each lookup used a new
manifest and index. Both versions verified the full index.

| Bytes | v1, 512 KiB blocks | v2, 64 KiB blocks |
| --- | ---: | ---: |
| Complete segment | 46,267,575 | 44,750,097 |
| Embedded index | 2,157,478 | 640,000 |
| Manifest | 3,321 | 24,705 |
| Cold open including manifest | 2,754,992 | 734,610 |
| Cold exact lookup | 3,279,280 | 800,146 |
| Cold as-of lookup | 3,279,280 | 800,146 |
| Record lookup with loaded index | 524,288 | 65,536 |

The smaller blocks increased manifest traffic by 21,384 bytes. The complete
cold lookup saved 2,479,134 bytes (75.6%). This leaves 283,686 bytes of the
exact-read allowance and 1,367,518 bytes of the as-of allowance for other
work on this fixture. Storage round trips, database catalog traffic,
dependency resolution and worker memory need separate measurement.

Catalog producers obtain the verified format from `HistorySegment::format_version`.
Upgrade archive readers and recovery binaries before publishing version-3
segments. Both earlier formats can stay in place.

## PostgreSQL catalog, index and manifest size

The catalog, embedded index and artifact manifests exceeded the P1 allowance at
both sizes in this collection-history fixture. The calculation pairs each
PostgreSQL descriptor with the exact version-2 segment it references. On
2026-11-27, five fresh paired runs after one warm-up produced identical byte
counts on PostgreSQL 18.7 with default TOAST compression. Each table entry is
the value observed in all five samples, including the median and p95.

| Physical or encoded bytes | 10,000 versions | 100,000 versions |
| --- | ---: | ---: |
| Framed records | 15,715,400 | 157,350,300 |
| PostgreSQL catalog table including TOAST | 1,712,128 | 16,711,680 |
| PostgreSQL catalog indexes | 16,384 | 57,344 |
| Embedded segment indexes | 640,000 | 6,400,000 |
| Artifact manifests | 22,500 | 225,000 |
| Metadata lower bound | 2,391,012 | 23,394,024 |
| P1 allowance (5% of framed record bytes plus 1 MiB) | 1,834,346 | 8,916,091 |

Even counting the entire segment in the denominator gives allowances of only
1,866,851 and 9,241,141 bytes. At 100,000 versions the native PostgreSQL table
and indexes alone exceed either allowance. The embedded index also repeats the
version and interval already in the catalog.

Each resource has 100 closed versions and one independently verified, published
segment. Each small collection description contains 256 bytes. Every hundredth
contains 64 KiB. Resource and version UUIDs are freshly generated. The
diagnostic copies the migrated catalog definition and indexes into a temporary
PostgreSQL table, inserts the production JSONB representation, and runs
`ANALYZE` before measuring the table, TOAST, and indexes. Segment and manifest
counts come from the same publications in the memory artifact store.

Run against a disposable, migrated PostgreSQL database with
`HUBUUM_DATABASE_URL` set. Split-role deployments also need the migration
connection and owner settings used by the repository test runner.

```bash
cargo test --locked -p hubuum --features integration-test-support,embedded-migrations \
  --lib postgres_archive_catalog_allocation -- --ignored --nocapture --test-threads=1
```

The original v2 measurements above count encoded manifests and exclude other
provider allocations. The current diagnostic also copies the migrated
PostgreSQL destination, attempt and chunk tables into the temporary schema.
It inserts the published manifests and the verified bytes of each block.
The current diagnostic includes the table, TOAST and index allocation for
the primary description observations in both online metadata totals. It
populates the same physical layout from the fixture's source descriptions.
The 256-byte and 64 KiB descriptions in this workload keep that table empty,
so its fixed allocation still contributes to P1.

It counts the physical destination and attempt relations, including manifests
and indexes. For the chunk relation it subtracts the physical content column
sizes from the full table, TOAST and index allocation. The difference includes
tuple overhead and unused page space. The embedded index is counted
separately at its encoded size. Each manifest is counted once. The sum of
logical chunk lengths must equal the published segments' lengths.

The diagnostic compares the current JSONB catalog with a candidate binary
encoding in a separate temporary table. It verifies that each candidate
decodes to the complete original catalog, including all version identities
and content digests. These tables model a fresh set of published rows. Live
update bloat, query captures, dependent history families and the class-skewed
`archive-exact-v1` deployment still require measurement.

## Compressed index and packed catalog measurements

At commit `bb069f25`, a fresh v3 open of the 10,000-record single-segment
fixture read 295,444 bytes, including a 24,489-byte manifest. The segment
occupied 44,311,147 bytes including a 201,050-byte index. Both cold exact and
cold as-of reads returned the 4,407-byte record after reading 360,980 bytes
in total. The v2 result was 800,146 bytes. These are segment reads; the
application also reads the catalog and validates the capture.

On PostgreSQL 18.7, five paired runs after one warm-up used new resource,
version and artifact UUIDs in the collection fixture. Each entry below is the
median and nearest-rank p95 in bytes. Total metadata includes the measured
catalog, embedded index and PostgreSQL artifact overhead described above.

| Allocation (median / p95) | 10,000 versions | 100,000 versions |
| --- | ---: | ---: |
| JSONB catalog | 1,728,512 / 1,728,512 | 16,769,024 / 16,769,024 |
| Candidate packed catalog | 679,936 / 679,936 | 6,422,528 / 6,422,528 |
| Embedded v3 index | 37,486 / 38,261 | 367,296 / 367,591 |
| PostgreSQL artifacts including manifests | 409,773 / 410,711 | 2,011,525 / 2,029,084 |
| Total with JSONB catalog | 2,175,771 / 2,176,029 | 19,147,646 / 19,164,412 |
| Total with packed catalog | 1,127,195 / 1,127,453 | 8,801,150 / 8,817,916 |
| P1 allowance | 1,834,346 | 8,916,091 |

| Packed total, bytes | Run 1 | Run 2 | Run 3 | Run 4 | Run 5 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 10,000 versions | 1,127,114 | 1,127,195 | 1,127,453 | 1,127,352 | 1,127,066 |
| 100,000 versions | 8,784,622 | 8,817,916 | 8,801,644 | 8,801,150 | 8,792,946 |

At 100,000 versions, 98,175 bytes remained in the largest sample. Additional
online state or a different resource distribution can consume this margin.
All five JSONB totals exceeded the allowance at both sizes. Packed catalog
storage in this diagnostic is experimental.

## PostgreSQL traffic for a complete collection lookup

The collection archive service exceeded P2 for a 3 MiB description on PostgreSQL
18.7. Exact lookup received 31,729,712 bytes at p95 against a 5,243,437-byte
allowance. As-of lookup received 31,729,608 bytes against its 7,340,589-byte
allowance. Both modes returned the original row with complete coverage.

The fixture published 100 closed revisions of one collection into one v3 segment
and one packed catalog. It used 98 descriptions of 256 bytes, one of 64 KiB and
one of 3 MiB. The primary rows stayed present. A collection reader with a native
group grant requested each selected revision by version and by its original
interval start. Each lookup created a fresh capture, executed the retained read
and accessed the result under current authorization. Fixture setup and cleanup
ran outside the measurement.

A loopback relay counted bytes between the application's runtime-role connection
pool and PostgreSQL. Reply traffic includes catalog selection, capture,
permission and fence checks, artifact verification and final access. The
provider read counter measures the artifact I/O included in this path. The
diagnostic also emits
client-to-database bytes separately. PostgreSQL page reads, process RSS and
public HTTP serialization require separate measurements.

Five fresh databases after one warm-up produced the following results. P95 is the
largest of the five observations. The allowance uses the encoded result payload
and the smaller of P2's two limits.

| Description size | Lookup | Payload bytes | Median reply bytes | P95 reply bytes | P2 allowance |
| --- | --- | ---: | ---: | ---: | ---: |
| 256 B | Exact | 811 | 263,221 | 263,335 | 1,055,064 |
| 256 B | As-of | 811 | 261,483 | 261,577 | 2,110,128 |
| 64 KiB | Exact | 66,093 | 915,256 | 915,346 | 1,577,320 |
| 64 KiB | As-of | 66,093 | 915,129 | 915,218 | 3,154,640 |
| 3 MiB | Exact | 3,146,285 | 31,729,536 | 31,729,712 | 5,243,437 |
| 3 MiB | As-of | 3,146,285 | 31,729,451 | 31,729,608 | 7,340,589 |

For the 3 MiB exact case, median replies were 6,322,406 bytes during capture,
19,102,244 during execution and 6,304,882 during access. The artifact reader
charged 3,309,631 bytes. The service loads the persisted capture, including its
hot payload, on both sides of authorization and again for the read reservation.
Current permission, original runtime ownership, deletion and expiry checks must
continue to hold as this repeated payload transfer is reduced. P2 qualification
remains open for large results and the named deployment workload.

Run the diagnostic with the normal split-role test fixture and a local
PostgreSQL endpoint. Each of the six observations checks the returned row
against its original captured value.

```bash
source .env
./run_tests.sh --lib postgres_archive_service_wire_traffic -- --ignored --nocapture
```

### Rechecking a retained primary through a compact pin

Commit `4fee7bb3` ran the same six lookups with a verified primary pin. One
warm-up and five measurements each used a fresh PostgreSQL database. All 36
lookups returned the original closed row with complete coverage.

| Description size | Lookup | Median reply bytes | P95 reply bytes | P2 allowance |
| --- | --- | --- | --- | --- |
| 256 B | Exact | 258,623 | 259,009 | 1,055,064 |
| 256 B | As-of | 256,902 | 257,218 | 2,110,128 |
| 64 KiB | Exact | 388,466 | 388,780 | 1,577,320 |
| 64 KiB | As-of | 388,378 | 388,683 | 3,154,640 |
| 3 MiB | Exact | 6,561,083 | 6,561,667 | 5,243,437 |
| 3 MiB | As-of | 6,561,036 | 6,561,515 | 7,340,589 |

Median replies for the 3 MiB exact lookup were 3,176,318 bytes during capture,
3,371,986 during execution and 12,792 during authorized result access. The
artifact read accounted for 3,309,615 bytes. The as-of lookup now fits its
wire allowance. The exact lookup still exceeds its allowance because admission
retrieves the closed primary's description and execution reads it again from
the verified artifact. These measurements exclude PostgreSQL storage I/O.

### Verifying a large primary inside PostgreSQL

With commit `a8b59892`, the database returned the digest and encoded length
of the 3 MiB primary description during admission. The service verified the
archived payload during execution. One warm-up and five measured runs used a
fresh database each. All 36 exact and as-of lookups returned the original
closed revision with complete coverage. The table gives PostgreSQL reply bytes
for the complete lookup. With five measurements, nearest-rank p95 is the maximum.

| Description size | Lookup | Median reply bytes | P95 reply bytes | P2 allowance |
| --- | --- | --- | --- | --- |
| 256 B | Exact | 258,960 | 259,009 | 1,055,064 |
| 256 B | As-of | 257,210 | 257,259 | 2,110,128 |
| 64 KiB | Exact | 388,774 | 388,835 | 1,577,320 |
| 64 KiB | As-of | 388,680 | 388,700 | 3,154,640 |
| 3 MiB | Exact | 3,417,182 | 3,417,261 | 5,243,437 |
| 3 MiB | As-of | 3,417,055 | 3,417,167 | 7,340,589 |

Median replies for the 3 MiB exact lookup were 31,115 bytes during admission,
3,372,945 during execution and 13,154 during final authorized access. The
verified artifact reader charged 3,309,629 bytes within that traffic. Both
lookups now fit their wire allowances. PostgreSQL still reads the retained
description to compute its digest.

### Database pages used to check the 3 MiB primary

The production admission statement ran separately on PostgreSQL 18.7 with
2 vCPUs and 2 GiB of memory. Each collection had 98 small updates followed by
a 3 MiB description and a closing update. One description repeated `x`. The
other concatenated the hexadecimal MD5 strings of integers 1 through 98,304.
PostgreSQL stored those descriptions in 36,015 and 3,145,728 bytes respectively.

Before each of five executions per shape and lookup, the fixture evicted only
the disposable collections' live and history tables, their indexes and their
TOAST relations from PostgreSQL shared buffers. All reported evictions
completed. Each execution used the original version, resource and start time
with the SQL in `crates/hubuum-storage-postgres/src/backend/history_archive/hot.sql`.
The top-level execution counters from `EXPLAIN (ANALYZE, BUFFERS)` include
index and TOAST access. Read counts were identical across the five runs.
[PostgreSQL buffer counters](https://www.postgresql.org/docs/18/sql-explain.html)
and [relation eviction](https://www.postgresql.org/docs/18/pgbuffercache.html).

| Description | Lookup | 8 KiB shared blocks read | Median shared-buffer hits | Median execution time |
| --- | --- | --- | --- | --- |
| Repeated | Exact | 11 | 38 | 13.78 ms |
| Repeated | As-of | 29 | 38 | 12.92 ms |
| Low compression | Exact | 406 | 432 | 13.35 ms |
| Low compression | As-of | 443 | 432 | 13.41 ms |

Exact admission of the low-compression description read 3,325,952 bytes into
shared buffers. The operating system could serve those reads from its own cache.
Temporary block reads and writes were zero. The next measurement includes the
rest of the authorized lookup.

### Measuring the complete service lookup

The ignored `postgres_archive_service_cold_page_traffic` diagnostic runs the
same six authorized service lookups as the wire diagnostic. Two additional
lookups read a 3 MiB description made from the MD5 sequence used in the
single-statement measurement above. All four shapes belong to the same
100-revision collection. Before each lookup the diagnostic evicts the
disposable archive database's application and control tables, their indexes,
and their TOAST data and indexes. It then measures
PostgreSQL shared-buffer hits and reads, temporary block traffic and wire bytes
from admission through final authorized access.

Use a dedicated PostgreSQL 18 instance with `pg_stat_statements` in
`shared_preload_libraries`. Enable `pg_stat_statements.track_planning` to
include planning work and make the PostgreSQL contrib extensions available.
After the split-role migrations finish, the diagnostic installs
`pg_stat_statements` and `pg_buffercache` in the isolated archive database using
the test runner's administrative login.

Point the repository test environment at that instance and run the split-role
fixture.

```bash
source .env
./run_tests.sh --lib postgres_archive_service_cold_page_traffic -- --ignored --nocapture
```

`ARCHIVE_SERVICE_PAGES` reports top-level statement counter deltas for the
runtime login in the archive fixture database. The observer uses the runner's
administrative login. A skipped eviction, statement-counter reset or eviction
of a statement entry invalidates the sample. Each PostgreSQL shared-buffer
read may be served from the operating system's file cache. The accompanying
`ARCHIVE_SERVICE_WIRE` output records protocol traffic and the charged
artifact bytes. [PostgreSQL statement counters](https://www.postgresql.org/docs/18/pgstatstatements.html)

On PostgreSQL 18.7 with two CPUs and 2 GiB of memory, one warm-up and five
fresh split-role fixtures each returned the expected revision for all eight lookups. The table
gives the nearest-rank p95 across the five measured fixtures. Each allowance
uses the serialized result size. The last column counts fixtures in which
PostgreSQL shared-buffer read bytes exceeded that allowance.

| Description | Lookup | Shared read bytes p95 | PostgreSQL reply bytes p95 | P2 allowance (bytes) | Reads over allowance |
| --- | --- | ---: | ---: | ---: | ---: |
| 256 B | Exact | 794,624 | 260,835 | 1,055,064 | 0/5 |
| 256 B | As-of | 753,664 | 259,053 | 2,110,128 | 0/5 |
| 64 KiB | Exact | 819,200 | 390,600 | 1,577,320 | 0/5 |
| 64 KiB | As-of | 966,656 | 390,465 | 3,154,640 | 0/5 |
| 3 MiB repeated | Exact | 851,968 | 3,418,797 | 5,243,437 | 0/5 |
| 3 MiB repeated | As-of | 999,424 | 3,418,685 | 7,340,589 | 0/5 |
| 3 MiB low compression | Exact | 7,323,648 | 3,436,304 | 5,243,436 | 5/5 |
| 3 MiB low compression | As-of | 7,495,680 | 3,436,168 | 7,340,588 | 5/5 |

For the low-compression description, p95 exact reads exceeded the P2 allowance
by 2,080,212 bytes and as-of reads exceeded it by 155,092 bytes. PostgreSQL
reply traffic stayed within both allowances. The runtime executed 421 to 757
top-level statements per lookup. All 40 measured lookups recorded zero
temporary blocks read or written.

### Large description observations in PostgreSQL

At `974928f9`, PostgreSQL served the stored digest and JSON-encoded length
for eligible primary descriptions. The reader still verified the archived
payload before delivery. On the same two-CPU, 2 GiB PostgreSQL 18.7 profile,
one warm-up and five fresh split-role databases each returned the expected
revision in all eight complete lookups. All 40 measured lookups met their
shared-buffer read and PostgreSQL reply allowances.

| Low-compression 3 MiB lookup | Earlier read p95 (bytes) | Read p95 with observations (bytes) | Reply p95 (bytes) | P2 allowance (bytes) |
| --- | ---: | ---: | ---: | ---: |
| Exact | 7,323,648 | 4,071,424 | 3,436,400 | 5,243,436 |
| As-of | 7,495,680 | 4,227,072 | 3,436,282 | 7,340,588 |

The separate allocation diagnostic measured the packed catalog, the embedded
segment index, the PostgreSQL artifact metadata and the new description table
and indexes. The five measured fixtures follow one warm-up. P1 uses the framed
record size as its denominator.

| Versions | Packed online metadata median | Packed online metadata p95 | P1 allowance (bytes) | Description table and indexes | Runs over allowance |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 10,000 | 1,143,544 | 1,143,845 | 1,834,346 | 16,384 | 0/5 |
| 100,000 | 8,809,208 | 8,818,669 | 8,916,091 | 16,384 | 0/5 |

The 100,000-version workload left 97,422 bytes of headroom at p95. Its sparse
description table occupied 16,384 bytes including indexes. To measure how that
cost changes when more descriptions qualify, a separate PostgreSQL 18.7 fixture
inserted one digest and encoded length under distinct history IDs into a
temporary copy of the table and indexes. After `ANALYZE`,
`pg_total_relation_size` returned 1,048,576 bytes for 10,000 observations and
9,953,280 bytes for 100,000. These figures cover the description table and its
indexes alone.

## Remaining acceptance

Project #3 tracks the remaining #514 work on `project/workload-lifecycle`.
The collection fixtures above cover packed metadata allocation and complete
exact and as-of reads. The deployment qualification still needs worker RSS
under concurrent load, catalog and read costs for other supported history
families and their dependencies, and deployed rewrite costs including PostgreSQL and WAL.
Primary-copy retirement also requires fenced publication and recovery evidence.
See the [lifecycle budgets](lifecycle_budgets.md) for the workload and pass rules.

## Local mixed-segment rewrite

Run the full 10,000- and 100,000-version diagnostic with the command below.

```bash
cargo test --lib one_percent_subset_rewrite_traffic --locked -- --ignored --nocapture --test-threads=1
```

The fixture distributes 10,000 objects over 128 classes and 32 collections.
Eight classes own 60% of objects. Each object has one version in the smaller
run and ten in the larger run. Ordinary payloads contain 256 bytes of filler
and every hundredth object contains 64 KiB. Each collection is segmented at
the 10,000-frame limit. The selected offset rotates in each group of 100
versions. Every touched segment produces a separate traffic record.

After a warm-up, five fresh runs generated new UUIDs and independently
verified the same logical workload. All traffic quantities are bytes.

| Versions | Touched segments | Selected | Source open, median | Source scan, median | Destination written, median | Destination verification, median | Largest segment, p95 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10,000 | 32 of 32 | 100 | 2,861,033 | 12,712,710 | 12,694,361 | 15,481,230 | 4,623,784 |
| 100,000 | 36 of 36 | 1,000 | 4,342,760 | 126,435,512 | 125,691,484 | 129,739,600 | 45,516,363 |

| Run | 10k source plus destination | 10k maximum segment | 100k source plus destination | 100k maximum segment |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 28,271,256 | 4,622,985 | 256,469,747 | 45,516,363 |
| 2 | 28,266,506 | 4,623,784 | 256,469,750 | 45,516,362 |
| 3 | 28,268,086 | 4,622,985 | 256,469,774 | 45,516,363 |
| 4 | 28,268,634 | 4,623,513 | 256,469,750 | 45,516,363 |
| 5 | 28,268,098 | 4,622,985 | 256,469,781 | 45,516,363 |
| Median | 28,268,098 | 4,622,985 | 256,469,750 | 45,516,363 |
| p95 | 28,271,256 | 4,623,784 | 256,469,781 | 45,516,363 |

With five runs, nearest-rank p95 is the largest observation. Source open
includes the published manifest and verified framing/index blocks. Source scan
charges each intersecting record block at its actual physical length.
Destination writes include the sealed manifest. Verification reads back the
manifest and every destination block and reopens its index. Each segment stayed
below the P8 ceiling of 134,217,728 bytes for source open, source scan and
destination writes combined. Subsequent independent lookups compared every
complete surviving record and checked that each selected UUID was absent.

The fixture uses the memory artifact adapter and excludes database/WAL,
provider retries, process RSS, publication, superseded-copy cleanup and restore.
The named deployment still needs those measurements. A staged replacement alone
supplies no authority to switch catalogs or erase a source.

The rewrite entry point takes an admitted output receipt. Its intent binds the
exact source manifest digest and sorted resource/version pairs to the new
attempt. A caller can retain that intent before writing and reconcile the same
attempt after a restart. The provider checks its owner when staging, sealing
and fencing the replacement. A different selection cannot use the receipt.
If the worker loses a seal or publication reply, it can reopen the provider and
resolve the retained intent. Recovery reads back the sealed manifest and blocks,
checks each surviving interval against the replacement index and reconstructs
the expected stream digest from the source frames and the retained header and
index. This also checks payloads and dependencies when the logical identities
match. The worker rereads the provider phase under the same owner before
returning the verified output and any existing publication reference. A fenced
attempt yields a conflict. Recovery reports the extra destination reads in its
verification byte count. The five measurements above cover fresh writes.
Only the owner responsible for settlement can fence an abandoned attempt,
so a failed writer cannot invalidate a concurrent successful write.
Fencing prevents subsequent publication. Physical cleanup requires separate evidence.

For a batch spanning several segments, the coordinator supplies the exact batch
of up to 1,000 resource/version pairs and identifies the members expected in
each source. Before staging any replacement, the coordinator totals the selected
frame lengths from the published indexes. All touched sources share a limit of
1,000 physical frames and 16 MiB. Each copy of a selected resource version in
a distinct published segment counts against both limits. A missing member,
a repeated source, or a repeated assignment within one source rejects the
batch. Each admitted projection binds its source manifest digest. The
subsequent frame scan checks the full resource and version identities.

A rewrite scans the surviving frames for dependencies on any
selected version, including versions in another segment. A selected frame
encountered outside its expected membership also blocks the rewrite. The same
bounded scan can check a retained segment that the coordinator expects to leave
intact. The caller must cover the complete inventory and fence its generation
before catalog handoff or deletion.

Multi-segment output intents bind the full sorted membership, the source
projection and the source manifest. Reordering an equivalent batch permits
recovery. Changing another target or its assignment to this source requires a
new intent. Existing single-segment attempts keep their original commitment.

### Registered filesystem rewrite measurements

The same 1% selection ran against a registered Unix filesystem after one warm-up.
Each of five independent runs published the replacements, reopened the destination,
compared every surviving record, and confirmed that every selected version was absent.
The local host ran other qualification work concurrently. The table reports bytes
requested from the artifact provider. OS disk-sector traffic, PostgreSQL/WAL
and interruption recovery require separate measurements.

```bash
cargo test --lib filesystem_subset_rewrite_traffic --locked -- --ignored --nocapture --test-threads=1
```

| Versions | Touched | Removed | Source open, median | Source scan, median | Destination written, median | Destination verification, median | Maximum per segment, p95 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10,000 | 32 | 100 | 2,861,036 | 12,712,713 | 12,694,341 | 15,481,190 | 4,623,784 |
| 100,000 | 36 | 1,000 | 4,342,760 | 126,435,512 | 125,691,483 | 129,739,598 | 45,516,363 |

| Run | 10k source plus writes | 10k maximum segment | 100k source plus writes | 100k maximum segment |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 28,268,070 | 4,622,985 | 256,469,769 | 45,516,363 |
| 2 | 28,268,084 | 4,622,985 | 256,469,734 | 45,516,363 |
| 3 | 28,268,893 | 4,623,784 | 256,469,748 | 45,516,363 |
| 4 | 28,269,656 | 4,622,985 | 256,543,316 | 45,516,362 |
| 5 | 28,267,311 | 4,622,985 | 256,469,750 | 45,516,363 |

The maximum per-segment column uses source open, source scan and destination
writes. Each touched segment stayed within the P8 allowance of 134,217,728 bytes
in all five runs. Destination verification reads are reported separately.

On 6 December 2026 the same test ran on macOS arm64 at `a17b7196`.
Each profile used one warm-up and five fresh processes, each running one test.
The process built the fixture, rewrote the selected 1% and verified every
survivor on the registered filesystem. The table gives peak resident memory in
bytes. Kernel high-water values include the process baseline and fixture setup.

| Versions | Kernel peak, runs 1–5 | Median | p95 | Largest sampled peak |
| ---: | --- | ---: | ---: | ---: |
| 10,000 | 58,490,880, 57,868,288, 56,770,560, 58,507,264, 58,621,952 | 58,490,880 | 58,621,952 | 58,621,952 |
| 100,000 | 276,545,536, 267,436,032, 257,359,872, 239,337,472, 269,418,496 | 267,436,032 | 276,545,536 | 276,545,536 |

The observer sampled `ps -o rss=` at a nominal 20 ms interval and collected
the child kernel high-water mark with `wait4`. The longest interval between
samples was 184.2 ms across the ten measured runs. Other builds ran on the host.
The measured test executable had SHA-256
`ec4aa3593f6101f67ebd10ac2a57cea79e325ad668c3dfbc95e3c219aef7c667`.
Production worker H1 qualification still requires maximum-size rows and concurrent
work under the 512 MiB Linux profile.

### Segment-local timeline reads

The segment diagnostic opens the published manifest and looks up the selected
resource over a half-open time window. The reader locates intersecting intervals
in chronological order. Each accepted frame must match the authenticated index
and pass block verification. Adjacent records share the last verified block.
The reader charges every intersecting candidate before applying a predicate.
Repeated reads use the caller's remaining physical-byte and candidate allowances.
The retained-frame allowance includes the length prefixes of matching records.

The optional second argument sets the number of adjacent closed versions of
the sample resource. The diagnostic checks their complete ordered version list
and compares the middle record with both the exact and as-of reads.

```sh
cargo run --locked --example history_segments -- 10000 1000
```

One local run per window size against a published 10,000-record format-3
in-memory segment produced the following byte counts. Cold reads include the
manifest, index and verified data blocks. Each retained frame includes its
four-byte length prefix.

| Versions in window | Candidates examined | Retained frame bytes | Cold timeline read bytes |
| ---: | ---: | ---: | ---: |
| 1 | 1 | 4,411 | 360,980 |
| 100 | 100 | 441,100 | 754,047 |
| 1,000 | 1,000 | 4,411,000 | 4,801,743 |

These counters measure one published segment. A task spanning hot and archived
history still needs a durable capture, catalog membership, dependency coverage,
authorization and a limit on the final encoded result.

### Reading the selected catalog locations

A catalog window covers one resource and at most 1,000 closed versions. The
reader groups them by their original publication, opens each file once, and
verifies the selected frames in physical offset order. It returns matching
versions chronologically. The same cumulative allowances cover all locations
and any repeated reads. The reader retains the original dependency identities
even for excluded frames. An unavailable original publication, an overlapping
interval, corrupt data or exhausted allowance stops the read.

The diagnostic used one primary PostgreSQL segment holding 100 real collection
versions, including 64 KiB and 3 MiB descriptions. It moved 50 alternating
versions to one registered filesystem segment. Both predicates examined every
original assignment at generation 2. Each run checked the complete version
sequence and compared it with a predicate that excluded every row.

| PostgreSQL 18.7 run | Canonical catalog bytes | Verified artifact bytes, either predicate | Retained bytes, all rows | Retained bytes, no rows |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 73,068 | 3,686,078 | 3,324,146 | 0 |
| 2 | 72,791 | 3,686,184 | 3,324,146 | 0 |
| 3 | 73,092 | 3,686,110 | 3,324,146 | 0 |
| 4 | 73,120 | 3,686,540 | 3,324,146 | 0 |
| 5 | 73,055 | 3,686,160 | 3,324,146 | 0 |

Five fresh databases and filesystem roots followed one warm-up. Median verified
traffic was 3,686,160 bytes and nearest-rank p95 was 3,686,540 bytes. The catalog
column measures its JSON encoding. Artifact traffic includes verified manifests,
indexes and data blocks. Physical database pages, dependency resolution, hot
coverage and final result encoding have separate costs.

```bash
source .env && ./run_tests.sh postgres_catalog_timeline_read_traffic -- --ignored --nocapture --test-threads=1
```

## Project 3 repeat measurements on 17 December 2026

The [five runs and all touched segments](history_archive_lifecycle.json)
come from `c07eed8c` on macOS arm64 with Docker Desktop PostgreSQL 18.7.
One warm-up preceded five fresh processes per diagnostic. The commands above
cover `postgres_archive_catalog_allocation`, both `subset_rewrite_traffic`
tests, and `history_segments` with 10,000 records and either one or 1,000
timeline candidates. The host also ran other tests. The numbers below count
bytes. With five observations, nearest-rank p95 equals the maximum.

| Versions | Packed metadata median | Packed metadata p95 | P1 allowance | Headroom at p95 |
| ---: | ---: | ---: | ---: | ---: |
| 10,000 | 1,143,821 | 1,144,108 | 1,834,346 | 690,238 |
| 100,000 | 8,818,887 | 8,826,323 | 8,916,091 | 89,768 |

P1 here includes the packed online catalog, embedded indexes and PostgreSQL
artifact metadata. The denominator uses framed records. At 100,000 collection
versions the remaining margin is only about 1% of the allowance.

For a 4,407-byte result, cold exact and as-of lookups each consumed 360,980
bytes in every single-candidate run. Both fit the smaller applicable P2
allowances of 1,083,832 and 2,167,664 bytes respectively. With 1,000 timeline
candidates the lookup maximum was 345,298 bytes and the full timeline read
reached 4,801,746 bytes. These isolated segment costs exclude service work
such as resolving external dependencies and checking authorization.

| Store | Versions | Touched per run | Median total source and writes | Largest touched segment | Median verification |
| --- | ---: | ---: | ---: | ---: | ---: |
| Memory | 10,000 | 32 | 28,268,881 | 4,623,784 | 15,481,728 |
| Filesystem | 10,000 | 32 | 28,269,661 | 4,622,985 | 15,482,208 |
| Memory | 100,000 | 36 | 256,469,750 | 45,516,363 | 129,739,580 |
| Filesystem | 100,000 | 36 | 256,469,759 | 45,516,363 | 129,739,588 |

Each run removed 1% of versions. All 680 segment observations fit the
134,217,728-byte P8 ceiling with destination verification tracked separately.
These diagnostics leave the named deployment, broader history families and
end-to-end read budgets open. They grant no permission to retire a primary copy.

## Cold reads with dependencies

The offline [#514](https://github.com/hubuum/hubuum/issues/514) diagnostic
originally published four format-3 segments in the memory artifact store. One collection
has 10,000 records per family. Each synthetic JSON payload contains 256 bytes
of filler, or 64 KiB for every hundredth record. The selected relation points
to two objects, one of each size. Both reference the same class version, which
pins a schema version that ended when the selected objects became valid.
Looking up that schema at the object's start time would return its successor.

Each exact or as-of lookup starts with fresh readers. The diagnostic follows
the version UUIDs from the returned records, verifies each distinct dependency
once and compares each complete record with its original. The relation reads
five records across four segments in the original layout. Both endpoints share one open object index.
The same 64 MiB read budget covers every manifest, index and verified block.
The diagnostic compares actual traffic with both [P2 limits](lifecycle_budgets.md#performance-targets)
using only the selected root's JSON payload as the result. Extra dependency
bytes increase the read cost without increasing the allowance.

Run once to warm up, then repeat five times in fresh processes.

```bash
cargo test --locked --lib archive_dependency_read_traffic -- --ignored --nocapture --test-threads=1
```

The test emits one `ARCHIVE_DEPENDENCY_READ` record per lookup. Check
`within_allowance` for each result. A successful test means the fixture read
and verified all expected records. Total traffic is the sum of `root_bytes`
and `dependency_bytes`. The separate `open_bytes` count is the portion of
that total spent opening the segments.

On 19 December 2026, one warm-up and five fresh runs used Rust 1.99.1 on
macOS arm64 with the debug test binary. Each run generated new UUIDs and
verified all six lookups. For each row, exact and as-of reads used the same
number of bytes in each of the five runs. The byte counts below therefore
give every sample, the median and the nearest-rank p95.

| Root | Payload bytes | Root read | Dependencies | Total read | Segment opens (included) | Exact allowance | As-of allowance |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Object | 267 | 387,286 | 758,974 | 1,146,260 | 949,652 | 1,050,712 | 2,101,424 |
| Object | 65,547 | 452,822 | 758,974 | 1,211,796 | 949,652 | 1,572,952 | 3,145,904 |
| Object relation | 267 | 346,076 | 1,277,332 | 1,623,408 | 1,230,192 | 1,050,712 | 2,101,424 |

**P2 remains open.** The small object exceeded the exact allowance by 95,548
bytes and the relation exceeded it by 572,696 bytes in every run. Opening
the four relation segments alone exceeded the exact allowance by 179,480
bytes, excluding the selected frame reads. Reducing only the frame reads
cannot close that gap. All 15 as-of reads and the five large-object exact
reads fit their segment traffic allowances.

These counts exclude catalog resolution, authorization, database traffic,
worker memory and retries. The [collection archive service](../history_archive_reads.md)
still treats descriptors with dependencies as incomplete. This fixture uses
synthetic pins and measures segment I/O only.

### Reusing the blocks shared by the index and the first record lookup

On 20 December 2026 the same diagnostic ran on macOS arm64 with Rust 1.99.1
in the debug test profile. A warm-up and five fresh processes reproduced the
earlier table before the change. After the change, a warm-up and five fresh
processes verified all six lookups each. Exact and as-of reads used the same
number of bytes in every measured run. The table gives both median and p95
bytes for each result.

| Root | Payload bytes | Root read | Dependencies | Total read | Bytes saved |
| --- | ---: | ---: | ---: | ---: | ---: |
| Object | 267 | 387,286 | 758,974 | 1,146,260 | 0 |
| Object | 65,547 | 387,286 | 758,974 | 1,146,260 | 65,536 |
| Object relation | 267 | 346,076 | 1,211,796 | 1,557,872 | 65,536 |

The large object ends in the block where its segment index starts. The
relation visits that endpoint first, so both lookups save one 64 KiB fetch.
The small object sits in the middle of its segment and shares no blocks
with the header or index. Open traffic remained 949,652 bytes for either
object and 1,230,192 bytes for the relation. The writer, stored index and
manifest layout are unchanged.

**P2 remains open.** The small object exceeded its exact allowance by
95,548 bytes and the relation by 507,160 bytes. The large object's exact
read and all three as-of reads still fit their segment traffic allowances.
The relation's four opens alone remain 179,480 bytes over the exact limit.

### Smaller dependency segments

On 30 December 2026 the original reader reproduced the 20 December table in
five fresh processes. A second series kept the same 40,000 records within
each comparison and varied both segment size and block size. Each layout
used the same v3 reader. The 1,000-row layouts put the two object endpoints
in different segments. The relation now opens five artifacts, resolving
each full version pin to its published reference before reusing a reader.

The original positions (zero-based rows 5,000 and 9,999) favor the smaller
segments because the header and index reads can also fetch the selected
frames. The interior case moves the pins to rows 5,500 and 8,499. Each
placement uses its own fresh graph. The earlier command now emits 48
`ARCHIVE_DEPENDENCY_READ` and eight `ARCHIVE_DEPENDENCY_STORAGE` records
per process. The 64 KiB and 32 KiB controls may exceed the allowance. The
16 KiB case asserts it for every lookup.

After one warm-up, five fresh debug test processes on macOS arm64 with
Rust 1.99.1 verified 240 cold lookups. Each row gives bytes per lookup,
identical for exact and as-of and across all five processes. Opens are
already included in the relation total.

| Rows per segment | Block KiB | Positions | Small object | Large object | Relation | Relation opens |
| ---: | ---: | --- | ---: | ---: | ---: | ---: |
| 10,000 | 64 | Original | 1,146,260 | 1,146,260 | 1,557,872 | 1,230,192 |
| 1,000 | 64 | Original | 397,535 | 463,074 | 733,860 | 668,324 |
| 1,000 | 32 | Original | 202,979 | 268,518 | 409,600 | 344,064 |
| 1,000 | 16 | Original | 141,547 | 207,086 | 301,752 | 236,216 |
| 10,000 | 64 | Interior | 1,146,251 | 1,211,787 | 1,623,438 | 1,230,222 |
| 1,000 | 64 | Interior | 594,192 | 659,728 | 1,061,623 | 668,407 |
| 1,000 | 32 | Interior | 301,332 | 366,868 | 573,523 | 344,147 |
| 1,000 | 16 | Interior | 190,748 | 256,284 | 383,755 | 236,299 |

Splitting at 1,000 rows alone left the interior relation 10,911 bytes
over its 1,050,712-byte exact allowance. Both smaller block sizes fit all
30 exact and 30 as-of reads per layout. A cold retry separates them.

#### Four readers and a lost result

Each test process stages its own interior graph in memory. Four Tokio
tasks start at a barrier. Each reads the same relation, discards the
result and reopens all five artifacts against its original 64 MiB budget.
The comparison charges both attempts against one exact result. The
barrier synchronizes launch without guaranteeing simultaneous I/O.

```bash
for case in case_1_whole case_2_batch64 case_3_batch32 case_4_batch16; do
  cargo test --locked --lib "concurrent_dependency_reads::$case" -- --ignored --nocapture --test-threads=1
done
```

Each layout had one warm-up and five measured processes, alternating
layout order. Each emits one `ARCHIVE_DEPENDENCY_CONCURRENT` record.
The table gives ranges for per-task bytes and maxima across processes
for RSS. A local harness sampled the test executable with `ps` at a target
20 ms interval and collected its native high-water RSS with `wait4`.
Memory includes fixture generation, staging, the memory store and reads.

| Rows | Block KiB | Bytes per task including retry | Sampled peak MiB | High-water MiB |
| ---: | ---: | ---: | ---: | ---: |
| 10,000 | 64 | 3,246,876–3,327,612 | 185.09 | 185.72 |
| 1,000 | 64 | 2,123,246 | 155.94 | 156.53 |
| 1,000 | 32 | 1,147,046 | 155.41 | 155.98 |
| 1,000 | 16 | 767,510 | 155.89 | 156.25 |

Only the 16 KiB layout fit the exact allowance with the retry. Its four
tasks consumed 3,070,040 bytes in total. The 32 KiB layout exceeded the
per-result allowance by 96,334 bytes with the retry.

#### Storage tradeoff and remaining work

Staged bytes below include the framed stream and encoded manifest of each
artifact in the interior graph. The embedded index and manifest columns
are included in the total. These are stored sizes. Publication, full
verification reads and temporary writes incur additional I/O.

| Rows | Block KiB | Artifacts | Index bytes | Manifest bytes | Staged bytes |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 10,000 | 64 | 4 | 802,941 | 27,936 | 49,923,470 |
| 1,000 | 64 | 40 | 808,846 | 32,760 | 49,937,817 |
| 1,000 | 32 | 40 | 808,846 | 60,120 | 49,965,177 |
| 1,000 | 16 | 40 | 808,846 | 114,840 | 50,019,897 |

The 16 KiB layout added 96,427 stored bytes (0.19%) and 36 artifacts.
`HistorySegment::stage_dependency_batch` opts into this layout for one
fresh, nonempty group of at most 1,000 rows. The complete framed stream,
including its index and footer, must fit 16 MiB. The separate manifest
has its own bound. Callers still own pre-capture limits, interval checks
across batches, publication fencing and pin resolution. Default writes,
existing claims and rewrite outputs keep their original policy.

**P2 remains open for the service.** This offline graph supplies known
pins and performs no source retirement. It omits authorization, catalog discovery,
PostgreSQL, physical provider requests and production worker overhead.
The [authorized collection and rewrite comparison](history_archive_layouts.md)
measures both block sizes, including catalogs with multiple artifacts.
The smaller layout exceeded P1 for one distribution of 100,000 versions.
Complete dependency requests, slow consumers and the largest supported rows
still need measurement. Dependency-bearing descriptors remain incomplete
in the collection API.
