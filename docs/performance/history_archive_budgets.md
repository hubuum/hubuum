# Short collection histories on PostgreSQL

**Keep the 64 KiB default.** A single block saved a median 18,931,712
physical bytes at 100,000 low-compression versions. It also made the
reader fetch 65,464 extra bytes for the first small row. This is a useful
candidate when a whole short segment fits and storage matters more than
early reads. Only the test writer can select it.

This [#514](https://github.com/hubuum/hubuum/issues/514) diagnostic follows
the [inclusive catalog measurements](history_archive_layouts.md#small-indexes-and-linked-collection-reads).
It compares both the original targets and
[revision 3](lifecycle_budgets.md#revision-3-for-short-collection-histories).
The [per-run data](history_archive_budgets.json) include both allowances.
The [combined read diagnostic](#combined-version-dependencies) below
measures a separate three-version fixture. A [short history retry after
relocation](history_archive_relocation.md) exceeded the revised shared-read
limit in both layouts for the first small exact row with a cold retry.
Deployment qualification remains open.

## What changed on disk

Each collection contributes one uncompressed v3 segment with 100 versions.
The first 99 descriptions contain 256 bytes each and the last contains
64 KiB. The repeated profile uses the letter x. The low-compression profile
concatenates lowercase SHA-256 hex digests and truncates to length. Each
digest covers three big-endian unsigned 64-bit integers, in order the
one-based resource, one-based version and zero-based digest counter.

Each pair uses the same identities, intervals, descriptions and stream.
The test verifies equal index lengths and stream digests. The default
writes three blocks. The alternative fits everything including the index
and both markers into one block of at most 256 KiB. An overflow test
rejects a record that leaves no room for the index before publication.
There is no automatic fallback.

The table gives bytes across five fresh allocations per row. The median
is the middle observation and p95 uses nearest rank. Each of the last
two columns counts misses out of five. The original P1 limit was
1,834,346 bytes at 10,000 versions and 8,916,091 at 100,000.

| Versions | Text | Layout | Median metadata | P95 metadata | P95 physical | Original misses | Revision 3 misses |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 10,000 | Repeated | Default | 1,153,748 | 1,153,941 | 2,072,576 | 0 | 0 |
| 10,000 | Repeated | Single | 1,106,807 | 1,107,008 | 1,982,464 | 0 | 0 |
| 10,000 | Low compression | Default | 1,769,042 | 1,769,229 | 13,443,072 | 0 | 0 |
| 10,000 | Low compression | Single | 1,395,803 | 1,396,548 | 11,517,952 | 0 | 0 |
| 100,000 | Repeated | Default | 8,916,405 | 8,932,108 | 18,087,936 | 4 | 0 |
| 100,000 | Repeated | Single | 8,852,592 | 8,852,808 | 17,612,800 | 0 | 0 |
| 100,000 | Low compression | Default | 14,950,868 | 14,959,604 | 131,866,624 | 5 | 5 |
| 100,000 | Low compression | Single | 11,701,490 | 11,718,719 | 112,943,104 | 5 | 0 |

Physical bytes sum the allocated packed catalog, description history,
destination, attempt and chunk relations including indexes and TOAST.
We used session-local tables and ran `ANALYZE` before sampling each. Attempt allocation already includes manifests. The metadata
charge subtracts the sum of `pg_column_size(content)` for the chunks and
adds the encoded embedded indexes and 101 bytes of header and footer per
segment. This combines physical allocation with logical framing. Compare
whole physical bytes independently to measure space saved.

At 100,000 versions, both layouts used 6,438,912 online catalog bytes.
Excluding chunk relation overhead, the highest metadata charge was
7,591,732 bytes. The extra allowance is restricted to that overhead and
capped at 5% of the smaller of stored chunk bytes and framed record bytes.
In the low-compression case the default exceeded even the revised target
by up to 175,391 bytes. The single block had at least 1,414,471 bytes to
spare. Its median reduction in charged metadata was 3,247,828 bytes.
Physical savings ranged from 18,923,520 to 18,948,096 bytes. Repeated text
saved a median 458,752 physical bytes. All savings compare matched pairs.

## Cost of reading one row

A separate service fixture closed 100 real collection revisions using the
low-compression recipe. Both layouts published the same stream in each
order. We sampled the first, 97th and last rows by exact version and as
of their start time, with cold application relations. Each table row
covers ten lookups per kind. The provider column is the p95 for either lookup
kind. Other p95 columns separate database replies and shared-buffer reads.
All sizes are bytes. Reply traffic already includes provider data.

| Description | Layout | Provider | Exact replies | As-of replies | Exact shared | As-of shared | Original exact shared misses |
| --- | --- | --- | --- | --- | --- | --- | --- |
| First 256 B | Default | 114,194 | 193,175 | 191,449 | 1,343,488 | 1,146,880 | 5/10 |
| First 256 B | Single | 179,658 | 258,019 | 256,270 | 1,384,448 | 1,204,224 | 10/10 |
| Interior 256 B | Default | 179,730 | 257,698 | 257,545 | 1,097,728 | 1,269,760 | 10/10 |
| Interior 256 B | Single | 179,658 | 256,402 | 256,266 | 1,089,536 | 1,253,376 | 10/10 |
| Last 64 KiB | Default | 179,730 | 322,994 | 322,906 | 1,277,952 | 1,343,488 | 0/10 |
| Last 64 KiB | Single | 179,658 | 321,620 | 321,484 | 1,302,528 | 1,318,912 | 0/10 |

For the early row the default skips one 65,536-byte block. The single
block saves 72 manifest bytes on every read. Publication also changed
traffic. P95 requests fell from 641,095 to 633,508 bytes while replies
rose from 564,989 to 626,120.

All 120 provider and reply comparisons fit the original P2 bounds, as
did all as-of shared reads. Exact shared reads missed 35 of 60 times
by up to 329,384 bytes. All fit with the additional 64 shared pages
per cold exact query. This adjustment does not change wire allowances.
Twenty warm retries of the interior exact row kept the captured generation.
Across both attempts the highest provider charge was 359,460 bytes and
the largest reply total was 521,189, both below one original result limit.

## Can a retry use the same budget?

A separate fixture started with 64 KiB blocks. Each read followed a
791-byte leaf to its parent and ancestor using
identities from verified rows. Each step authorized and pinned a separate
capture. The test simulates direct enrollment of block zero. After
republication with 16 KiB blocks, fresh owners resumed the original pins.
Both first passes started cold. We evicted application relations before
one retry series and left them cached for the other. Relocation and the
final reservation audit fall outside the read samples.

| Leaf | Retry | First shared | Retry shared | Cumulative shared | Original P2 | Revision 3 shared |
| --- | --- | --- | --- | --- | --- | --- |
| Exact | Cold | 696,320 | 434,176 | 1,130,496 | 1,054,904 | 1,579,192 |
| Exact | Warm | 696,320 | 0 | 696,320 | 1,054,904 | 1,579,192 |
| As-of | Cold | 811,008 | 425,984 | 1,236,992 | 2,109,808 | 2,109,808 |
| As-of | Warm | 811,008 | 0 | 811,008 | 2,109,808 | 2,109,808 |

Each value held across five runs. Shared reads can hit the host cache.
Charging both passes to one leaf missed the original shared bound in all
five cold exact cases. The largest cumulative provider charge was 139,287
bytes including discovery and the largest cumulative reply was 707,165
bytes. This comparison models a future combined query.

A sequential test budget reserves the full 4 MiB reader manifest envelope
before discovery and 16 MiB before each attempt. H3 still limits
the writer manifest to 256 KiB. It returns only the
unspent part after settlement. An abandoned operation or invalid settlement
stops the group with its charge intact. The peak including prior charges
was 16,915,275 bytes against a 64 MiB limit. With 16 MiB plus 96 KiB,
both adapters stopped before the last retry, recording two attempts for
the leaf, two for the parent and one for the ancestor. Revoking the
ancestor grant still denied access.

**In that fixture the durable reservations total 96 MiB across three
captures.** Each separately owns two 16 MiB attempts. The later combined
read below uses a shared durable allowance and one final storage snapshot.

## Combined version dependencies

The [grouped collection reader](../history_archive_reads.md#checking-version-dependencies)
stayed within the approved revision 3 P2 limits in all 30 measured cases.
All five cold exact retries exceeded the original cumulative shared-read
limit by 67,400 bytes. No other comparison exceeded its original limit.
No budget changed.

Each fixture prepared three retained collection versions. The first
descriptor named the second version by UUID and the second named the third.
We supplied the three selections and used an exact or as-of root with two
exact dependencies. The service verified the frames and authorization,
checked the group in one storage snapshot and released three rows. After
relocation from 64 KiB to 16 KiB blocks, fresh readers repeated the combined
read using the original capture IDs. Both passes returned the original rows.

The table shows cumulative p95 bytes across the initial read and one retry.
Each row covers five fresh databases. Nearest-rank p95 is the largest
observed sum for that signal. Each initial PostgreSQL read began with the
application relations evicted. The retry either repeated eviction or kept
the cache. Fixture order was fixed, so the two series have different first
read counts. A shared-buffer miss can still hit the host cache.

| Backend | Root | Retry | Provider | Database replies | Shared reads | Original P2 | Revision 3 shared |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Memory | Exact | Direct | 139,439 | n/a | n/a | 1,054,904 | n/a |
| Memory | As-of | Direct | 139,439 | n/a | n/a | 2,109,808 | n/a |
| PostgreSQL | Exact | Cold | 139,439 | 710,177 | 1,122,304 | 1,054,904 | 1,579,192 |
| PostgreSQL | Exact | Warm | 139,439 | 710,236 | 868,352 | 1,054,904 | 1,579,192 |
| PostgreSQL | As-of | Cold | 139,439 | 709,812 | 1,286,144 | 2,109,808 | 2,109,808 |
| PostgreSQL | As-of | Warm | 139,439 | 709,556 | 892,928 | 2,109,808 | 2,109,808 |

We charged both passes to the 791-byte root payload even though the
combined rows encoded to 68,083 bytes. The [per-run data](history_archive_dependencies.json)
separate first and retry bytes. Initial provider traffic includes manifest
discovery. Replies already include provider traffic. Compare each column
independently. Three discoveries and six attempts reserved 60 MiB against
one 64 MiB root allowance. Each member's 20 MiB is included in that total.

Samples cover service capture, local authorization, simulated direct
enrollment of block zero, reads, joint validation and reader settlement.
They exclude fixture creation, initial publication, relocation, cache setup
and the final accounting audit. The fixture assumes known selections and
does not measure graph discovery, other history families, HTTP, remote
provider latency, deployment memory or concurrent workers.

### Repeating the combined read

Use the [split-role setup](history_archive_layouts.md#reproduction-and-scope)
on a dedicated disposable PostgreSQL 18.7 instance with 8 KiB pages,
two CPUs, 2 GiB RAM, autovacuum off and planning statistics enabled.
Reset statement statistics on that instance before each invocation. Run
once for warm-up and five times for measurement. Each invocation creates
fresh test databases. The six cases emit `ARCHIVE_DEPENDENCIES` JSON.

```bash
source .env
./run_tests.sh --lib -- --ignored --nocapture --test-threads=1 archive_dependency_traffic
```

## Reproduction

Use the [measurement commit](https://github.com/hubuum/hubuum/commit/008eff5157f2f5bf84ce2137c5274043740785e4)
and the [split-role setup](history_archive_layouts.md#reproduction-and-scope).
We used PostgreSQL 18.7 with 8 KiB pages, two CPUs, 2 GiB, planning
statistics enabled and autovacuum off on the disposable measurement
instance. The full suite used a separate instance with normal autovacuum.
The host used macOS arm64 and Rust 1.99.1. Other builds ran concurrently.
These observations describe bytes and page counts only.

Run B then A once for warm-up. Run A then B five times on fresh test
databases. Reset statement statistics between invocations only on the
dedicated disposable server. The commands below show one measured pair.

```bash
source .env
# A
./run_tests.sh --lib -- --ignored --nocapture --test-threads=1 \
  postgres_archive_short_history_traffic::case_1_default_first \
  postgres_archive_hierarchy_traffic postgres_archive_single_block_allocation
# B
./run_tests.sh --lib -- --ignored --nocapture --test-threads=1 \
  postgres_archive_short_history_traffic::case_2_single_first \
  postgres_archive_hierarchy_warm_retry
```

In the dataset, match each row to its table's ordered columns. Run numbers
identify pairs. Publication position zero is the initial layout and one
its replacement. The five pairs include 40 catalog allocations, 20
publications, 120 lookups, 20 interior retries and 20 ancestor chains.
The catalog columns `p1` and `pg_p1` and the read columns `p2` and
`pg_shared_p2` retain both comparisons.
