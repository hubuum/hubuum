# Warm archive worker measurements

On 1 January 2027 the single Linux worker met the P5 throughput and WAL
targets for the tested one-version claims. **P6 lag failed** with 10,000
eligible versions. Keep [#515](https://github.com/hubuum/hubuum/issues/515)
open. The [original ceilings](lifecycle_budgets.md#performance-targets)
and production activation restrictions remain in effect.

## Results

After one warm-up per workload we ran five fresh processes per workload,
alternating the order between rounds. Each process had its own empty
PostgreSQL 18.6 cluster and a new provider volume. The
[measurements](warm_archive_movement.json) include warm-ups, build hashes,
cluster settings, timings, memory and per-claim WAL positions. Run zero is
excluded from every statistic here. Percentiles use nearest rank.

| Run | 4 versions MiB/s | 32 versions MiB/s | 32 versions seconds | Largest claim WAL bytes | 32 versions peak RSS bytes |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 5.269 | 5.003 | 19.193 | 7,272,296 | 134,643,712 |
| 2 | 5.415 | 5.116 | 18.768 | 7,279,592 | 133,148,672 |
| 3 | 5.223 | 4.728 | 20.307 | 8,407,456 | 133,435,392 |
| 4 | 5.389 | 5.339 | 17.984 | 7,272,320 | 132,198,400 |
| 5 | 5.348 | 5.360 | 17.914 | 7,272,248 | 133,980,160 |

Every longer run exceeded 4 MiB/s. The median was **5.116 MiB/s**,
the slowest run was 4.728 MiB/s and the combined rate was
5.099 MiB/s. The first eight claims had a median of
4.990 MiB/s and the last eight 5.185 MiB/s. Median and p95
elapsed times were 18.768 and 20.307 seconds.
The four-version median was 5.348 MiB/s. The earlier
[debug run](lifecycle_budgets.md#warm-backlog-on-one-worker) used a
different build, operating system, pool size and load.

Across the five longer runs the worker moved 503,438,045
logical bytes, published 503,783,645 bytes and read back at least
1,007,567,290 bytes. Median and p95 WAL per claim across the two
movement workloads were 6,784,388 and 6,807,672 bytes. The maximum was
8.02 MiB, below 64 MiB. Across the 160 longer-run versions,
p95 closure-to-retirement time was 18.888 seconds, including preparation.
This small queue behaved differently from the 10,000-version workload.

| Run | Seconds under refill | Completed and replaced | Original versions pending | Oldest pending age, seconds | Recovery group, seconds |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 60.123 | 570 | 9,430 | 77.177 | 10.015 |
| 2 | 60.032 | 567 | 9,433 | 77.357 | 9.873 |
| 3 | 60.051 | 577 | 9,423 | 77.553 | 9.698 |
| 4 | 60.137 | 551 | 9,449 | 77.437 | 9.335 |
| 5 | 60.040 | 574 | 9,426 | 77.290 | 9.297 |

Even the fastest drain left at least 9,423 original versions
outstanding after a minute. At most 500 could still be late to meet
the 60-second p95 target. The existing signed recovery cases all completed
in under 10.02 seconds including provisioning. This leaves
the 300-second recovery-under-load target unqualified.

## Resources and scope

The [measured revision](https://github.com/hubuum/hubuum/commit/2d450797621f43f82380a381c803904c801610b1)
ran on an Apple M2 Pro with 12 logical CPUs and 32 GiB RAM. Docker's
Linux ARM64 VM had four CPUs and 11.39 GiB RAM. The PostgreSQL cgroup
had two CPUs and 2 GiB. The worker cgroup had two CPUs and 512 MiB.
Both had swap disabled. One worker slot used a runtime pool of six
connections and a control pool of two. The provider used an ext4 Docker
volume on local SSD. No builds, unrelated containers or other test suites
ran concurrently. Host CPU idle time across the whole worker invocations
ranged from 58.7% to 76.5%. Background host activity was still present.
Before each throughput run, 64 control-pool queries measured round trips
over loopback. The highest per-run p95 was 201 microseconds.

Maximum kernel process RSS across movement and refill was
145,838,080 bytes. The peak sampled value was
136,359,936 bytes. Sampling requested 20 ms intervals and
the longest gap was 120.526 ms. The sampler missed its requested cadence, so the
kernel high-water mark matters for short peaks. The largest worker and database
cgroup peaks, including provisioning and file cache, were
194,052,096 and 2,024,714,240 bytes.
There were no cgroup OOM kills. These measurements exercise the local
profile's resource limits. They do not qualify concurrent or slow readers,
the largest supported row, the full shared archive layout, or steady
mixed traffic under [#794](https://github.com/hubuum/hubuum/issues/794).

## What the worker did

All workloads used the ordinary history-expiry claim, heartbeat, dispatch and
completion path with a real PostgreSQL queue and filesystem destination.
The tests enabled this worker through the integration entry point. Production
activation remains disabled. A scheduled submission named one closed
collection version, the original policy and its assigned destination.
The next submission followed successful completion of the previous task.

### Movement and WAL

The short run moved four versions. The longer run moved 32. Each had a
different deterministic 3 MiB alphanumeric description. The timer began
immediately before the first submission and ran through the last completion.
It included admissions, publication, full readbacks, catalog handoff, hot
removal, completion and intervening WAL observations. It excluded seeding,
the latency probes and independent post-run checks.

Only logical source bytes contribute to throughput. Publication and
retirement each require a complete destination readback. Twice the stored
bytes therefore gives a lower bound on verification traffic. Sealing,
retries and the verification after timing can generate additional reads.
Every version had to reopen from its recorded destination, agree with its
task and retirement receipt, have no hot row, and have no remaining live
publication claim, producer, owner or claimed capture.

Each task claims one version. The PostgreSQL insertion position immediately
after completion ends that interval and starts the next one. The first
interval starts before submission. The sums reconcile with the full cluster
LSN difference. Compare each interval to the 64 MiB P5 limit. The sum across
32 independent tasks can exceed it. This workload cannot establish costs
for a full 16 MiB or 1,000-row H4 batch, delayed reclamation of retained
captures, or orphan removal after a crash.

### Lag with 10,000 eligible versions

A separate workload prepared 10,000 closed versions of one collection.
PostgreSQL history triggers generated normal intervals and identities. The
payloads contained 256 bytes of deterministic text and 64 KiB every hundredth
update, plus a short fixture prefix. The warm policy used age zero. Before
timing, the fixture checked each candidate against native dependencies and
the current policy. The worker processed the oldest first and refilled the
queue by closing a new version after each retirement. It finished its current
iteration at the 60-second mark.

A second census had to find 10,000 eligible versions again and account for
every original still pending. Each completed version had to pass the same
receipt and destination checks as the throughput workload. The conservative
count of missed deadlines includes **only** initial versions still pending
after a full additional minute. This gives each version a fresh minute
after setup, even when its real eligibility began earlier. More than 500
such misses prove that the 95th percentile exceeds 60 seconds. A smaller
count alone could not establish a pass. The pending versions have unknown
eventual retirement times, so there is no inferred numerical p95.

This measures an existing backlog of eligible versions under continuous
refill on one collection. Task receipts, multiple producers, long holds,
other collection distributions and the two-replica profile need separate
evidence. This experiment cannot replace the task-retention workload in
[#791](https://github.com/hubuum/hubuum/issues/791).

### Recovery

The separate interruption test kills leased workers at claim, verification,
publication, checkpoint and retirement. It exercises cancellation, explicit
offline cleanup, signed recovery, repeated reconciliation and authorized
reads. The reported wall time spans container launch, split-role database
provisioning, all cases, cleanup and exit. It bounds the recovery operations
that actually ran. This is an isolated exercise with a deliberately expired
lease and immediate operator action. It does not demonstrate automatic
discovery or orphan cleanup within 300 seconds under sustained load.

## Reproduction

Use the [Linux resource test recipe](history_archive_relocation.md#reproduce-the-linux-resource-test)
with the source revision in the [results file](warm_archive_movement.json).
Use a complete tracked checkout for the build, including test fixtures that
the production Docker context omits. Use Rust 1.100.0 on Linux ARM64 with
the default features plus the following release settings.

```bash
export CARGO_PROFILE_RELEASE_LTO=false CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16
mkdir -p target
cargo test --locked --release -p hubuum --lib --no-run \
  --features embedded-migrations,integration-test-support,tls-rustls,tls-openssl \
  --message-format=json-render-diagnostics > target/build.jsonl
```

Use the resulting hubuum library test executable as `hubuum-tests`. The
migration executable came from the verified dual-TLS production build at
`2f9938a8`. The measurement change only modifies tests. A standard build
of the matching administrator with embedded migrations can also provision
the split-role databases. Include the production `hubuum-template-worker`
beside `hubuum-tests` for recovery. A setup attempt without that helper
failed before the webhook preview. The recovery warm-up and all measured
recovery groups used the corrected image.

Use the PostgreSQL image digest in the results. Give each invocation a fresh
cluster and a fresh worker process. Set `--volume /tmp` on the worker so
the filesystem provider uses a disposable disk volume. Keep the database's
network disabled and let the worker share its loopback interface. Keep
durable writes, full-page writes, synchronous commit and autovacuum enabled.

Use these exact selectors with the recipe's Python integration runner.
For the first three use `--exact --ignored --nocapture --test-threads=1`.
For recovery omit `--ignored`. Run each workload once for warm-up and
five more times in fresh processes, with no other workloads running.

```text
tests::storage_contract::history_archive::claim_crash::movement::measurement::warm_worker_backlog_throughput
tests::storage_contract::history_archive::claim_crash::movement::measurement::warm_worker_sustained_throughput
tests::storage_contract::history_archive::claim_crash::movement::measurement::eligibility::warm_worker_eligible_backlog
tests::storage_contract::history_archive::claim_crash::interrupted_filesystem_publication_requires_exact_cleanup_before_release
```

Require one successful test per invocation. Validate both cgroups and retain
all runs, including warm-up as run zero. Collect `WARM_MOVEMENT_MEASUREMENT`
or `WARM_ELIGIBILITY_MEASUREMENT` where applicable. Validate every LSN delta,
byte total and count before aggregation. For recovery also time the full
worker container invocation with a monotonic clock. Report medians and
nearest-rank percentiles with warm-up excluded.
