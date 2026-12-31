# Short archive retries and worker memory

Keep the 64 KiB default. After a catalog change, every retry returned the
original version. The [single-block candidate](history_archive_budgets.md)
saves storage, but adds 130,856 provider bytes for a small early row across
two reads. Both layouts exceeded the PostgreSQL shared-read budget when
the first small row was read by exact version and the retry also started
cold. This affects [#514](https://github.com/hubuum/hubuum/issues/514).
The [revision 3 budgets](lifecycle_budgets.md#revision-3-for-short-collection-histories)
and production settings stay unchanged.

## Reopening the original capture

Each fixture closed 100 collection versions. The first 99 descriptions
held 256 bytes each and the last held 64 KiB, using the
[low-compression recipe](history_archive_budgets.md#what-changed-on-disk).
We selected the first and last versions by exact UUID and as of the
version's start time. The small and large payloads encoded to 811 and
66,093 bytes respectively.

For each selection we published one layout, read it through the application
service, then republished the same stream with the opposite layout. The
artifact block count and catalog generation changed. The stream digest
had to match. A fresh reader resumed the original capture. The test
verified the capture ID, point, original generation, row, coverage, charge
and original artifact reference. It also checked that the two attempts
reserved 32 MiB together. The memory and PostgreSQL regression covers
an as-of retry from one block to the default layout.

The first read includes discovery, local authorization and simulated
direct enrollment of block zero. Both reads include access and settlement.
We excluded fixture construction, publication, relocation, cache preparation
and the final reservation audit. The original blocks remained available.
This tests retention of the original location. It cannot establish that
a retry could proceed after that location was deleted.

## Where the budget was exceeded

We ran four cases after warm-up on each of five fresh sets of databases.
Every case exercised both layouts on the same records. We reversed their
order and tested both cold and warm retries. Each table entry summarizes
ten observations. All initial reads started with application relations
evicted. A warm retry kept the cache after republication. PostgreSQL
shared reads count buffer misses that may still hit the operating system
cache.

The table gives nearest-rank p95 bytes for the sum of both passes.
The last two columns count shared-read misses out of ten against the
original and current P2 limits. Every initial read alone fit the current
limits. The [per-pair data](history_archive_short_retries.json) preserve
both passes, the position in each pair and both limits.

| Selection | Layout | Cold retry | Warm retry | Cold misses, original / current | Warm misses, original / current |
| --- | --- | --- | --- | --- | --- |
| First exact | Default | 1,875,968 | 1,458,176 | 10 / 10 | 10 / 0 |
| First exact | Single | 2,072,576 | 1,499,136 | 10 / 10 | 10 / 0 |
| First as-of | Default | 1,646,592 | 1,114,112 | 0 / 0 | 0 / 0 |
| First as-of | Single | 1,728,512 | 1,196,032 | 0 / 0 | 0 / 0 |
| Last exact | Default | 1,810,432 | 1,261,568 | 10 / 0 | 0 / 0 |
| Last exact | Single | 1,810,432 | 1,245,184 | 10 / 0 | 0 / 0 |
| Last as-of | Default | 1,990,656 | 1,433,600 | 0 / 0 | 0 / 0 |
| Last as-of | Single | 1,957,888 | 1,417,216 | 0 / 0 | 0 / 0 |

For the first exact row the current limit is 1,579,352 bytes across the
entire request. The cold retry alone added 507,904–532,480 bytes with the
default and 557,056–581,632 with the single block. Even the lowest combined
observation exceeded the limit in each layout. No warm exact retry added
shared reads. Warm as-of retries added at most 16,384 bytes. The next measurement should separate catalog, authorization
and reader bookkeeping from artifact reads during cold resume.

Provider traffic and database replies met their original limits in
all 160 observations. The largest totals were 360,005 and 601,486 bytes
respectively. Replies already include provider data. In each matched
pair, the single block added 130,856 provider bytes for the first row and
saved 216 for the last. For the first row the single block transferred an extra 64 KiB on each
pass. Its 72-byte manifest saving applies at discovery and on both reads.

## Concurrent tasks under Linux limits

A separate test used the ordinary task scheduler, PostgreSQL artifact
store and HTTP handlers. Each run started its own database, submitted
an exact and an as-of request, then ran a worker process. Three standard
scheduler loops allowed two ordinary tasks to overlap while retaining
the internal slot. Each workload used one warm-up and five measured runs.

For the short fixture both tasks requested the last 64 KiB description.
For the larger fixture both requested a single revision with a
4,190,208-byte description. We used repeated text and the low-compression
recipe separately. These larger rows used the default layout. A 256 KiB
single block cannot contain them.

All 40 tasks succeeded on their first attempt. In each pair the intervals
between task start and finish overlapped by 123.596–325.578 ms. These
clocks measure overlapping tasks and do not establish simultaneous CPU
execution. After publication two clients each logged in, found a task
and downloaded its result at 1 MiB/s. They repeated this with fresh
logins while the worker remained registered. All 80 downloads matched
the length, digest, capture, version, generation, coverage and description.

### Peak memory

Values are the maximum MiB observed for each signal across five runs.
[Per-run measurements](history_archive_concurrency.json) include both
process samples and Linux cgroup peaks.

| Input | Worker native | Worker sampled | Download API native | Download API sampled | Application group | Database group |
| --- | --- | --- | --- | --- | --- | --- |
| Near limit, repeated | 97.08 | 91.88 | 111.70 | 111.98 | 113.87 | 614.09 |
| Near limit, low compression | 98.73 | 96.86 | 112.71 | 112.94 | 114.09 | 733.40 |
| Short, default | 67.91 | 57.78 | 109.80 | 110.17 | 70.63 | 536.76 |
| Short, single | 68.02 | 57.89 | 109.84 | 110.12 | 71.07 | 535.81 |

The worker and download API measured their own resident set sizes every
20 ms and reported the kernel high-water mark including startup. The
longest sample gap was 37.709 ms. Child peaks were zero. Both worker
measurements stayed below the H1 ceiling of 512 MiB. Read each column
separately. Sampled and kernel counters can differ. Process RSS includes
shared and file-backed pages whose charge may sit outside the cgroup.
The group peak can therefore be lower than the RSS of one process.

The application group shared two CPUs and 512 MiB across the release
test harness, fixtures, worker, APIs and clients. PostgreSQL 18.7 ran in
its own group with two CPUs, 2 GiB and autovacuum enabled. The database
peak includes provisioning, migrations and cleanup through the final
sample. Both groups had swap disabled. The measured memory event
counters recorded no limit hits or out-of-memory kills. The containers
shared only a private loopback network for database traffic.

This Linux arm64 diagnostic used Rust 1.100.0, an eight-connection pool
in each worker and API process, and local storage. The short fixture used
a test writer. The task runtime read the published segments directly.
The clients paced output replay after task execution. This leaves
overlapping production and replay, slow remote storage, concurrent
replicas and the larger [named archive workload](lifecycle_budgets.md#named-environments-and-fixtures)
unqualified. No production rollout or source retirement follows from
these measurements.

## Reproduce the service traffic

Follow the [split-role setup](history_archive_layouts.md#reproduction-and-scope)
with a dedicated PostgreSQL 18.7 instance, 8 KiB pages, two CPUs, 2 GiB,
planning statistics enabled and autovacuum off. Use the [test environment](../testing.md#rust-suite).
Reset statement statistics on that disposable instance before each
invocation. Run once for warm-up and five times for measurement.

```bash
source .env
./run_tests.sh --lib -- --ignored --nocapture --test-threads=1 \
  postgres_archive_short_retry_traffic
```

Expect four tests and 32 `ARCHIVE_SHORT_RETRY` rows per invocation.
Pair each layout with the other position from the same case, selection
and run. Sum the two attempts for each signal before comparing to a limit
or taking a percentile.

## Reproduce the Linux resource test

Use a clean checkout, Docker with cgroup v2 and BuildKit, Bash and OpenSSL.
The following build uses the tracked files including test inputs that
the production Docker context omits. It builds the release test binary
with link-time optimization disabled and 16 code generation units.
The runtime needs the migration executable, test binary, Python runner
and PostgreSQL client. The image runs as an unprivileged user.

```bash
set -eu
context=$(mktemp -d)
git checkout-index --all --prefix="$context/"
printf 'target/\n.git/\n.env\n' >"$context/Probe.Dockerfile.dockerignore"
cat >"$context/Probe.Dockerfile" <<'DOCKERFILE'
# syntax=docker/dockerfile:1
FROM docker.io/library/rust:1.100.0-alpine3.24@sha256:8d0e82abfdf9a38071e07cabc5afba4ddbe077631a80e4e742a760c38beadc33 AS build
WORKDIR /app
RUN apk add --no-cache build-base openssl-dev openssl-libs-static perl pkgconf jq
ENV CARGO_PROFILE_RELEASE_LTO=false CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16 CARGO_BUILD_JOBS=3
COPY . .
RUN --mount=type=cache,id=hubuum-archive-registry,target=/usr/local/cargo/registry \
    cargo build --release --locked --bin hubuum-admin --features embedded-migrations,integration-test-support && \
    cp target/release/hubuum-admin /tmp/ && \
    cargo test --release --locked -p hubuum --lib --no-run --features embedded-migrations,integration-test-support --message-format=json-render-diagnostics >/tmp/build.json && \
    cp "$(jq -r 'select(.target.name=="hubuum" and .profile.test==true and .executable)|.executable' /tmp/build.json)" /tmp/hubuum-tests
FROM docker.io/library/alpine:3.24.4@sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf
RUN apk add --no-cache python3 postgresql18-client
WORKDIR /app
COPY --from=build /tmp/hubuum-admin /tmp/hubuum-tests /usr/local/bin/
COPY tests/python tests/python
RUN chmod -R a+rX tests/python
USER 10001:10001
DOCKERFILE
image=$(docker build -q -f "$context/Probe.Dockerfile" "$context")
```

Run the following in the same shell. Each invocation starts an isolated
database, checks its settings and removes it on exit. Keep the logs
private. Check for exactly one passing test, one `ARCHIVE_WORKER_RESOURCES`
row and both cgroup reports in every file. Compare `cpu.max`,
`memory.max`, `memory.swap.max` and the memory event counters to the
settings above. Exclude run zero from the results.

```bash
run_archive_sample() (
    set -eu
    selector="archive_worker_memory_and_slow_downloads::case_$1"
    export POSTGRES_PASSWORD="$(openssl rand -hex 24)"
    test -n "$POSTGRES_PASSWORD"
    export HUBUUM_DATABASE_URL="postgres://postgres:$POSTGRES_PASSWORD@127.0.0.1/postgres"
    db=$(docker run -d --rm --network none \
        --cpus 2 --memory 2g --memory-swap 2g -e POSTGRES_PASSWORD \
        postgres:18@sha256:6ffe8a1f493d046f17c6ba72238347d9b9c63bf90d1dd385ecee394942eaf8bc)
    trap 'docker stop "$db" >/dev/null' EXIT
    for i in $(seq 1 60); do
        if docker exec "$db" pg_isready -h 127.0.0.1 -U postgres >/dev/null; then
            break
        fi
        sleep 1
    done
    docker exec "$db" psql -U postgres -Atc 'show server_version; show autovacuum'
    stats='cd /sys/fs/cgroup
        for f in cpu.max memory.max memory.swap.max memory.peak memory.events; do
            echo "$f" "$(cat "$f")"
        done'
    check='
        python3 -I -S tests/python/run.py integration rust-tests \
            --admin-binary /usr/local/bin/hubuum-admin -- \
            /usr/local/bin/hubuum-tests --ignored --nocapture --test-threads=1 "$1"
        echo APP_GROUP
    '
    docker run --rm --network "container:$db" --cpus 2 --memory 512m --memory-swap 512m \
        -e HUBUUM_DATABASE_URL --entrypoint sh "$image" -ec "$check$stats" sh "$selector"
    echo DATABASE_GROUP
    docker exec "$db" sh -ec "$stats"
)

logs=$(mktemp -d)
for run in 0 1 2 3 4 5; do
    for case_number in 1 2 3 4; do
        run_archive_sample "$case_number" >"$logs/$run-$case_number.log" 2>&1
    done
done
```
