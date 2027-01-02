# Testing guide

See [benchmark CI controls](benchmark_ci.md) for independent performance scopes,
subject tags, measurement profiles, and full-validation labels.

Use the language that owns the behavior being verified. Rust tests prove Hubuum's
application contracts. Python tests prove repository tooling and the assembled
deployment. A Python process starting a Rust test does not move that contract
into Python.

## Ownership

| Behavior | Owner | Location |
| --- | --- | --- |
| Domain validation, newtypes, permissions, services and API responses | Rust | `src/tests/`, colocated Rust tests, `tests/*.rs` and their modules |
| SQL constraints, transactions, locking, migrations, recovery and query budgets | Rust | PostgreSQL adapter and application integration tests |
| Metric emission, labels and in-process instrumentation | Rust | Observability and application tests |
| Production LDAP, SMTP, AMQP, Valkey and webhook semantics | Rust, with Python provisioning fixtures | `tests/event_transport_contract.rs`, `tests/integration_services/` |
| Installer rendering, command failure handling, release/CI policy and artifact drift | Python local regressions | `tests/python/unit/` |
| Caddy routing, TLS/authentication, Grafana queries, Prometheus rules/alerts and deployment lifecycle | Python integration | `tests/python/integration/` |
| Packaged-server corpus import/export and upgrade smoke evidence | Python integration | Corpus harnesses and existing shell upgrade drivers |

Keep exhaustive API status, permission and validation cases in Rust. Python may
make a small number of API requests to demonstrate that a built image and its
surrounding services work together. It should not duplicate the Rust API matrix
or implement a second version of domain rules. Promtool fixtures own evaluation
of PromQL alert and recording expressions; Rust owns the emitted metrics.

## Rust suite

Set `HUBUUM_TEST_DB_HOST`, `HUBUUM_TEST_DB_PORT`, `HUBUUM_TEST_DB_USER` and
`HUBUUM_TEST_DB_PASSWORD` in `.env` for a disposable PostgreSQL instance. Then run
the established parallel suite:

```bash
source .env && ./run_tests.sh
cargo clippy --all-targets -- -D warnings
cargo fmt --all --check
```

The runner obtains the template worker executable from Cargo's JSON artifact
report and passes `CARGO_BIN_EXE_hubuum-template-worker` to every Rust suite.
CI supplies the matching final release binary path, including the Windows target
directory. This keeps renderer tests independent of Cargo's internal test-binary
layout; installed applications continue to find the worker beside their binary.

Most API task tests allow 200 completion polls by default. Backup completion
uses a 180-second default budget. A remote database containing
the full suite's fixtures can need a longer wait, especially when a full backup
occupies the shared test worker. Set `HUBUUM_TEST_TASK_POLL_ATTEMPTS=2000` for such
runs. This positive-integer setting changes the functional tests' polling budget;
production deadlines and the tests' result, authorization and cancellation
assertions stay unchanged.

The runner includes PostgreSQL adapter tests and a resource-limited JSON Schema
probe. Python applies the probe's process limits; its assertions remain in Rust.
Destructive restore contracts use a second runner-owned database with the same
database role configuration. Archive overflow and retained-publication tests use
a third database because their oversized rows and unsettled owners could interfere
with backup and restore certification. HTTP crash recovery uses a fourth
database so its application generation and checkpoint stay separate from restore
fixtures. The runner migrates and removes these databases, including on failure.
PostgreSQL adapter unit tests for rollback-only history recovery and archive
cleanup share the restore database. Both hold `RESTORE_TEST_LOCK` through
fixture cleanup so they can check publication state in isolation.

On Unix the signed history-expiry crash test starts its own worker subprocess
and kills it after signing the manifest, after the first or last committed
removal, or after signing completion but before settling the task.
Run the parent through the runner so that the child inherits the
disposable restore database and role settings.
The ignored child fixture requires the parent's policy and signed repository.

```bash
source .env && ./run_tests.sh signed_recovery_reconciles_a_killed_history_worker_before_replay
```

The Unix archive test uses a separate claim database and one signed recovery
repository throughout. It kills a leased worker after the destination claim,
sealed verification, catalog publication, task checkpoint or hot-row removal
commits. The parent keeps its own reader alive across worker replacement.
The child stops on the storage completion callback, outside the transaction.
The parent advances the dead lease and the retirement poll time only after
checking the committed state. Run the parent with the normal test runner.

```bash
source .env && ./run_tests.sh interrupted_filesystem_publication_requires_exact_cleanup_before_release
```

By default, the runner provisions separate owner, migrator and runtime roles,
requiring a test login with `CREATEDB` and `CREATEROLE`. For a disposable instance
where the login can create databases but cannot create roles, run:

```bash
source .env && HUBUUM_DATABASE_ROLE_TESTS=false ./run_tests.sh
```

This uses the existing login to own, migrate and access all test databases. It
keeps the workspace, PostgreSQL adapter, application, schema-budget and restore
suites, but disables assertions guarded by the database-role fixture and the
serial split-role reconciliation test. Those guards cover privilege isolation
and some readiness and integrity checks; Rust reports early-returning guarded
tests as passed even though their assertions were skipped. The runner announces
this reduced coverage. Full split-role verification remains required in CI.
Only `true` and `false` are accepted; an unset flag defaults to `true`.

CI's direct Cargo jobs use `python3 tests/python/run.py integration rust-tests --`
before the Cargo command to provision equivalent isolated restore and archive storage on
Linux, macOS and Windows. The driver uses the built migration binary, preserves
the application database settings and test exit status, and removes its temporary
databases and roles even when migration or testing fails.

Both runners supply synthetic credentials to every worker that can claim a
remote job. If you run the `api_jobs` suite directly with Cargo, set
`HUBUUM_REMOTE_SECRET_REMOTE_SHARED_TOKEN=shared-test-credential` and
`HUBUUM_REMOTE_SECRET_REMOTE_SUCCESS_TOKEN=expected-token` for that command.

Use Rust's shared fixtures and scoped names for application data. Never replace
database concurrency or migration coverage with a Python mock.

The [portable regex fuzzing guide](regex-testing.md) covers the separate
instrumented parser and native-backend targets, exact-limit tests, synthetic
corpora, scheduled CI, and the distinction between language and execution limits.

## Python local regressions

Python 3.11+ and the standard library are sufficient. The tests use local files,
fake executables and loopback HTTP servers; they do not start containers, build
Rust binaries or require a running database. Git, Bash, curl and Cargo metadata
must be available for the tools they exercise. No pip installs or virtual
environment are needed.

```bash
# Discover every local test, also the default with no arguments.
python3 -I -S tests/python/run.py unit

# List tests, run one area, or select a module/class/method.
python3 tests/python/run.py unit --list
python3 tests/python/run.py unit deployment
python3 tests/python/run.py unit policies.test_rust_api
```

The categories are `deployment`, `monitoring`, `policies` and `tooling`. Add a
`test_*.py` module with `unittest.TestCase` classes in the appropriate category;
discovery includes it automatically. New subdirectories need `__init__.py` for
Python 3.11 discovery. Put shared fixtures in `tests/python/support/`, not in a
test module imported by another test. Missing selections, import errors and an
empty suite fail instead of silently passing.

## Explicit integration runs

Integration commands are opt-in and list their options with `--help`. Container
tests need Docker (or rootful Podman where documented); transport fixtures also
need OpenSSL and the Rust toolchain. The `event-transports` harness requires a
Linux host: its disposable CA uses `SSL_CERT_FILE`, which the production TLS
verifier on macOS and Windows does not honor. Unsupported hosts fail before
building or provisioning; the required Production integration contracts CI job
runs this harness on Linux. Build the production image before using it:

```bash
docker build --build-arg 'CARGO_BUILD_FLAGS=-F tls-rustls -F tls-openssl --locked --release' --tag hubuum-server:verify .
python3 tests/python/run.py integration monitoring --image hubuum-server:verify --report monitoring-acceptance.json
python3 tests/python/run.py integration monitoring-fixture --engine docker
python3 tests/python/run.py integration event-transports
python3 tests/python/run.py integration corpus verify --image hubuum-server:verify
python3 tests/python/run.py integration atlas verify --image hubuum-server:verify
```

The Docker builder uses ThinLTO for the image and the static artifacts it
exports. Release optimization stays at level 3 with one codegen unit. Cargo
builds dependencies in parallel and links the final programs one at a time
to reduce peak memory. Builders with more memory can override these defaults
with `--build-arg CARGO_PROFILE_RELEASE_LTO=fat` and
`--build-arg CARGO_BUILD_JOBS=4`. Native Cargo builds retain fat LTO.

The monitoring acceptance run imports real data, checks both replicas against SQL,
compares dashboard queries through Grafana and Prometheus, and drives two webhook
deliveries of a known API mutation through pending, failed, retryable, dead and
recovered states. Every state checks exact SQL and health API counts, both raw
scrape targets, the deduplicated recording and the provisioned Grafana event
panel. Receiver access logs correlate actual HTTPS attempts with the event UUID.
The real five-minute scrape alert and ten-minute dead-letter alert must both
fire and recover, followed by update/reinstall/purge checks. Allow approximately
25 minutes; CI reserves 35 minutes for the complete acceptance run. It cleans up
its unique project and emits non-secret evidence. The transport driver provisions TLS
services and executes Rust assertions. `integration schema-budget` runs the Rust
resource probe; `integration treetop-server` serves the conformance fixture.
The corpus commands also support offline `check` and explicit `generate` modes.

## CI and maintenance

The Python tests job discovers the entire local suite on Python 3.11 and 3.12
with site packages disabled. Separate required monitoring integration jobs run
Docker and rootful Podman. The production-container job runs real-server
monitoring acceptance and the corpus checks against the image it just built.
Production transport assertions run in their dedicated Rust contract job.

Operational commands stay in `scripts/`: for example, `observability.py` generates
and validates assets and records operator jobs. Test drivers live under
`tests/python/`; do not add standalone `scripts/test-*.py` entrypoints or make an
operational tool import the test suite. Existing shell lifecycle and compatibility
tests remain shell entrypoints and use the suite when they need a Python fixture.

When moving a test or fixture, update all callers and documentation, then verify
`scripts/classify-ci-changes.sh` and its regression tests. A new unit test needs no
CI command-list edit; an integration command must remain explicitly wired into
the appropriate required job.
