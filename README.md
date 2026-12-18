# Hubuum - A flexible asset management system

[![CI](https://github.com/hubuum/hubuum/actions/workflows/ci.yml/badge.svg)](https://github.com/hubuum/hubuum/actions/workflows/ci.yml)
[![GitHub release](https://img.shields.io/github/v/release/hubuum/hubuum)](https://github.com/hubuum/hubuum/releases)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

*Hubuum (𒄷𒁍𒌝) in Sumerian translates as “axle” or “wheel assembly”*[^1].

Hubuum is a REST service that provides a shared interface for your resources.

**[Documentation website](https://hubuum.github.io/hubuum/)** ·
[Get started](docs/getting-started/index.md) ·
[Administration](docs/administration/index.md) ·
[API and clients](docs/integrations/index.md)

The website opens the latest released documentation. Select a release version
or explicitly choose `main` for development documentation, and check
[client compatibility](docs/integrations/clients.md#choose-compatible-versions).

The latest release is [Hubuum `0.0.27`](https://github.com/hubuum/hubuum/releases/tag/v0.0.27),
dated December 15, 2026. Hubuum is suitable for evaluation and early deployments,
but its API and configuration may change before `1.0.0`. Pin deployments to an explicit
version instead of using the moving `main` image tag. See [Releases](#releases) for recent
changes and upgrade guidance.

## Getting Started

Production deployments require PostgreSQL. An experimental, non-durable `memory` storage
backend is available for disposable development and contract validation. Native release
archives support Linux AMD64 and ARM64, macOS ARM64, and Windows AMD64; the Linux container
image supports AMD64 and ARM64.

Linux archives contain stripped, statically linked executables and do not require a compatible
system glibc, libpq, or OpenSSL installation. macOS and Windows archives bundle libpq and OpenSSL
while retaining only their normal operating-system runtime dependencies.

Every archive includes `hubuum-server`, `hubuum-admin`, and `hubuum-template-worker`.
Install matching versions of all three together; template rendering and validation
require the worker executable beside the server and administrator binaries.

```sh
docker pull ghcr.io/hubuum/hubuum-server:v0.0.27
```

**Upgrading to v0.0.27 requires downtime.** Stop all writers, back up the
database and configuration, and use the [v0.0.27 migrator](docs/deployment.md#independent-object-collections).
If you run v0.0.25 with objects in different collections from their classes,
upgrade directly to v0.0.27. Keep each object in its own collection.

Run `hubuum-admin --migrate` as a one-shot workload before starting or upgrading the
server. Container server entrypoints do not apply migrations. The default `single`
database role mode uses the existing `HUBUUM_DATABASE_URL`; separate owner, migrator,
and runtime roles are optional. Web restores also require a separately supervised
`hubuum-admin --restore-executor` process.

Provision the same 32-byte runtime encryption key on every API and worker and set
`HUBUUM_RUNTIME_SETTINGS_ENCRYPTION_KEY_REF` to its alias. After migrating,
run `hubuum-server --validate` with the settings for each replica.

- Follow [Run your first server](docs/getting-started/first-server.md) for a local
  evaluation and first-time administrator setup; see the
  [configuration reference](docs/quick_start.md) for all settings.
- Follow the [deployment guide](docs/deployment.md) for Docker or Podman Compose
  installation.
- Follow the [distributed deployment guide](docs/distributed_deployment.md) for
  multiple API/worker replicas, one-shot migrations, and optional shared login
  throttling.
- Download native binaries and checksums from
  [the latest GitHub Release](https://github.com/hubuum/hubuum/releases/latest).
- Check a running instance at `/healthz` and `/readyz`.

The Alpine-based container image includes both the `rustls` and OpenSSL TLS backends. See the
[release guide](docs/releasing.md#container-images) for the complete tag scheme.

Hubuum serves HTTP/1.1, including over TLS. Native HTTP/2 is disabled because
released Actix HTTP/2 support depends on an affected `h2` version. To offer
HTTP/2 to clients, terminate it at a reverse proxy using HTTP/1.1 upstream.

## Concept

Most configuration management databases (CMDBs) are strongly opinionated. They provide fairly strict models with user interfaces designed for those models and all their data. This design may not be ideal for every use case.

CMDBs also like to be authoritative for any data they possess. The problem with this in this day and age, very often other highly dedicated systems are the authoritative sources of lots and lots data, and these sources typically come with very domain specific scraping tools.

With Hubuum you can...

- define your own data structures and their relationships.
- populate your data structures as JSON, and enforce validation when required.
- draw in data from any source into any object, structuring it as your organization requires.
- look up and search within these JSON structures in an efficient way, via a REST interface.
- offload the work of searching and indexing to Hubuum, and focus on your data.
- control permissions to one object set in one application instead of having to do it in multiple places.
- know that REST is your interface, no matter what data you are accessing.

Once upon a time your data was everywhere, each in its own silo. Now you can have it all in one place, and access it all through a single REST interface.

## Design

Hubuum is designed around the idea of classes and objects, where the classes are user-defined and optionally constrained by a JSON schema[^2]. Objects are instances of these classes and these classes only. If the class defines a schema, and the class requires validation against the schema, you are guaranteed that objects within that class conform to said schema.

## API Documentation

The supported programmatic contract is HTTP/OpenAPI. The root Rust library is
an internal application crate used to compose Hubuum's binaries, tests, and
benchmarks; it is not a supported server embedding API. Rust clients should use
`hubuum-client-rust`. See the [Rust API boundary](docs/rust_api_boundary.md) for
the workspace package classifications and promotion policy.

- OpenAPI JSON is served at `/api-doc/openapi.json`.
- Swagger UI is served at `/swagger-ui/` when built with the `swagger-ui` feature.

The [authentication setup guide](docs/authentication/index.md) covers local and
LDAP login, Keycloak OIDC, GitHub OAuth, and credentials for automation.
For servers running v0.0.24, use the [v0.0.24 authentication guide](https://hubuum.github.io/hubuum/v0.0.24/auth_model/).

### Authentication in OpenAPI/Swagger

Most endpoints require bearer authentication.

```http
Authorization: Bearer <token>
```

The identity model (human users and service-account principals), the token
lifecycle, token scopes, and the request-authority gates are documented in
[docs/auth_model.md](docs/auth_model.md).
Credential management requires [fresh authentication approvals](docs/credential_approvals.md);
CLI and frontend migration instructions are included.
For browser providers, see [external identities and access](docs/authentication/contract.md).

Quick example:

```sh
curl -H "Authorization: Bearer <token>" http://localhost:8080/api/v1/iam/users
```

### OpenAPI Versioning Policy

- The `openapi.info.version` value is tied to `Cargo.toml` package version (`CARGO_PKG_VERSION`).
- `docs/openapi.json` is the canonical committed spec for the current code.
- CI generates the spec and fails if it drifts from `docs/openapi.json`.
- CI also compares candidates with the latest stable release and blocks
  undocumented breaking changes; see the
  [OpenAPI compatibility gate](docs/releasing.md#openapi-compatibility-gate).
- The export endpoint is documented in [docs/export_api.md](docs/export_api.md).
- Stored template examples are documented in [docs/export_template_guide.md](docs/export_template_guide.md).
- Remote target actions are documented in [docs/remote_targets.md](docs/remote_targets.md).
- Event audit and delivery behavior is documented in [docs/events.md](docs/events.md).
- Temporal history, actor capture, and GDPR anonymization are documented in [docs/temporal_history.md](docs/temporal_history.md).
- Personal and shared computed object fields are documented in [docs/computed_fields.md](docs/computed_fields.md).
- Discover available raw and computed fields with [class field discovery](docs/class_field_discovery.md).
- Generate and review sampled schema suggestions with [schema profiling](docs/schema_profiling.md),
  then stage, analyze, and activate them through [schema evolution](docs/schema_evolution.md).
- Numeric-safe class and object name addressing is documented in
  [docs/name_addressing.md](docs/name_addressing.md).
- Atomic RFC 6902 updates to raw object data are documented in
  [docs/object_data_json_patch.md](docs/object_data_json_patch.md).
- Full-system disaster-recovery behavior is documented in [docs/backup-restore.md](docs/backup-restore.md).
- A [ready-to-restore test corpus](test-corpora/README.md) provides 3,000 objects
  across twelve classes with schemas, permissions, relations and history.
- Optional PostgreSQL owner, migrator, and runtime privilege boundaries are
  documented in [docs/database_roles.md](docs/database_roles.md); the default
  topology retains one database login.
- Database pool sizing, observability, and load testing are documented in [docs/performance.md](docs/performance.md).
- Non-HTTP compatibility snapshots and policy are documented in
  [docs/operational_contracts.md](docs/operational_contracts.md).

### Production Behavior

- `swagger-ui` is enabled by default.
- To disable Swagger UI in production builds, build without default features (or without `swagger-ui`):
  - `cargo build --no-default-features`

### Container Networking Note

- The default client allowlist is loopback-only (`127.0.0.1,::1`).
- In containers, inbound clients usually do not appear as loopback, so requests may be rejected unless you set `HUBUUM_CLIENT_ALLOWLIST`.
- `HUBUUM_TRUST_IP_HEADERS` defaults to `false`; only enable it behind trusted reverse proxies.
- For local/dev container setups, `HUBUUM_CLIENT_ALLOWLIST=*` is common.
- For production, prefer explicit CIDRs/IPs instead of `*`.

### Resolving the Real Client IP Behind a Proxy

The client IP used for the allowlist, request logging, and login rate limiting is
resolved from the right of the `[X-Forwarded-For..., peer]` hop chain, so attacker-supplied
`X-Forwarded-For` values cannot be spoofed. Configure trust explicitly:

- `HUBUUM_TRUST_IP_HEADERS=true` is the master switch for honoring `X-Forwarded-For`.
- `HUBUUM_TRUSTED_PROXIES` (preferred): comma-separated proxy IPs/CIDRs. Hops in this set
  are skipped from the connection peer inward, and the first untrusted hop is taken as the
  client (e.g. `HUBUUM_TRUSTED_PROXIES=10.20.0.10,10.20.0.11`).
- List only the addresses of the reverse proxies themselves. Do not use broad private
  ranges such as `10.0.0.0/8` or `192.168.0.0/16`: every client in those ranges would be
  treated as a proxy and could spoof another source address. If the whole chain is inside
  the trusted set, Hubuum falls back to the connection peer address.
- `HUBUUM_TRUSTED_PROXY_HOPS` (fallback when no allowlist is set): the number of proxy
  hops in front of the server to skip from the right of the chain. A single reverse proxy
  in front of Hubuum uses `1`.
- If `HUBUUM_TRUST_IP_HEADERS=true` but neither of the above is set, forwarded headers are
  **ignored** and the connection peer address is used (forwarded values are never trusted
  blindly).

### Token Lifetime

- `HUBUUM_TOKEN_LIFETIME_HOURS` controls bearer token lifetime and defaults to `24`.
- `HUBUUM_MAX_TOKEN_LIFETIME_HOURS` bounds explicitly requested expirations and
  defaults to `8760` (365 days). It must be at least the default lifetime.
- When a token request omits `expires_at`, Hubuum stores `issued +` this default
  as the token's explicit expiry and returns it with the raw token.
- Explicit expirations must be later than issuance and no later than `issued +`
  the configured maximum lifetime.
- Clients can discover the effective default without authentication at
  `GET /api/v1/config` under
  `authentication.default_token_lifetime_hours`; the same object exposes
  `authentication.max_token_lifetime_hours`.
- Expired token rows are retained for `HUBUUM_TOKEN_RETENTION_DAYS` (default `30`)
  and then deleted automatically in bounded batches.
- `HUBUUM_TOKEN_RETENTION_PURGE_ENABLED` enables the cleanup worker and defaults
  to `true`.
- `HUBUUM_TOKEN_RETENTION_PURGE_INTERVAL_SECONDS` (default `3600`) and
  `HUBUUM_TOKEN_RETENTION_PURGE_BATCH_SIZE` (default `1000`) control its cadence
  and batch size. The batch size must be at least `10`.

### Observability

Hubuum writes newline-delimited JSON logs. Set `HUBUUM_LOG_LEVEL` to control verbosity; see
[docs/logging.md](docs/logging.md) for fields, request correlation, authorization events, and
`jq` recipes.

Optional OpenTelemetry tracing exports a bounded span catalog through OTLP/HTTP
over verified HTTPS. See [docs/tracing.md](docs/tracing.md) for configuration,
propagation, sampling, TLS, security, and failure behavior.

### Login Rate Limiting

Login throttling tracks an account across networks, the username and IP pair,
the IP address, and the subnet. Repeated network-specific lockouts double in
duration up to the configured maximum. Each account-wide lockout lasts the
base duration. Use shared Valkey state for deployments with multiple replicas.

- `HUBUUM_LOGIN_RATE_LIMIT_ENABLED` master switch for login throttling; defaults to `true`.
- `HUBUUM_LOGIN_RATE_LIMIT_MAX_ATTEMPTS` max failed attempts per `(username, IP)` per window; defaults to `5`.
- `HUBUUM_LOGIN_RATE_LIMIT_MAX_ATTEMPTS_PER_ACCOUNT` defaults to `20` across all networks (`0` disables this scope).
- `HUBUUM_LOGIN_RATE_LIMIT_MAX_ATTEMPTS_PER_IP` max failed attempts per client IP per window; defaults to `20` (`0` disables this scope).
- `HUBUUM_LOGIN_RATE_LIMIT_MAX_ATTEMPTS_PER_SUBNET` max failed attempts per client subnet per window; defaults to `100` (`0` disables this scope).
- `HUBUUM_LOGIN_RATE_LIMIT_WINDOW_SECONDS` sliding window in seconds; defaults to `300`.
- `HUBUUM_LOGIN_RATE_LIMIT_BACKOFF_BASE_SECONDS` first lockout duration in seconds; defaults to `300`.
- `HUBUUM_LOGIN_RATE_LIMIT_BACKOFF_MAX_SECONDS` maximum lockout duration in seconds; defaults to `86400`.
- `HUBUUM_LOGIN_RATE_LIMIT_SUBNET_PREFIX_V4` IPv4 prefix length for subnet aggregation; defaults to `24`.
- `HUBUUM_LOGIN_RATE_LIMIT_SUBNET_PREFIX_V6` IPv6 prefix length for subnet aggregation; defaults to `64`.
- `HUBUUM_LOGIN_RATE_LIMIT_BACKEND` selects local `memory` (default) or shared `valkey` state.
- `HUBUUM_LOGIN_RATE_LIMIT_VALKEY_URL` configures the shared Valkey/Redis service when selected.

Accurate throttling behind a reverse proxy depends on correct client-IP resolution; see
[Resolving the Real Client IP Behind a Proxy](#resolving-the-real-client-ip-behind-a-proxy).

For the full model (scopes, backoff, client-IP resolution, and the admin endpoints for
inspecting and releasing throttled scopes), see [docs/login_rate_limiting.md](docs/login_rate_limiting.md).

### Token Hash Key

- `HUBUUM_TOKEN_HASH_KEY` remains the compatible single-key configuration.
- Online rotation uses `HUBUUM_TOKEN_HASH_ACTIVE_KEY_ID`,
  `HUBUUM_TOKEN_HASH_PREVIOUS_KEY_IDS`, and one secret named
  `HUBUUM_TOKEN_HASH_KEY_<ID>` per configured ID.
- Set `HUBUUM_REQUIRE_STABLE_TOKEN_HASH_KEY=true` to reject startup instead of
  generating an ephemeral key when stable material is absent.
- If unset, Hubuum generates an ephemeral in-memory key at startup and logs a warning.
- With an ephemeral key, all existing bearer tokens become invalid after each restart.
- Keys must contain at least 32 bytes. IDs, staged rollout, mounted-file paths,
  rollback, and retirement checks are described in
  [Secret Sources](docs/secret_sources.md).

### Container Image

- The default container tags include both TLS backends and allow runtime selection with `HUBUUM_TLS_BACKEND`.
- The default image can also run without TLS if no certificate and key are configured.

### Configuration Reference

The server and administrator support CLI options and environment configuration. Credentials
can also come from mounted files using `--secret-source file` and
`--secret-file-root DIRECTORY` (or `HUBUUM_SECRET_SOURCE` and
`HUBUUM_SECRET_FILE_ROOT`). Environment-backed secrets remain the default.
[Secret Sources](docs/secret_sources.md) documents precedence, supported
credentials, rotation, and server/admin deployment examples for both database
role modes.

- The canonical environment-variable reference lives in [docs/quick_start.md](docs/quick_start.md).
- Task-worker and async export-template tuning settings are documented there alongside the core server, DB, auth, and TLS settings.

### Deployment

- Single-host Docker/Podman Compose deployment scripts are documented in [docs/deployment.md](docs/deployment.md).
- Multi-replica topology and upgrade sequencing are documented in [docs/distributed_deployment.md](docs/distributed_deployment.md).
- The scripts support all-in-one frontend/backend installs, backend-only installs, managed Postgres, and an existing external Postgres URL.
- All-in-one installs expose both frontend and backend API hostnames; browser frontend flows can still use the frontend BFF routes.
- Published container images are used by default; local repository cloning/building is opt-in for source builds.
- Curl-style install, update, stop, and uninstall flows are supported; systemd service installation is opt-in.

## Development

Build the workspace with Cargo:

```sh
cargo build --all-features --locked
```

Repository tooling requires Python 3.11 or newer, selected as `python3` on `PATH`,
with no third-party Python packages. The local test environment is configured
through `.env`:

```sh
source .env && ./run_tests.sh
cargo clippy --all-targets -- -D warnings
cargo fmt --all -- --check
```

See [docs/development.md](docs/development.md) for database setup, Git hooks, and the full
development workflow.

## Releases

Recent published releases:

| Release | Date | Highlights |
| --- | --- | --- |
| [0.0.27](https://github.com/hubuum/hubuum/releases/tag/v0.0.27) | 2026-12-15 | Restores independent object collections. Populated classes can move without transferring their objects. Requires an offline migration. |
| [0.0.26](https://github.com/hubuum/hubuum/releases/tag/v0.0.26) | 2026-12-15 | Enforces class ownership, verifies remote PostgreSQL connections, limits exports and fixes permission filters and relation paging. Requires an offline migration. |
| [0.0.25](https://github.com/hubuum/hubuum/releases/tag/v0.0.25) | 2026-12-09 | Adds Keycloak and OAuth sign-in, delegated Keycloak access, and verified provider and authorization changes. Requires an offline migration and upgrades to administrator clients and external storage adapters. |
| [0.0.24](https://github.com/hubuum/hubuum/releases/tag/v0.0.24) | 2026-12-08 | Encrypts queued import credentials, isolates template rendering, adds startup validation and enables TLS 1.3 on OpenSSL listeners. Tightens task, group and import permissions. |
| [0.0.23](https://github.com/hubuum/hubuum/releases/tag/v0.0.23) | 2026-11-21 | Updates HTTP and SMTP dependencies and the single-host container images. Adds runtime controls for operational policies and requires an offline database migration. |
| [0.0.22](https://github.com/hubuum/hubuum/releases/tag/v0.0.22) | 2026-11-09 | Adds audited, revision-checked runtime settings for pagination, query observations, authentication providers, and authorization. Clients discover editable fields, types, limits, explanations, and enum help from the server. Requires a migration, coordinated process upgrades, and migration away from the legacy query-observation endpoints; advances the storage SDK source contract to 0.7. |
| [0.0.21](https://github.com/hubuum/hubuum/releases/tag/v0.0.21) | 2026-10-26 | Adds bounded field discovery and asynchronous schema suggestions with policy presets and sampled replay. Streams backup/restore through disk spools, moves computed read repair to durable workers, and fixes deletion contention with those workers. Requires migrations, writable temporary storage, and clients that recognize profiling tasks; advances the storage SDK to 0.6. |
| [0.0.20](https://github.com/hubuum/hubuum/releases/tag/v0.0.20) | 2026-10-22 | Adds rotating interactive sessions, credential provenance and source history, historical object populations, relationships and computed values, directional relation labels, and shared query-observation controls. Requires an offline migration and upgraded clients; introduces backup format 10. |
| [0.0.19](https://github.com/hubuum/hubuum/releases/tag/v0.0.19) | 2026-10-13 | Adds successful-login notifications, query usage declarations and bounded PostgreSQL index preparation, and relation-aware audit timelines. Improves search performance and memory filtering. Introduces backup format 9 and breaking login, event-reader, and storage SDK requirements. |
| [0.0.18](https://github.com/hubuum/hubuum/releases/tag/v0.0.18) | 2026-10-06 | Adds collection-owned webhook setup, permitted sink discovery, and explicit shared-sink grants. Binds credentials to destinations, introduces backup format 8, and fixes single-host migration profiles and versioned monitoring links. Requires an offline migration. |
| [0.0.17](https://github.com/hubuum/hubuum/releases/tag/v0.0.17) | 2026-10-04 | Adds configurable webhooks, system notifications, operator monitoring, and versioned documentation. Requires an offline migration; introduces backup format 7, storage SDK 0.4, and Treetop 0.1. |
| [0.0.16](https://github.com/hubuum/hubuum/releases/tag/v0.0.16) | 2026-09-22 | Requires fresh password approval for credential management. Adds resource-aware task discovery, an operations dashboard, tested alerts and runbooks, and system CA trust for SMTP. Includes two migrations and breaking API and storage SDK changes. |
| [0.0.15](https://github.com/hubuum/hubuum/releases/tag/v0.0.15) | 2026-09-15 | Adds staged schema evolution, detailed impact and HTML repair reports, task cancellation, and execution limits. Hardens external authorization, schema validation, and event delivery. Introduces backup format 6 and new migrations. |
| [0.0.14](https://github.com/hubuum/hubuum/releases/tag/v0.0.14) | 2026-09-10 | Keeps subsequent backups restorable after restoring without history. Makes memory backup and restore preserve resource state, retained history, and task artifacts. Retains backup format 5. |
| [0.0.13](https://github.com/hubuum/hubuum/releases/tag/v0.0.13) | 2026-09-09 | Fixes full-restore coordination with live servers and preserves JSON `null` during PostgreSQL restores. Existing format 5 backups remain compatible. |
| [0.0.12](https://github.com/hubuum/hubuum/releases/tag/v0.0.12) | 2026-09-08 | Adds OpenTelemetry tracing, mounted-file secrets, token hash key rotation, backup verification, optional split database roles, and isolated template and restore execution. Includes breaking deployment and resource-limit changes. |
| [0.0.11](https://github.com/hubuum/hubuum/releases/tag/v0.0.11) | 2026-08-30 | Adds the experimental memory storage backend and a coordinated public storage adapter SDK, with bounded authorization queries. |

### Upgrading to 0.0.27

- Stop all writers, including workers and restore executors. Take a database
  snapshot and save the configuration and keys. Follow the
  [offline upgrade](docs/deployment.md#independent-object-collections) with
  v0.0.27 `hubuum-admin --migrate` and start matching binaries. On a single
  host, use the [v0.0.27 updater](docs/deployment.md#updates).
- If you are starting from v0.0.25, use the v0.0.27 administrator
  directly without installing v0.0.26. Review the
  [other v0.0.26 changes](https://github.com/hubuum/hubuum/releases/tag/v0.0.26),
  including remote PostgreSQL certificate verification.
- To create an object outside its class collection, grant `CreateObject` on
  the class and the destination. Moving the class does not transfer objects.
  Deleting the class still deletes all its objects across collections.
- To return to v0.0.26, restore the pre-upgrade snapshot and configuration.
  This loses writes made after the snapshot.

### Upgrading from 0.0.25 to 0.0.26

- Schedule downtime and save the deployment files, keys and image references.
  Stop all writers, including restore executors. Run the
  [ownership check](docs/deployment.md#check-class-ownership-before-upgrading)
  and reconcile any mismatches. In v0.0.26 only empty classes can move.
- Configure trusted certificates and matching hostnames for remote PostgreSQL
  connections, including migrations and restores. Use direct HTTPS for
  Treetop outside loopback.
- Pin single-host installs to an explicit server tag or image digest. For
  the first upgrade, [run the updater from v0.0.26](https://hubuum.github.io/hubuum/v0.0.26/deployment/#updates)
  to refresh the configuration. For other deployments, migrate once and
  start matching API and worker binaries.
- Review the [release notes](https://github.com/hubuum/hubuum/releases/tag/v0.0.26)
  for export limits, automatic CSV escaping, import scopes and JSON filter limits.
- On a database upgraded only to the published v0.0.26 release, follow the
  [v0.0.26 rollback procedure](https://hubuum.github.io/hubuum/v0.0.26/deployment/#revert-class-ownership-for-v0025)
  to return to v0.0.25 without losing writes made since the upgrade.
- **Keep v0.0.25 offline on a Project 3 database.** For [independent object collections](docs/deployment.md#independent-object-collections),
  use the target build's embedded migrator and retain a matching backup for recovery.

### Upgrading from 0.0.24 to 0.0.25

Schedule downtime for the external authentication migration. Back up the
database and deployment configuration, stop the API and workers, migrate and
reconcile role grants, then start matching binaries. Administrator clients use
verified candidates to change providers or authorization. External storage
adapters move from SDK 0.7 to 0.11. Follow the [operator upgrade steps](docs/authentication/security_review.md)
and the [adapter upgrade guide](docs/storage_adapter_sdk.md#upgrading-from-07-to-011).

### Upgrading from 0.0.23 to 0.0.24

- Drain queued imports that contain credentials. Provision the shared runtime
  encryption key before restarting any replica. The single-host installer
  generates and preserves this key. Run `hubuum-server --validate` for each role.
- Verify that the template worker can start its operating-system sandbox.
  Linux requires seccomp, macOS requires sandbox access, and Windows requires
  AppContainer access and a writable profile for the service account.
- Use an authorized unscoped credential for cross-principal task management.
  Read group membership as an administrator or member of the group. Give import
  users read access to the collection and class selectors their imports use.
- Review credentialed remote-target URLs. Use literal query parameter names,
  keep template expressions in values, and check the approved path prefix.
  Pass external scraper networks to the installer with `--metrics-allow-cidr`.
  Clients connecting to the OpenSSL listener must support TLS 1.2 or later
  with a supported cipher suite. Upgrade clients limited to CBC or static RSA.

See the [v0.0.24 changelog](CHANGELOG.md#0024---2026-12-08) for security fixes
and the full upgrade notes.

### Upgrading from 0.0.22 to 0.0.23

- Stop API and worker replicas and take a database snapshot. Run the matching
  `hubuum-admin --migrate`, then start the 0.0.23 processes. To roll back,
  restore the pre-upgrade snapshot before starting 0.0.22.
- Give each worker its own bind address and port or network namespace. Workers
  now open an HTTP listener even when metrics are disabled.
- Update administrator clients with closed enums to accept the new runtime
  policy groups and effect values. Backup, query-usage analysis, and schema
  administration require an unscoped administrator token.
- Existing single-host installations retain their saved image references. Pass
  the desired dependency images explicitly when refreshing an installation. See
  the [single-host deployment options](docs/deployment.md)
  and the [runtime policy upgrade guide](docs/runtime_settings.md#upgrade-and-rollback).

Before upgrading from `0.0.21` to `0.0.22`:

- Review existing export templates with MiniJinja 3.1. Fuel now covers data
  processing, allocations, and filter work as well as instructions; reduce large
  workloads or review and increase `HUBUUM_EXPORT_TEMPLATE_FUEL` when needed.
  Check rendered output for upstream escaping, ordering, and null/undefined
  handling changes. See [render guards](docs/export_api.md#render-guards-and-cleanup).
- Apply the runtime-settings migration with matching `hubuum-admin --migrate`.
  Upgrade every API, worker, and restore-executor process together before changing
  runtime settings. The migration imports existing query-observation overrides;
  old replicas do not follow subsequent runtime-setting changes.
- Provision a local password-capable administrator before changing authentication
  providers or authorization. Runtime LDAP credentials require
  `HUBUUM_RUNTIME_SETTINGS_ENCRYPTION_KEY_REF`; retain referenced encryption keys
  while stored credentials depend on them. Provider changes require the dedicated
  validation and connection-preflight workflow. See
  [runtime settings](docs/runtime_settings.md).
- Update query-observation clients: the old `/api/v1/admin/query-observations`
  routes and `query_observations.runtime_override` configuration field are removed.
  Discover groups through `/api/v1/admin/runtime-settings/schema` and send explicit
  revisions with updates. Read ownership, revision, and replica application status
  from the runtime-settings responses. Review conflicts instead of replaying edits.
- Check that `HUBUUM_DEFAULT_PAGE_LIMIT` is between 1 and 4,294,967,295 and does
  not exceed `HUBUUM_MAX_PAGE_LIMIT`. Update dashboards that filter on the removed
  `query_observation_control` or `set_query_observation_control` storage-operation
  labels to use the new runtime-settings operations.
- External storage adapters must update all ten SDK dependencies to `0.7.0`
  together and implement the audited runtime-settings capability and notification
  topic. See the [0.7 migration guide](docs/storage_adapter_sdk.md#upgrading-from-06-to-07).
- Installations that applied workload-capacity or data-lifecycle project migrations
  must remain on `project/workload-lifecycle`; this stable release cannot downgrade
  those databases or backups. See the
  [project separation guidance](docs/development.md#separating-project-3-from-main).

When upgrading from before `0.0.21`, also follow its requirements:

- Apply the restore-chunk, computed-read-repair, schema-profiling, and computed-history deletion-lock migrations
  with matching `hubuum-admin --migrate` and reconcile database role grants.
  Schedule a quiet period: task-history scans and lock waits have bounded
  timeouts, and a timeout requires resolving contention before retrying.
- Upgrade all API, worker, and restore-executor processes before accepting
  profiling requests or staging new restores. Upgrade clients that use closed
  task-kind enums to recognize `schema_profiling`, including subscription filters.
  Keep at least one task worker enabled to persist computed read repairs.
- Provision writable temporary disk space at `TMPDIR` (normally `/tmp`) for
  backup and restore spools; refresh existing installer configuration or mounts.
  Administrator verification and piped restore input now obey
  `--restore-max-upload-bytes`. Increase it explicitly for larger artifacts.
- Backup format 10 is unchanged, and formats 6–10 remain readable. Old restore
  executors cannot read new chunked stages; complete or expire stages before
  rolling back their migration. Rolling back profiling removes its tasks and reports.
- Schema suggestions describe an authorized sample, never update classes
  automatically, and expire after 24 hours. Review the candidate, stage a schema
  revision, and analyze whole-class impact before activation.
- When upgrading adapters from before SDK 0.6, also apply the
  [0.5](docs/storage_adapter_sdk.md#upgrading-from-04-to-05) and
  [0.6](docs/storage_adapter_sdk.md#upgrading-from-05-to-06) migration guides.

When upgrading from before `0.0.20`, also follow its requirements:

- **Schedule downtime.** Stop all old API, worker, and restore-executor writers,
  take a PostgreSQL snapshot, then apply migrations and database role grants with
  matching `hubuum-admin`. Start matching server, administrator, and template-worker
  binaries. The single-host updater detects the offline migration; it does not
  create the snapshot. Recovery requires restoring that snapshot with old binaries.
- **Upgrade authentication consumers together.** `/api/v0/auth` is removed. Use
  `/api/v1/auth` and the new session-aware frontend and SDKs; clear old BFF sessions
  and sign in again. PATs remain independent of interactive session rotation.
  Configure access, idle, and absolute lifetimes in the
  [interactive-session settings](docs/auth_model.md#interactive-sessions).
- Backups emit format 10; formats 6 through 9 remain accepted. Upgrade the restore
  executor before creating or restoring new backups. Existing session credentials
  are never included in logical backups.
- Review template output when upgrading to MiniJinja 3: sequence/map display and
  arithmetic now follow Jinja2 more closely. The curated `tojson` filter continues
  to produce compact JSON. Builds with `permissions-treetop` require Rust 1.93.1
  or newer and target the Treetop 0.2 client contract.
- Custom storage adapters must implement the new authentication, credential
  activity, history, and relation-label capabilities described in [CHANGELOG.md](CHANGELOG.md).

When upgrading from older releases, also follow their requirements:

- Read the target release's upgrade notes in [CHANGELOG.md](CHANGELOG.md).
  Version `0.0.19` disables native HTTP/2 in TLS builds as well. Configure direct
  clients to use HTTP/1.1, or terminate HTTP/2 at a reverse proxy with HTTP/1.1
  upstream connections.
  CI certifies the adjacent stable upgrade and its declared recovery procedure.
- Apply the query usage declaration and resource migrations with `hubuum-admin --migrate`
  and reconcile database role grants before starting matching `0.0.19` binaries.
  PostgreSQL index preparation is optional and runs separately through
  `hubuum-admin --reconcile-query-usage`; see [query usage](docs/query_usage.md).
- **Breaking login compatibility:** replace empty or whitespace-only local account
  names by creating nonblank accounts and reassigning their group memberships before
  retiring the old accounts. Correct provider-managed names at the identity provider.
  See [username requirements](docs/auth_model.md#username-requirements).
- Upgrade strict event readers before enabling `authentication.succeeded` events.
  Older servers cannot read the new event catalog entry. Preserve a pre-upgrade
  backup and matching binaries; downgrade requires a compatible reader or restoring
  that backup, losing later writes. See [login events](docs/events.md#successful-login-notifications).
- Version `0.0.19` introduced backup format 9; formats 6, 7, and 8 remain accepted and restore without
  query usage declarations. Upgrade all API, worker, and restore-executor processes
  before producing new backups. Older servers cannot restore format 9.
- Storage adapters must implement `QueryUsageStorage`, preserve declarations in
  logical backups, and atomically persist login subjects with both login and token
  lifecycle events. Update exhaustive event catalog matches and subscription filters
  for the new entries and subject predicates.
- **Upgrading from 0.0.17 requires downtime.** Stop every API, worker, and restore
  executor, take a PostgreSQL snapshot with all writers stopped, then apply
  `2026-10-05-000001_collection_event_sinks` and reconcile role grants. Start
  matching server, administrator, and template worker binaries.
  The single-host updater uses `hubuum-admin --migration-mode` to select this
  offline sequence; take the snapshot before invoking it.
- **Binary-only rollback to 0.0.17 is unsupported.** Restore the pre-upgrade
  database snapshot before starting matching old binaries. Recovery loses writes
  made after the snapshot. Keep the old binaries, credentials, and snapshot
  until the upgrade is accepted. See [upgrade and recovery](docs/events.md#upgrade-and-rollback).
- Collection integration setup requires `ManageEventSubscription` and `ReadAudit`.
  Shared global sinks need an explicit grant for each collection; existing
  collection/sink relationships receive grants during migration. Grants do not
  inherit. Credential-bearing webhooks and static headers require a fixed
  `destination_url` or `url_secret_ref`; subscription routing cannot redirect them.
  Collection-owned integrations survive the creator losing access, and
  related-collection deliveries omit resource snapshots.
- Storage adapter implementations must support sink ownership, direct grants,
  authorization, and configuration revisions in delivery claims.
- When upgrading from before `0.0.17`, also apply its webhook-notification
  migration, accept nullable collection IDs in system delivery health, and
  follow its storage SDK and Treetop migration requirements below.
- Upgrade all nine storage adapter SDK crates together to `0.4.0`, implement
  the new adapter capabilities, and use Utoipa 6 for schema composition. Treetop
  installations must upgrade REST and policy bundles to 0.1 and rebuild/re-sign
  format 2 bundles. See [SDK migration](docs/storage_adapter_sdk.md#upgrading-from-03-to-04)
  and [Treetop migration](docs/treetop/README.md#upgrading-to-treetop-01).
- Deployments upgrading from before `0.0.16` must first adopt its credential
  approval and task-discovery requirements. Update credential-management clients
  to obtain a single-use approval and send `X-Hubuum-Credential-Approval`.
  Follow the [client guide](docs/credential_approvals.md) and each intervening
  release's migration and backup requirements.
- When upgrading from before `0.0.15`, update clients that change schema policy
  on nonempty classes to stage a revision, request impact analysis, and explicitly
  activate it. Review the
  [JSON Schema limits](docs/json_schema_validation.md) for unsupported schemas
  and work budgets. Restart string-sorted pagination after upgrading.
- Treetop deployments upgrading from before `0.0.15` must add `CancelTask`
  policies. Review the external authorization query limits and storage SDK `0.3`
  changes in the changelog.
  Repository tooling now requires Python 3.11 or newer.
- Set matching backup and execution limits on API, worker, and administrator
  processes. Backups default to a 256 MiB byte ceiling and 1,000,000 captured rows;
  provision resources before raising these limits.

Full release notes are maintained in [CHANGELOG.md](CHANGELOG.md). Pushing an annotated
`vX.Y.Z` tag for a commit that has passed CI on `main` publishes a GitHub Release with
native archives, SHA-256 checksums, SBOMs, provenance attestations, and versioned
multi-architecture container images.
Maintainer instructions are in [docs/releasing.md](docs/releasing.md).

Every release must update this README with the new version and release date, pinned
container example, release links and highlights, and any changed installation or
upgrade requirements. Include these updates in the release preparation pull request.

## License

Hubuum is available under the [MIT License](LICENSE).

[^1]: Hubuum is probably a loanword from Akkadian.
[^2]: [JSON schema](https://json-schema.org) is a powerful tool for validating the structure of JSON data. It allows you to define the expected format of your data, including required fields, data types, and constraints on values.
