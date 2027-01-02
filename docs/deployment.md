# Single-Host Container Deployment

For multiple API or worker replicas, one-shot migrations, and optional shared
login throttling, see [Distributed Deployment](distributed_deployment.md).

Hubuum can be installed on one host with Docker Compose or rootful Podman Compose. The installer uses published container images by default and can deploy either:

- `all`: backend API, frontend, Caddy, Postgres, and Valkey.
- `backend`: backend API, Caddy, and Postgres.

Both modes can also use an existing Postgres server instead of creating a Postgres container.

## Requirements

- Linux host with inbound TCP `80` and `443` open.
- DNS for the selected hostnames pointing at the host.
- `openssl` and either Docker with the Docker Compose plugin or rootful Podman with `podman compose`.
- `git` is only required when using `--build-from-source`.
- Run the script as `root` or through `sudo`.
- Rootless Podman is not supported by this installer because Caddy binds privileged host ports `80` and `443`.

## Container Engine

By default, the installer auto-detects a compose engine:

- Docker Compose is preferred when both Docker and Podman are available.
- Podman Compose is used when Docker Compose is unavailable.
- Use `--engine docker` or `--engine podman` to force one engine.

Podman support is intended for rootful installs only.

## All-In-One

Download the installer from the server release you are deploying. These
examples pin the server and management scripts to **v0.0.27**. Set
`FRONTEND_TAG` to a published tag from the
[frontend compatibility matrix](https://hubuum.github.io/hubuum-frontend/compatibility/)
before running an all-in-one example.

```bash
curl --fail --location --output install-single-host.sh \
  https://raw.githubusercontent.com/hubuum/hubuum/v0.0.27/scripts/install-single-host.sh
sudo bash ./install-single-host.sh \
  --web hubuum.example.com \
  --api hubuum-api.example.com \
  --email admin@example.com \
  --script-ref v0.0.27 \
  --server-tag v0.0.27 \
  --frontend-tag "$FRONTEND_TAG"
```

Use the same downloaded installer for the variations below. For an existing
installation, read [Updates](#updates) before running an installer or updater.

This creates `/opt/hubuum` by default, generates `/opt/hubuum/.env`, writes `compose.yml` and `Caddyfile`, pulls published images, and starts the stack.

The installer stores the runtime encryption key in the mode-0600 deployment
`.env` and supplies it to both backend replicas. Back up this file securely
alongside database backups. Refreshes and recreations retain the active key
and older keys used to decrypt stored credentials.

### HTTP Availability Model

Single-host installations run a primary and standby backend behind Caddy. The
primary retains the default `all` runtime role, including background workers;
the standby uses the HTTP-only `api` role. All-mode installations likewise run
two frontend containers. Caddy actively checks backend `/readyz` and frontend
HTTP health, excludes unavailable replicas, and retries connection failures
against a healthy replica.

A Caddy reload can interrupt an existing connection. Retry read-only probes
when appropriate; do not replay writes without checking whether they succeeded.
The proxy and Compose health checks run every five seconds. See the
[rollout verification notes](contributing/deployment-verification.md) for the
availability test's guarantees and limits.

The frontend BFF reaches the backend through a private Caddy listener, so it
uses the same readiness-aware backend pool as direct API traffic. All-mode
installs also use the bundled Valkey service for shared backend login throttling
across the two API replicas.

This removes planned HTTP interruption during rolling-compatible updates. It
does not provide host, Caddy, PostgreSQL, or Valkey high availability because
those components still have one instance on the same machine. Background work
also pauses while the primary is replaced. Database migrations must remain
compatible with the old application version for the duration of the rolling
update; a migration that blocks application queries can still cause request
latency even though an HTTP replica remains online.

Whether an upgrade can roll depends on its pending migrations. The
v0.0.26 ownership change, the v0.0.27 restoration of
[independent object collections](#independent-object-collections) and
[shared task acknowledgements](#shared-task-acknowledgements) require downtime.

The standby owns its own database pool and application memory. Capacity-plan
external PostgreSQL servers for both API pools, the primary's task-lease
connection, migration/administration work, and operational headroom. See
[Distributed Deployment](distributed_deployment.md#capacity-planning) for the
connection-budget formula.

Runtime metrics are also process-local. `/metrics` targets the worker-enabled
primary, while `/metrics/standby` targets the HTTP-only standby; scrape both as
separate Prometheus targets. They intentionally do not fail over to one another,
because doing so would mix independent counters and produce invalid rates.
Caddy only forwards those paths to clients inside `--metrics-allow-cidr`
(default: the container bridge subnet), so an external Prometheus must be
listed explicitly and every other client receives `404`. Separate multiple CIDRs
with commas. Updates preserve this setting. The generated API proxy also
suppresses runtime-selected scrape paths for clients outside those networks.
The allowlist uses Caddy's immediate connection peer. If another proxy or
port forwarder rewrites client addresses, enforce the scraper allowlist there
and configure Caddy to accept only the dedicated scraper peer. The bundled
Prometheus scrapes each API container directly.

The installer also creates an empty `/opt/hubuum/auth.toml` for local-only
authentication. This empty placeholder is mode `0644` so the non-root API can
read it. Before adding provider credentials, apply the protected ownership and
permissions described below. Use `--auth-config` to point the deployment at an
existing external-auth TOML file instead.

By default, the installer starts the stack directly with Compose. Pass `--systemd` to also write `/etc/systemd/system/hubuum.service`, enable it, and start the stack through that unit.

New image-based installs require `--server-tag`, `--tag` or `--backend-image`.
Specify both component tags for a released deployment. An unspecified frontend
still defaults to `main`. Use `--tag main` for development. The installer and
updater reject both `latest` and untagged server images, which implicitly select
`latest`. Supply an explicit tag or digest. To repair a saved untagged image,
pass `--server-tag` with the target release when updating.

### Optional monitoring

Add `--monitoring` during installation, or run
`sudo /opt/hubuum/update-single-host.sh --monitoring` to enable Prometheus and
Grafana later. Caddy serves `/grafana/` and `/prometheus/` on the frontend domain
in `all` mode, or the API domain in `backend` mode. This works with each
shared-host routing mode. Grafana has its own login; Prometheus uses a separate
Caddy password gate. Both have generated credentials in the root-readable
`.env`, private container ports, persistent volumes and pinned images.

The [shared operator package](../observability/README.md) documents credential
retrieval, seven dashboards, SLOs, limits, notifications and a walkthrough.
The installer loads those same dashboards and rules for both process targets;
distributed deployments can consume the files directly or through Prometheus
Operator. Updates preserve credentials and data, stop/uninstall preserve volumes,
and explicit `--purge` removes them. External monitoring is needed to report a
complete host outage independently.

### Choosing Image Tags

Always choose versions explicitly for a released deployment. Use `--tag`
to select a shared tag, or `--server-tag` and `--frontend-tag` to choose each
independently. `--backend-tag` is an alias for `--server-tag`.

```bash
# Follow development builds for both applications.
sudo bash ./install-single-host.sh \
  --web hubuum.example.com \
  --api hubuum-api.example.com \
  --email admin@example.com \
  --tag main

# Pin a compatible server and frontend pair.
sudo bash ./install-single-host.sh \
  --web hubuum.example.com \
  --api hubuum-api.example.com \
  --email admin@example.com \
  --server-tag v0.0.27 \
  --frontend-tag "$FRONTEND_TAG"
```

Per-application tags override `--tag` regardless of argument order. Explicit
`--backend-image` and `--frontend-image` references take precedence over tag
options for their application. Otherwise, tag options retain the configured
image repository, including a custom registry, and replace its tag or digest.

The resulting image references are saved as `BACKEND_IMAGE` and
`FRONTEND_IMAGE` in `.env`. Re-running either script without tag options keeps
those choices, including installations previously configured to follow `main`.
Both applications publish `main` for development builds. Use a version tag
for a release or an image reference with `@sha256:...` for immutable contents.
The installer and updater reject the server tag `latest`.

For a versioned server tag, the installer defaults to management scripts from
that release. An explicit `--script-ref` or `--script-base-url` overrides the
installer default. The [updater](#updates) uses the selected server release.
For source builds, select code with `--backend-ref` and `--frontend-ref`.

## Frontend BFF And Public API

All-in-one installs expose both public hostnames:

- `--web` serves the frontend.
- `--api` serves the backend API directly for integrations and API users.

The frontend is still configured as a BFF-style service. Browser clients call frontend-owned routes such as `/_hubuum-bff/auth/login` and `/_hubuum-bff/hubuum/api/v1/...`; the frontend reaches the backend over the private compose network with:

```env
BACKEND_BASE_URL=http://caddy:8081
```

The private Caddy listener load-balances both ready API replicas. Backend bearer
tokens remain server-side for frontend browser flows, while the backend API is
still publicly available on the API hostname.

## Shared Host Routing

You can use the same DNS name and public `80`/`443` ports for both frontend and API by setting `--web` and `--api` to the same hostname. In that case, choose an explicit routing mode:

```bash
sudo bash ./install-single-host.sh \
  --server-tag v0.0.27 --frontend-tag "$FRONTEND_TAG" \
  --web hubuum.example.com \
  --api hubuum.example.com \
  --shared-host-routing direct \
  --email admin@example.com
```

Modes:

- `direct`: sends backend-owned paths such as `/api/v0...`, `/api/v1...`, `/api-doc...`, and `/swagger-ui...` through one load-balanced backend handler, routes `/metrics` and `/metrics/standby` to stable process targets, and sends everything else to the frontend. This is the recommended shared-host mode now that frontend-owned BFF routes live under `/_hubuum-bff/...`.
- `prefixed`: exposes the backend under `/hubuum-api/`, including stable `/hubuum-api/metrics` and `/hubuum-api/metrics/standby` process targets, and sends everything else to the frontend. This is useful if you want to avoid exposing backend routes at their native paths.
- `bff`: sends all traffic to the frontend. The backend is not directly exposed by Caddy in this mode; use it only when frontend proxy coverage is the intended public API surface.

The frontend makes shared-host deployments easier by keeping internal/BFF routes under `/_hubuum-bff/...`, which does not collide with direct backend routes like `/api/v1/...`.

## Curl Install

The installer is self-contained enough to run directly from the repository:

```bash
curl -fsSL https://raw.githubusercontent.com/hubuum/hubuum/v0.0.27/scripts/install-single-host.sh \
  | sudo bash -s -- \
      --script-ref v0.0.27 --server-tag v0.0.27 --frontend-tag "$FRONTEND_TAG" \
      --web hubuum.example.com \
      --api hubuum-api.example.com \
      --email admin@example.com
```

Use a branch, tag, commit SHA, or PR ref by changing the raw GitHub URL. Pass the same ref with `--script-ref` so the installed management helpers come from the same source:

```bash
REF=v0.0.27
curl -fsSL "https://raw.githubusercontent.com/hubuum/hubuum/${REF}/scripts/install-single-host.sh" \
  | sudo bash -s -- \
      --script-ref "${REF}" --server-tag v0.0.27 --frontend-tag "$FRONTEND_TAG" \
      --web hubuum.example.com \
      --api hubuum-api.example.com \
      --email admin@example.com
```

Examples:

- Branch: `REF=my-feature-branch`
- Tag: `REF=v0.1.0`
- Commit: `REF=1a2b3c4d5e6f...`
- Pull request head: `REF=refs/pull/123/head`

For pull requests from forks, GitHub may not expose package/image changes yet; use `--build-from-source` when you need to test code from that PR rather than published images.

The script installs management helpers into the install directory:

- `install-single-host.sh`
- `update-single-host.sh`
- `single-host-rollout.sh`
- `stop-single-host.sh`
- `uninstall-single-host.sh`

## Backend Only

```bash
sudo ./scripts/install-backend.sh \
  --server-tag v0.0.27 \
  --api hubuum-api.example.com \
  --email admin@example.com
```

Equivalent explicit form:

```bash
sudo bash ./install-single-host.sh \
  --server-tag v0.0.27 \
  --mode backend \
  --api hubuum-api.example.com \
  --email admin@example.com
```

## Existing Postgres

Pass `--database-url` to skip the managed Postgres container. These examples
use `sslmode=verify-full`, supported from v0.0.26. Set `FRONTEND_TAG` to
a compatible frontend release and use the matching server installer.

```bash
SERVER_TAG=v0.0.27
curl --fail --location --output install-single-host.sh \
  "https://raw.githubusercontent.com/hubuum/hubuum/$SERVER_TAG/scripts/install-single-host.sh"
```

For the default single-role topology, use one database URL.

```bash
sudo bash ./install-single-host.sh \
  --server-tag "$SERVER_TAG" --frontend-tag "$FRONTEND_TAG" \
  --web hubuum.example.com \
  --api hubuum-api.example.com \
  --email admin@example.com \
  --database-url 'postgres://hubuum:secret@postgres.example.com:5432/hubuum?sslmode=verify-full'
```

To isolate the runtime credential, opt into split roles and provide both URLs.

```bash
sudo bash ./install-single-host.sh \
  --server-tag "$SERVER_TAG" --frontend-tag "$FRONTEND_TAG" \
  --web hubuum.example.com \
  --api hubuum-api.example.com \
  --email admin@example.com \
  --database-role-mode split \
  --database-url 'postgres://hubuum_runtime:runtime-secret@postgres.example.com:5432/hubuum?sslmode=verify-full' \
  --migration-database-url 'postgres://hubuum_migrator:migration-secret@postgres.example.com:5432/hubuum?sslmode=verify-full'
```

For split mode, the runtime and migration identities must be provisioned before
installation. The migration URL is injected only into the transient migration
container and the isolated restore executor; API and worker containers receive
only the runtime URL. See
[PostgreSQL Database Roles](database_roles.md) for the required grants,
managed-service workflow, and upgrade diagnostics.

For remote databases, the runtime, migration and restore connections require
TLS and verify both the server certificate and hostname. This applies to
`sslmode=verify-full`, `require`, `prefer` and URLs without an explicit mode.
There is no fallback to plaintext. For `localhost` and loopback IPs an omitted
mode selects plaintext. `sslmode=disable` explicitly selects plaintext, including
for the managed PostgreSQL container on the private single-host network.
A configuration refresh updates matching legacy managed URLs automatically.
Review any custom database URLs before upgrading.

The runtime uses the platform trust store. Migrations and restores use libpq
with `verify-full` and default to `sslrootcert=system` (libpq 16 or newer).
For a private CA, mount a PEM bundle and set `PGSSLROOTCERT` to its path in
every database client container, including the migrator and restore executor.
Runtime bundles must be regular files no larger than 4 MiB.

The database must already exist and be reachable from containers on the host. Avoid `localhost` in the URL unless Postgres is inside the same container; from a container, `localhost` means the API container itself.

## External Authentication Configuration

For deployment-owned LDAP, pass an absolute TOML file path with `--auth-config`.
For runtime-managed LDAP, OIDC, OAuth and hosted browser routing, follow
[Authentication setup](authentication/index.md#configure-the-deployment).

```bash
sudo bash ./install-single-host.sh \
  --server-tag v0.0.27 --frontend-tag "$FRONTEND_TAG" \
  --web hubuum.example.com \
  --api hubuum-api.example.com \
  --email admin@example.com \
  --auth-config /etc/hubuum/auth.toml
```

The installer validates that the file exists and is readable, records its
absolute host path in `/opt/hubuum/.env`, and bind-mounts it read-only as
`/etc/hubuum/auth.toml` in the API container. The container receives
`HUBUUM_AUTH_CONFIG_PATH=/etc/hubuum/auth.toml` automatically. The file is not
copied into the installation directory.

Provider files must be readable by the API process inside the container. The
standard image uses UID/GID `10001:10001`; keep root ownership and grant that
group read access before adding credentials. For example:

```bash
sudo install -o root -g 10001 -m 0640 auth.toml /etc/hubuum/auth.toml
```

For a custom image, use its configured process group instead of `10001`. The
installer preserves the contents and permissions of existing provider files;
it only repairs permissions on its own empty local-only placeholder.

Re-running the installer without `--auth-config` preserves the stored host
path. To use a different file while updating, pass it to the update helper:

```bash
cd /opt/hubuum
sudo ./update-single-host.sh --auth-config /etc/hubuum/auth-next.toml
```

The update helper validates and persists the new path before rolling both API
containers. Editing the currently mounted host file still requires the API
containers to be replaced because auth-provider configuration is loaded at
startup. Run `update-single-host.sh` without `--auth-config` to roll them after
such an edit.

See [LDAP authentication](external_auth.md) for the TOML schema and directory examples.

## Source Builds

The installer does not clone repositories by default. Use `--build-from-source` only when you need to build local images from Git refs that are not available as published container images:

```bash
sudo bash ./install-single-host.sh \
  --web hubuum.example.com \
  --api hubuum-api.example.com \
  --email admin@example.com \
  --build-from-source \
  --backend-ref main \
  --frontend-ref main
```

In source-build mode, the installer clones the repositories under `/opt/hubuum/src` and builds `local/hubuum-api:single-host` and `local/hubuum-web:single-host`.

## Service Management

Systemd service management is opt-in. Install with `--systemd` to manage the stack with systemd:

```bash
sudo systemctl status hubuum
sudo systemctl restart hubuum
sudo systemctl stop hubuum
sudo systemctl start hubuum
```

The containers use `restart: unless-stopped`; a systemd unit adds an explicit
host-boot contract. It runs `compose up -d` on start and `compose down` on stop
from the install directory. An explicit `systemctl restart` therefore restarts
the entire stack and is not the zero-downtime update path; use
`update-single-host.sh` for application updates.

Use `--service-name NAME` to install the unit under a different name. Without `--systemd`, manage the stack directly with Compose.

## Updates

For a versioned server image, `update-single-host.sh` downloads and runs
`scripts/install-single-host.sh --refresh-config` from the **server release
tag**, even for a frontend-only change. The installer checks the helper
digests before replacing scripts and regenerating the deployment. A failed
download or checksum stops the update before it pulls images or runs migrations.
For independent verification of the installer itself, pass
`--installer-sha256 HEX` with a digest obtained through a trusted channel.
A tag alone does not guarantee immutable contents.

**First upgrade from an older updater.** Stop all writers and back up the
database before [upgrading to v0.0.27](#independent-object-collections).
Keep the previous deployment files, image references, keys and configuration
in a secure location. Download and inspect the
updater from the exact target server tag. This updater runs the matching
installer in refresh mode and preserves operator settings. Set `FRONTEND_TAG`
to a compatible published tag. For a backend-only
installation, omit `--frontend-tag`.

```bash
SERVER_TAG=v0.0.27
curl --fail --location --output update-single-host.sh \
  "https://raw.githubusercontent.com/hubuum/hubuum/$SERVER_TAG/scripts/update-single-host.sh"
sudo bash ./update-single-host.sh --dir /opt/hubuum \
  --server-tag "$SERVER_TAG" --frontend-tag "$FRONTEND_TAG"
```

This also replaces the legacy updater. Older updaters may reuse a saved
script ref even when you change the server tag. For subsequent upgrades run
the installed updater with the target tags. Running it without arguments
refreshes the saved versions.

### Project 3 workload lifecycle

Project 3 adds **one offline migration** to the `main` schema.
`2026-12-29-000001_workload_lifecycle` (Diesel version `20261229000001`)
includes task admission and scheduling, artifact storage, deletion recovery,
history, archive retrieval and lifecycle delivery. The migrations already on
`main`, including class ownership, independent object collections and shared
task acknowledgements, keep their original versions.

The protected control schema records the dataset that supplied each
retired hot version. Signed control recovery on that dataset allows a new,
authorized reader to open its archived copy. Logical replacement creates a
new dataset, even if restored collection IDs match. Keep the protected
control schema and its matching recovery material with the database.

The migration sets a two-second lock timeout and a 600-second statement
timeout for the transaction. The statement timeout applies to each SQL
command sent separately. Allow additional time for the migrator's backfills.

Use a fresh database or a supported `main` database. **Earlier Project 3
development databases cannot upgrade in place.** Recreate disposable test
databases from a clean `main` baseline. If a development database holds data
you need, keep it offline with its matching binaries, backups, recovery
repository and keys. Plan recovery before replacing anything. Never change
Diesel migration records, apply individual project SQL sections or discard
a newer deletion decision to make an older snapshot usable.

1. Drain and stop all writers, including API replicas, workers, restore
   executors and administrative jobs. Keep the previous binaries, configuration
   and credentials. Take a verified PostgreSQL snapshot and preserve any
   independent recovery material, keys and managed artifacts.
2. For split roles, reconcile owner permissions first so the owner can create
   the protected control schema. Run the target build's `hubuum-admin --migrate`
   once with migration credentials. Allow time for history scans, indexes and
   [identity backfill](logical_identity.md#upgrade-and-backup-compatibility).
3. Keep writers offline until the migrator finishes the resumable backfills and
   grant reconciliation. After an interruption, resolve the cause and rerun
   the same command. Start only matching binaries and verify readiness.

If recovery is needed, keep writers stopped. Restoring the pre-upgrade snapshot
loses subsequent writes. Preserve the latest independent authority and follow
[deletion recovery](deletion_recovery.md) before exposing restored data. Where
retained evidence requires the new schema, roll forward with matching binaries.
There is no supported per-feature downgrade.

Receipt protection requires [explicit activation](task_retention.md#upgrade-and-activation).
The reverse migration refuses to discard retained delivery acknowledgements.
The upgrade does not enable live lifecycle delivery, public gap review,
catch-up or production history expiry.

### Shared task acknowledgements

Migration `2026-12-16-000001_task_acknowledgements` requires an **offline
upgrade** from v0.0.27. The previous API and worker refuse to start when
they find the new migration version. Plan a maintenance window.

1. Stop all writers, including API replicas, workers and restore executors.
2. Take a PostgreSQL snapshot and retain the previous binaries, credentials
   and configuration. The updater does not take the snapshot for you.
3. Run the new `hubuum-admin --migrate` and restart only matching binaries.
   Existing tasks start unacknowledged.

The [Project 3 migration](#project-3-workload-lifecycle) preserves the original
task timestamps during authorized identity backfill and shared review. Keep
writers offline until the target build's migration command completes.

To return to v0.0.27 after upgrading only shared task acknowledgements, stop
all writers and restore the pre-upgrade snapshot before restarting the
previous release. **Restoring the snapshot discards all subsequent writes.**

### Independent object collections

For v0.0.27 and Project 3 builds, stop all writers, including workers
and restore executors. Back up PostgreSQL, the configuration
and the independent recovery repository together. For a Project 3 target,
check the [supported upgrade paths](#project-3-workload-lifecycle) first.
Run the **target build's** `hubuum-admin --migrate` and restart only
matching binaries. Upgrading from v0.0.26 removes the constraint that forced
objects into the class collection. Both original deletion cascades remain.

A direct upgrade from v0.0.25 or earlier preserves existing objects even
when their owners differ from the class owner. The embedded runner installs
and removes the temporary v0.0.26 constraint in one transaction, omitting
validation of that superseded rule. A standalone Diesel migration run or
an intermediate v0.0.26 installation would still validate it. Leave the
objects in their original collections.

To return to a published v0.0.26 installation, stop writers and restore
its pre-upgrade database and matching configuration. This discards
subsequent writes. For a project installation, follow the
[restore procedure](backup-restore.md) with matching binaries and preserve
the independent deletion authority. The older `--revert-class-ownership`
command rejects the newer migration history.

### Check class ownership before upgrading

This check applies only when **targeting v0.0.26**. For newer builds follow
[independent object collections](#independent-object-collections) instead.

The `2026-12-12-000001_class_ownership` migration is **offline**. Plan for
downtime. The updater checks the target server’s migration mode and stops
the managed API replicas, workers and restore executor before migrating.
Stop any additional writers and migration jobs yourself. This change adds a
unique index and a foreign key. It leaves stored rows in place.

Before migration, run this read-only query as a database owner. The expected
result is zero rows.

```sql
SELECT c.id AS class_id, c.collection_id AS class_collection,
       o.collection_id AS object_collection, count(*) AS object_count
FROM hubuumobject o
JOIN hubuumclass c ON c.id = o.hubuum_class_id
WHERE o.collection_id <> c.collection_id
GROUP BY c.id, c.collection_id, o.collection_id;
```

If rows appear, pause the upgrade. Review ownership and permissions with the
affected collection owners and reconcile the records under maintenance
before retrying. The migration refuses inconsistent data and never transfers
objects automatically. Allow time for an index build and constraint validation.

### Revert only the class ownership migration

Use this procedure only for the published v0.0.26 schema whose migration
history ends at `20261212000001`. After [independent object collections](#independent-object-collections)
are installed, use the matching backup and restore procedure above.
**Do not start v0.0.25 on a Project 3 database.**
A failed ownership check rolls back the whole migration. If the migration
never committed, skip the revert and verify the schema before retrying.

1. Stop all writers, including other deployments, restore executors and
   migration jobs. Leave PostgreSQL running. Keep the **new** deployment
   configuration and image selected until the command succeeds.
2. Run `hubuum-admin --revert-class-ownership` from the release that added
   the migration with the normal migration credentials. On a single host
   using Docker Compose, run the following from the installation directory.

   ```bash
   sudo docker compose --env-file .env -f compose.yml stop --timeout 75 \
     hubuum-api hubuum-api-standby hubuum-restore-executor
   sudo docker compose --env-file .env -f compose.yml --profile administration \
     run --rm --no-deps -T hubuum-migrate --revert-class-ownership
   ```

3. Keep writers stopped until the schema matches your selected build.
   Reapply the migration before restarting v0.0.26.
   For full recovery, follow the [restore procedure](backup-restore.md)
   and preserve the independent deletion authority.
4. If the command fails, keep writers stopped. Check the migration history
   and use a matching release. Never edit the migration table manually.

The command requires the exact migration history through
`20261212000001`. Diesel removes only the ownership foreign key, its
supporting index and that migration’s record in one transaction. This
preserves application writes made after the upgrade. The command refuses
an incomplete history, a repeat invocation or a database with later
migrations. It does not reverse earlier offline changes.

### Run an update

```bash
cd /opt/hubuum
sudo ./update-single-host.sh
```

Use the same tag options to override and save the image choices for this and
future updates:

```bash
# Select the compatible server and frontend releases explicitly.
sudo ./update-single-host.sh --server-tag v0.0.27 --frontend-tag "$FRONTEND_TAG"

# Pin only the server; keep the saved frontend choice.
sudo ./update-single-host.sh --server-tag v0.0.27

# Follow server development builds while keeping the frontend on stable releases.
sudo ./update-single-host.sh --tag main --frontend-tag "$FRONTEND_TAG"
```

For image-based installs, the update command pulls the latest configured
images. For source-build installs, it fetches the source checkouts and rebuilds
the local app images. Existing `.env` values, including operator-added
settings, are preserved except for explicit overrides; defaults introduced by a newer installer are appended
only when their keys are missing. On an established rolling installation, it
then queries the candidate's `hubuum-admin --migration-mode`. A failed or
unrecognized preflight stops the update before application processes are stopped.
The candidate must support this command (0.0.17 or newer).

Before migrating a running deployment and before reporting success, the updater
uses host `curl` to reach Caddy through `127.0.0.1` on ports 80 and 443. It
uses the configured hostname for HTTP and TLS, bypasses proxies, and verifies
the certificate with the host's trust settings. Port 80 must redirect to the
same HTTPS URL. In all mode the web root must serve a page or redirect (such as
a 307 to login). In backend mode the API's `/healthz` must return 200. When
recovering stopped containers, the final check still runs. A failed final
check exits with an error after the rollout has taken place.

If the check fails, compare the reported Caddy IP and published ports with the
host's forwarding rules. On rootful Podman with nftables, inspect
`nft -n -a list table inet netavark` for an earlier rule sending port 80 or
443 to a previous container IP. The updater leaves firewall changes to the
operator. When changing networking packages that use a different rule format,
stop Caddy in a maintenance window and verify its old port mappings have been
removed before installing the new packages. A separate client-side HTTPS
monitor can also check public DNS and external firewall reachability.

### Upgrade to v0.0.20

Wait until both server v0.0.20 and the compatible frontend v0.0.22 are published.
The frontend does not publish a `latest` image tag. Select the two versioned tags
explicitly; changing only the backend leaves older frontends unable to sign in.

1. Stop all API, worker, and restore-executor writers and take a PostgreSQL
   snapshot. Retain the previous binaries and credentials for recovery.
2. Run the installed updater with `--server-tag v0.0.20 --frontend-tag v0.0.22`.
   It refreshes deployment files from the saved management-script ref and asks
   the candidate for its migration mode. The interactive-session migration
   selects the offline path, which stops managed writers before migrations.
3. Reconcile grants for externally managed split database roles. The managed
   PostgreSQL stack handles its role setup through the migration helper.
4. Clear existing BFF sessions and sign in again. Upgrade SDK and CLI consumers
   to versions that support `/api/v1/auth`; old authentication routes are removed.

The updater does not create the database snapshot. A failed offline migration
leaves old writers stopped; fix forward or restore the snapshot before restarting
old binaries. Existing updater scripts from v0.0.19 already support this path.
To change a pinned management-script ref, rerun the v0.0.20 installer with
`--script-ref v0.0.20`; image tag options alone do not change that ref.

### Upgrade from v0.0.17 to v0.0.18

Schedule downtime for `2026-10-05-000001_collection_event_sinks`:

1. Stop all API, worker, and restore-executor writers.
2. Take a PostgreSQL snapshot and retain matching v0.0.17 binaries and credentials.
3. Re-run the v0.0.18 installer with `--dir /opt/hubuum --script-ref v0.0.18
   --server-tag v0.0.18 --frontend-tag v0.0.19`, or apply the migration with
   the matching `hubuum-admin --migrate`. Reconcile grants when using split
   database roles.
4. Start matching v0.0.18 server, worker, and restore-executor processes; check
   readiness and integration configuration before resuming writes.

The updater's migration preflight selects the offline path and leaves older
processes stopped if migration fails. It **does not take the PostgreSQL snapshot**.
Binary-only rollback is unsupported. To recover v0.0.17, stop the candidate and
restore the pre-upgrade snapshot with matching older binaries; later writes are
lost. Server v0.0.18 emits backup format 8 and accepts formats 6 and 7. An older
server cannot restore format 8. See [event migrations](events.md#upgrade-and-rollback)
and [backup compatibility](backup-restore.md).

The v0.0.16 to v0.0.17 transition also requires downtime and a pre-upgrade
PostgreSQL snapshot. Follow that release's
[upgrade instructions](https://hubuum.github.io/hubuum/v0.0.17/events/#upgrade-and-rollback)
before proceeding to v0.0.18. Do not apply historical rolling-upgrade instructions
to either offline transition.

### Rolling-compatible upgrades

With no pending offline migration, it performs the rolling sequence:

1. Stop the all-role primary gracefully while the API-only standby continues
   serving HTTP. This drains old-version workers before schema migration.
2. Run embedded database migrations as a one-shot command. If migration fails,
   restart the unchanged primary.
3. Replace the primary backend, wait for `/readyz`, reload Caddy, and wait for
   its passive upstream failure state to clear.
4. Replace the HTTP-only backend standby and the frontend standby in all mode,
   wait for their health checks, then reload Caddy.
5. Replace the primary frontend in all mode and reload Caddy once more after it
   is healthy.

If a previous attempt left a primary unhealthy while its standby is healthy,
the next run recovers and reloads that primary before touching the only usable
standby. The helper also starts a missing or stopped managed PostgreSQL or
Valkey service without recreating an existing infrastructure container.

Caddy, PostgreSQL, and Valkey remain running throughout this sequence. Newly
pulled images for those infrastructure services are not activated by the
rolling application update; schedule a maintenance window when those services
themselves need replacement. A changed generated Caddyfile is applied by the
normal Caddy reload in the rolling sequence.

Pass `--auth-config /absolute/host/path.toml` to change the read-only external
authentication file as part of the same update and rolling replacement.

Updates use Compose directly even when the optional systemd unit exists. The
unit remains active and continues to provide the host-boot and explicit-stop
contract; it is not restarted during an application rollout.

Older installations can use a current copy of either the installer or updater,
with or without tag options. Their existing full image references need no
conversion: omitting tag options preserves the saved images, while explicit
tag options replace the selected tags. Both scripts refresh the installed
management helpers and generate the current Compose and Caddy configuration,
including standby services for installations that predate rolling updates.

If the installed updater predates these options or automatic configuration
refresh, use the pinned installer to refresh the scripts and saved configuration:

```bash
curl -fsSL https://raw.githubusercontent.com/hubuum/hubuum/v0.0.27/scripts/install-single-host.sh \
  | sudo bash -s -- --dir /opt/hubuum --script-ref v0.0.27
```

Add per-application tag options to change saved image choices after reviewing
the upgrade requirements. The refreshed updater reads management scripts from
the selected server release for versioned tags, including when the saved
script ref points at another release. The updater
stops if configuration refresh fails to provide the required services.

See [rollout verification](contributing/deployment-verification.md) for the
historical adoption scenarios and adjacent-release checks. Those checks are
scoped to each release's migration mode and documented recovery procedure.

### Re-running The Installer To Update

The installer is idempotent and doubles as an in-place updater. Re-running it against an existing install directory reuses the configuration recorded in `.env` (mode, hostnames, email, images, refs, ports, network subnet, container engine, and systemd service name) and preserves generated secrets and the managed database, so you only need to pass the arguments you want to change:

```bash
# Pull the latest configured images and apply any changed configuration in place.
curl -fsSL https://raw.githubusercontent.com/hubuum/hubuum/v0.0.27/scripts/install-single-host.sh \
  | sudo bash -s -- --dir /opt/hubuum --script-ref v0.0.27

# Change a single setting (for example, pin a new backend image) and reuse the rest.
sudo ./install-single-host.sh --server-tag v0.0.27 --frontend-tag "$FRONTEND_TAG"
```

Any value passed explicitly on the command line overrides the stored one;
everything else is taken from the existing `.env`. Migration preflight selects
an offline or rolling application update. Infrastructure-container changes
remain pending until the operator schedules their replacement.

## Stop And Uninstall

Stop the stack:

```bash
cd /opt/hubuum
sudo ./stop-single-host.sh
```

Equivalent direct form:

```bash
sudo ./install-single-host.sh --stop --dir /opt/hubuum
```

Uninstall stops the stack and removes the systemd unit if one exists. By default, it preserves `/opt/hubuum` and compose volumes:

```bash
cd /opt/hubuum
sudo ./uninstall-single-host.sh
```

Use `--purge` to also remove compose volumes and the install directory:

```bash
cd /opt/hubuum
sudo ./uninstall-single-host.sh --purge
```

## Parameters

Required:

- `--api`: public backend API hostname served by Caddy.
- `--api-port`: internal backend API listen port. Default: `8080`.
- `--email`: Let's Encrypt registration email.
- `--web`: public frontend hostname. Required only in `all` mode.

Common optional parameters:

- `--stop`: stop the installed stack and exit.
- `--uninstall`: stop the stack, remove the systemd unit if present, and exit.
- `--purge`: with `--uninstall`, also remove compose volumes and the install directory.
- `--dir`: install directory. Default: `/opt/hubuum`.
- `--mode`: `all` or `backend`. Default: `all`.
- `--database-url`: existing Postgres URL. If omitted, the installer creates a managed Postgres container.
- `--database-role-mode`: `single` (default) or `split`.
- `--migration-database-url`: privileged Postgres URL required with an external database only in split mode.
- `--auth-config`: absolute path to a host auth-provider TOML file. The API container mounts it read-only at `/etc/hubuum/auth.toml`.
- `--engine`: `auto`, `docker`, or `podman`. Default: `auto`.
- `--tag`: shared application image tag. Fresh install default: `main`; existing installs reuse saved images.
- `--server-tag` / `--backend-tag`: backend tag, overriding `--tag`.
- `--frontend-tag`: frontend tag, overriding `--tag`.
- `--backend-image` selects a full backend image reference with an explicit tag or digest and overrides tag options.
- `--frontend-image`: full frontend image reference, overriding tag options. Default: `ghcr.io/hubuum/hubuum-frontend:main`.
- `--postgres-image`: managed PostgreSQL image. Fresh installations use digest-pinned PostgreSQL 18.7 on Alpine 3.24.
- `--valkey-image`: frontend session/cache image. Fresh installations use digest-pinned Valkey 9.2.0 on Alpine.
- `--caddy-image`: reverse proxy image. Fresh installations use digest-pinned Caddy 2.11.9 on Alpine. To apply this pin to an existing installation, pass `--caddy-image docker.io/library/caddy:2.11.9-alpine@sha256:003a97808e781aa9f7e75cc2f43d34d461099031faf5e20faefb9f61126836f0` to the installer.
- `--network-subnet`: container bridge subnet and backend client allowlist. Default: `172.30.42.0/24`.
- `--metrics-allow-cidr`: client networks allowed to scrape `/metrics` through Caddy. Default: the container bridge subnet. Pass the Prometheus network explicitly to scrape from outside the host; all other clients receive `404`.
- `--shared-host-routing`: required when `--web` and `--api` are the same in `all` mode. Accepted values: `bff`, `direct`, `prefixed`.
- `--systemd`: install and enable a systemd service.
- `--service-name`: systemd service name. Default: `hubuum`.
- `--no-systemd`: skip systemd unit installation. This is the default.
- `--script-base-url`: base URL for downloading management scripts during curl-based installs.
- `--script-ref`: Git ref used to derive raw GitHub management script URLs.
- `--build-from-source`: clone repositories and build app images locally.
- `--backend-ref`: source build backend Git ref. Default: `main`.
- `--frontend-ref`: source build frontend Git ref. Default: `main`.
- `--recreate`: regenerate generated secrets. The managed Postgres password is preserved, because the existing database volume was initialized with it and rotating it would break authentication. To reset the database, uninstall with `--purge` first, then reinstall.
- `--no-pull`: skip pulling images before starting.

Managed PostgreSQL explicitly sets `PGDATA=/var/lib/postgresql/data`, matching
its named-volume mount. This preserves the existing layout when refreshing
configuration and avoids PostgreSQL 18's changed default data directory. It does
not perform PostgreSQL major-version upgrades; those still require migration.
The parent directory uses temporary storage to prevent PostgreSQL 18 from creating
an anonymous volume; database contents remain in the persistent named volume.
The restore executor has no HTTP listener, so its container health check measures
process liveness, not restore success or database readiness.

## Mounted Secret Files

The installer generates environment-backed configuration by default. Native
binaries and custom container deployments can instead select file-backed
credentials through `--secret-source file --secret-file-root DIRECTORY` or
the corresponding `HUBUUM_SECRET_SOURCE` and `HUBUUM_SECRET_FILE_ROOT` variables.
Both the server and administrator support the same file layout and explicit
URL overrides. See the complete [mounted-secret deployment example](secret_sources.md#single-role-deployment-example)
and [split-role mounts](secret_sources.md#split-role-mounts).

The installer does not provision secret files or mounts. Merely adding these
variables to a host `.env` file does not mount files or pass new variables into
an existing Compose service; configure each workload's container environment
and read-only mounts explicitly. Keep the migrator file isolated from API and
worker containers in split mode.

## Generated Environment

Backend:

- `HUBUUM_DATABASE_URL` and `DATABASE_URL`: Postgres connection URL.
- `HUBUUM_BIND_IP=0.0.0.0`
- `HUBUUM_BIND_PORT`: internal backend API listen port. Default: `8080`.
- `HUBUUM_LOG_LEVEL=info`
- `HUBUUM_TOKEN_HASH_KEY`: generated stable token hash key.
- `HUBUUM_REQUIRE_STABLE_TOKEN_HASH_KEY=true`: prevents accidental ephemeral
  startup. The generated installation remains in compatible single-key mode;
  convert it with the staged procedure in
  [Secret Sources](secret_sources.md#token-key-ring-rotation) when rotation is
  required.
- `HUBUUM_CLIENT_ALLOWLIST`: defaults to the container bridge subnet.
- `HUBUUM_TRUST_IP_HEADERS=false`
- `HUBUUM_TOKEN_LIFETIME_HOURS=24`
- `HUBUUM_MAX_TOKEN_LIFETIME_HOURS=8760`
- `HUBUUM_TOKEN_RETENTION_PURGE_ENABLED=true`
- `HUBUUM_TOKEN_RETENTION_DAYS=30`
- `HUBUUM_TOKEN_RETENTION_PURGE_INTERVAL_SECONDS=3600`
- `HUBUUM_TOKEN_RETENTION_PURGE_BATCH_SIZE=1000`
- `HUBUUM_LOGIN_RATE_LIMIT_MAX_ATTEMPTS=5`
- `HUBUUM_LOGIN_RATE_LIMIT_MAX_ATTEMPTS_PER_IP=0` and
  `HUBUUM_LOGIN_RATE_LIMIT_MAX_ATTEMPTS_PER_SUBNET=0`: the API sees every client
  through the shared Caddy/frontend address, so those scopes would turn one
  attacker's failures into a deployment-wide login lockout. Account-scoped
  throttling remains enabled.
- `HUBUUM_LOGIN_RATE_LIMIT_WINDOW_SECONDS=300`
- `HUBUUM_LOGIN_RATE_LIMIT_BACKEND`: `valkey` in all-in-one mode and `memory`
  in backend-only mode.
- `HUBUUM_LOGIN_RATE_LIMIT_VALKEY_URL=redis://valkey:6379/1`
- `HUBUUM_AUTH_CONFIG_HOST_PATH`: absolute source path on the container host.
- `HUBUUM_AUTH_CONFIG_PATH=/etc/hubuum/auth.toml`: read-only path inside the API container.

Frontend, all-in-one mode only:

- `BACKEND_BASE_URL=http://caddy:8081`: private readiness-aware API listener.
- `VALKEY_URL=redis://valkey:6379/0`
- `SESSION_TTL_SECONDS=28800`
- `SESSION_PREFIX=hubuum:sess:`
- `NEXT_PUBLIC_APP_NAME="Hubuum Console"`

The backend creates the initial admin user and group on first startup. The generated admin password is not logged; reset it with `hubuum-admin` in the API container after installation.

## Backup Spool Storage

Backup capture, upload validation, and restore replay require writable temporary
disk space for every artifact size. There is no in-memory size cutoff or
configurable spill threshold: spools are file-backed from creation, with buffered
reads and writes. The operating system may still cache file pages in memory.
On Linux, temporary files use `TMPDIR` when set and `/tmp` otherwise. This is
process-wide temporary storage, not a separate Hubuum spool-directory setting.

The single-host installer mounts the `backup_spool` named volume at
`/tmp` for API replicas, the migrator, and the restore executor; their root
filesystems remain read-only. This replaces the previous 16 MiB memory filesystem.
The named volume uses the container runtime's configured volume storage; it does
not provision a separate disk. Native administrator commands use the filesystem
backing their own temporary directory.
Refresh generated deployment files when upgrading. Custom read-only deployments
must provide writable disk storage for `TMPDIR` (normally `/tmp`). A memory
filesystem charges spool contents to container memory and defeats the memory
savings for large backups. Spool files remain private and are unlinked when
opened on supported platforms; sharing temporary storage does not expose their
contents through filenames.

To place spools on a dedicated host disk, mount that disk at a host path such as
`/srv/hubuum-spool`, then add a bind mount and `TMPDIR` to the existing service
configuration. This Compose fragment shows the API service:

```yaml
services:
  hubuum-api:
    environment:
      TMPDIR: /var/lib/hubuum/spool
    volumes:
      - type: bind
        source: /srv/hubuum-spool
        target: /var/lib/hubuum/spool
```

Pre-create the host directory and make it writable by the container user
(UID/GID `10001:10001` in the default image; account for user-namespace mappings
with rootless runtimes). Apply the same configuration to each API replica,
restore executor, and administrator container that performs backup or restore
work. Each host can use its own local spool disk; no shared filesystem is required.
For native commands, set `TMPDIR` to an existing writable directory on the desired
filesystem before starting `hubuum-admin`.

Allow space for simultaneous raw, canonical, and prepared spools, plus concurrent
backup/restore jobs. The per-document limits do not impose a total filesystem
quota. Private temporary files are removed automatically; durable staged restore
bytes reside in PostgreSQL and do not depend on sharing the local volume between
hosts. Apply migrations and upgrade restore executors before accepting new
chunked stages. Complete or expire these stages before rolling back.
