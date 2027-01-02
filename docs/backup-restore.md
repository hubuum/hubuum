# Backup and restore

For a small recovery exercise, use the [Atlas example backup](getting-started/example-dataset.md#restore-the-starting-point).
It restores the same four-class inventory used in tutorials. Its separate import
file adds that inventory through the normal merge API; the backup replaces all
application data.

Hubuum can create versioned full-system logical backups and perform a staged,
destructive system restore. Backup generation uses one PostgreSQL
`REPEATABLE READ` transaction with the shared deletion-authority lock, so every section in a document is
read from the same database snapshot.

Backup/restore is the disaster-recovery path: it preserves identifiers and
replaces the whole system. Export/import is the portable merge path for moving
selected collections or hosts while retaining the destination's existing data
and history.

Backup cancellation uses `POST /api/v1/tasks/{task_id}/cancel`. Incomplete
capture output is discarded and is never downloadable as a valid backup.
History-inclusive backups preserve cancellation intent, actor, terminal cause,
execution deadlines and remote dispatch evidence. These optional fields extend
the current logical format; older backups omit them and remain readable. Restore
validates supplied control metadata and rejects inconsistent task-kind or terminal
states. Restore confirmation itself is outside generic task cancellation.

## Backup API

Submit a full backup as an unscoped administrator:

```http
POST /api/v1/backups
Authorization: Bearer <admin-token>
Content-Type: application/json

{
  "include_history": true
}
```

`include_history` defaults to `true`. Set it to `false` only when the eventual
restore is intended to reset audit, task, delivery, and temporal history.

A history-free restore preserves resource revisions and starts a new temporal
timeline. Each live resource receives one system-attributed current snapshot
at the restore boundary; earlier versions remain omitted. The `create`
operation on that baseline means entry into the restored timeline, not the
resource's original creation. Subsequent default backups include these
snapshots and are restorable, including after further changes or deletions.

The response is a background task. Poll `GET /api/v1/backups/{task_id}` and,
after it succeeds, download `GET /api/v1/backups/{task_id}/output`. The output
response includes `Content-Length` and `Content-Digest` alongside the legacy
`Digest` and `X-Hubuum-Backup-SHA256` headers. Check the downloaded file's
length and SHA-256 before staging it for restore. Stored outputs are served
as attachments with `Cache-Control: no-store` and expire according to
`HUBUUM_BACKUP_OUTPUT_RETENTION_HOURS`.
See [download verification and retries](artifact_staging.md#integrity-and-downloads).

Full backups contain integration configuration but exclude password hashes,
authentication tokens, and token scopes. Passwords and tokens must be reset or
reissued after a restore. Environment-backed secret values are also outside the
database backup. Logical restore preserves the destination's runtime security
configuration, discards pending login interactions and destroys retained
upstream credentials. External users must sign in again.
[Provider setup](authentication/index.md).

The server writes format 12 and accepts formats 6 through 12. Upgrade restore
readers before producing format 12 backups. Format 12 carries retained export
artifacts in bounded frames. Restore verifies the frames and assigns new
physical artifact identities. Retained backup outputs are excluded.
[Artifact backup and restore](artifact_staging.md#backup-restore-and-upgrades)

Format 11 introduced stable logical resource, version, principal and task
identities. Older backups are upgraded during restore. Retained deletion or
deduplication evidence can require a backup with provable identity correspondence.
[Logical identity compatibility](logical_identity.md#upgrade-and-backup-compatibility)

Format 10 introduced authoritative shared computed-definition history.
For earlier backups, missing definition history starts at the restore boundary.
Formats 6 through 8 also lack query usage declarations. Restore backfills legacy
event defaults and sink grants where needed. Collection sink ownership, explicit
use grants, delivery policy, system subscriptions and terminal test deliveries
are preserved. Transient sink admission schedules reset on restore.

Logical restore discards pending event retention claims and their completion
receipts in the same transaction that replaces audit events. A worker must
claim eligible events again before purging them, even when a restored row
has the same numeric ID as an earlier claim. Restore also clears lifecycle
delivery reservations, gap slots and acknowledgement tokens. A new slot gets
a fresh gap ID and source generation. Treat earlier notification coverage as
unknown. Restoring audit events neither resends them nor proves delivery.
If replacement rolls back, the original claims and slots remain valid.

The format preserves
authoritative resource revisions, collection authorization-set revisions,
temporal-history revisions, and event before/after
revisions. It identifies sections by Hubuum resources rather than database
tables. State sections include identity scopes, groups, principals, users,
service accounts, memberships, collections, authorization state, hierarchy,
permission grants, classes, query usage declarations, computed-field definitions,
relations, objects, export templates, remote targets, event sinks, sink collection
grants, and event subscriptions. History sections describe resource history, terminal tasks and results, audit events,
and terminal event deliveries.

OIDC and OAuth identity scope rows include their non-secret identity namespace.
Before restoring those scopes, configure each destination binding with the source
scope name, provider kind and namespace. The destination provider ID can differ.
Restore rejects a browser scope if its source namespace is missing or differs
from the destination. Take a fresh backup on the source installation after
upgrading if an older backup contains browser scopes.

Schema state additionally includes retained revisions, active identities,
allocation and population state, and object validation evidence. History includes
schema lifecycle snapshots, including deleted classes. Restore checks these
references and projections before replacement and rechecks current successful
evidence against the document. It recreates enforced-schema revalidation tasks;
active leases, checkpoints, and impact proofs are not restored. See
[class schema evolution](schema_evolution.md).

Rows use the versioned logical vocabulary: `class_id`, `from_class_id`,
`from_object_id`, principal identifiers, permission-name arrays,
`history_entry_id`, and the temporal operations `create`, `update`, and
`delete`. Timestamp values are RFC 3339 UTC instants. The PostgreSQL adapter
privately maps these sections and fields to its tables, columns, and trigger
operation codes; another adapter must implement the same logical projection
without reproducing PostgreSQL names.

Restore rejects version 5 and older backups, unknown or incomplete sections,
malformed logical rows, invalid timestamps, and invalid, maximum, or
inconsistent revisions. Create a new backup after upgrading and before relying
on restore.

Both shared and personal computed-field definitions are preserved, including
personal ownership. With history included, `computed_field_history` also retains
complete shared sets, revision identities, enablement and validity intervals,
including deleted definitions. It excludes personal definitions and actor data;
restore validates unique identities, bounded definition sets, non-overlapping
intervals and agreement between open sets and current shared definitions.
Class computation state and object materializations remain
excluded as rebuildable caches; restore validates definitions and queues shared
class rebuild tasks. Personal values are evaluated when their owner reads an
object. The [functional corpus](https://github.com/hubuum/hubuum/blob/main/test-corpora/README.md#object-data-and-computed-fields)
includes verified restore examples for both scopes.

[Runtime settings](runtime_settings.md) and their audit records are deployment
configuration. Backups exclude them, and a restore leaves the target
deployment's runtime settings and history unchanged. Reapply runtime settings
explicitly after restoring into a new deployment.

The manifest does not carry partial-selection counts, import-planning
warnings, a collection scope, or an embedded import request.

Backups cannot be scoped and backup documents are not import requests. Use the
export/import workflow (with an import-compatible export template or adapter)
to build a portable `ImportRequest`, then submit it to `POST /api/v1/imports`
for an administrator-controlled merge. Import follows normal collision and
atomicity rules and does not erase the database or reset its history.

## Restore API

Full restore is deliberately separate from merge import. It replaces all
Hubuum application data.

First, stage and validate the exact bytes downloaded from the backup endpoint:

```http
POST /api/v1/restores
Authorization: Bearer <admin-token>
Content-Type: application/json

<complete BackupDocument JSON>
```

Staging returns the document SHA-256 and a restore capability. Hubuum stores
only a hash of that capability. Keep it available because the restore replaces
the administrator token used to stage the operation. Restore responses use
`Cache-Control: no-store` so clients and intermediaries do not retain the
capability or restore metadata.

Staging and validation do not enter maintenance mode or lock application data.

Using the staging administrator’s session, obtain a `confirm_restore`
[fresh authentication approval](credential_approvals.md) for the staged
restore ID and the complete confirmation body below. Use the administrator’s
local or LDAP password, or a fresh Keycloak browser interaction. Send the
approval with the administrator token, one-time capability, SHA-256 digest
and destructive phrase. Hubuum consumes the approval when it enters draining
maintenance.

```http
POST /api/v1/restores/{restore_id}/confirm
X-Hubuum-Credential-Approval: <fresh-confirm-restore-approval>
Authorization: Bearer <admin-token>
Content-Type: application/json

{
  "restore_capability": "<capability>",
  "sha256": "<sha256>",
  "confirmation": "REPLACE ALL HUBUUM DATA"
}
```

The endpoint commits draining maintenance and returns `202 Accepted` with
status `confirmed`. It does not perform privileged SQL. A separately deployed
`hubuum-admin --restore-executor` process, holding the database URL selected
for its single- or split-role topology, re-loads and revalidates the staged
bytes, waits for API and worker instances to drain, and applies the replacement
transaction.

Inspect validation, draining, or failure status by sending the capability in a
header:

```http
GET /api/v1/restores/{restore_id}/status
X-Hubuum-Restore-Capability: <capability>
```

Do not put the capability in a query string, where access logs could retain it.
Continue polling after confirmation. The status changes from `confirmed` to
`succeeded` or `failed`; successful and failed terminal rows contain no backup
document. A successful restore keeps its document-free receipt and capability
hash so the client whose administrator token was replaced can observe the
result. A later successful restore removes older receipts.

Deploy exactly one executor replica in ordinary operation. It exposes no HTTP
listener and accepts no request-provided SQL, identifier, or file path. Multiple
replicas are protected by the same database advisory lock, but a single replica
avoids redundant conflict logs. See
[PostgreSQL Database Roles](database_roles.md) for deployment isolation, threat
model, and role-topology choices.

## Admin CLI

Create a full backup:

```text
hubuum-admin --database-url "$HUBUUM_DATABASE_URL" --backup backup.json
```

The CLI writes an owner-only temporary file, synchronizes it, and atomically
replaces the destination. On Unix, it also synchronizes the destination
directory before reporting success.

History is included by default. Add `--backup-without-history` only to create a
backup whose eventual restore resets terminal task, audit, delivery, and
temporal history.

### Verify and rehearse recovery

Verify the artifact without a database connection before moving or archiving
it:

```text
hubuum-admin --verify-backup backup.json --json
```

This bounded, non-destructive check verifies the document version, SHA-256,
manifest counts and exclusions, required sections and seed rows, timestamp and
revision invariants, logical references, computed-field definitions, and JSON
Schema. Its versioned report contains only artifact metadata, counts, timings,
and results; it never includes backup rows, database URLs, tokens, or
credentials. A format-only success proves that the bytes are internally valid,
not that PostgreSQL can restore them.

For a real recovery rehearsal, create a new empty disposable PostgreSQL
database and let the candidate binary migrate, restore, and check it:

```text
createdb --maintenance-db="$POSTGRES_ADMIN_URL" hubuum_restore_drill
hubuum-admin \
  --verify-backup backup.json \
  --restore-test-database-url \
    'postgres://hubuum_restore_drill:.../hubuum_restore_drill' \
  --json
dropdb --maintenance-db="$POSTGRES_ADMIN_URL" hubuum_restore_drill
```

The restore-test login must be able to migrate and replace data in that one
database. The command refuses PostgreSQL maintenance databases, a database
containing any user object, and a target matching either configured Hubuum
database URL even when the usernames differ. It uses the production restore
validation and transaction path, checks storage readiness, and takes a second
logical snapshot. Authoritative state and retained history must match the
source, apart from the one documented `restore.succeeded` provenance event.
The JSON report includes the canonical state digest and comparison results. By
default the command resets the disposable database's `public` schema after
both successful and failed verification. The database itself remains the
caller's responsibility and should be dropped afterward.

Add `--keep-restore-test-database` when the restored API and worker must be
started for application-level smoke tests. That option deliberately leaves the
restored schema intact; delete the database after inspection. Password hashes,
tokens, and token scopes are excluded from backups, so reset an administrator
password and issue a new token before exercising authenticated endpoints.

## Existing deployment upgrade path

Treat a restorable backup as an upgrade prerequisite, especially when adopting
the split database roles described in
[PostgreSQL Database Roles](database_roles.md). Stop older producers, preserve
the database snapshot and independent control repository, and deploy matching
API, worker and restore binaries with the [Project 3 migration](deployment.md#project-3-workload-lifecycle)
and reconciled grants. Keep
the old binaries and a pre-upgrade backup. Use the updated reader for format 12
backups. Format 9 introduced portable query usage declarations. Reconcile
adapter-owned indexes on the restore target.
[Query usage recovery](query_usage.md#storage-and-recovery)

For upgrades from v0.0.24, follow the [external authentication migration steps](security_candidates.md#upgrade-and-recovery).
Check OIDC and OAuth identity namespaces at the destination before restoring browser identities.
When also crossing the collection integration update, stop all APIs, workers,
and restore executors and take a PostgreSQL snapshot before migration. Binary-only
rollback is unsupported: restore that snapshot and matching old binaries to recover,
losing writes made after the snapshot. Retain credentials and old binaries too.
See [the offline upgrade requirements](events.md#upgrade-and-rollback).

For older installations crossing the format 6 boundary, use this sequence:

1. While the existing release is healthy, stop new backup, restore, and import
   operations and create a backup with history. Retain the old binaries,
   credential, and artifact until the upgrade is accepted.
2. Verify and restore the artifact into an empty disposable database using the
   matching old release. Version 5 and older artifacts cannot be passed directly
   to the new format 6 restore executor. Older format migrations may require
   intermediate releases; no artifact conversion is provided.
3. Run the candidate migration against that disposable database, then start the
   candidate API and worker there. Verify login, representative reads, schema
   revalidation, audit history, and computed-field rebuilding. Create and verify
   a new format 6 backup, then remove the disposable database.
4. Confirm production maintenance is `normal` with no confirmed restore in
   flight. Drain old workers and run the one-shot migration before starting
   matching new API, worker, and isolated restore-executor binaries. Complete
   split-role adoption first if that optional topology is being introduced.
5. Keep restore confirmation blocked until the executor is healthy and the
   runtime privilege report passes. Create a format 6 backup after the upgrade.
   Retain the pre-upgrade release and artifact for recovery with that release;
   the new executor cannot restore the older artifact directly.

This is an application migration path, not an automatic database downgrade.
The adjacent release is certified only for its declared recovery procedure,
which may require restoring a pre-upgrade database snapshot, as documented in [Releasing Hubuum](releasing.md).

Restore always requires the explicit destructive phrase. Split mode also uses
the separate migration credential:

```text
hubuum-admin \
  --migration-database-url "$HUBUUM_MIGRATION_DATABASE_URL" \
  --restore backup.json \
  --restore-confirmation "REPLACE ALL HUBUUM DATA"
```

In the default single-role mode, omit `--migration-database-url`; the command
uses `HUBUUM_DATABASE_URL`. Split-role deployments use the privileged URL shown
above.

Each API process admits one restore upload per administrator and two in total.
It accepts up to four starts per administrator and 16 starts in a rolling
minute. A disconnected upload releases its active slot when validation stops.
The selected storage backend also enforces a shared limit of two unexpired
or confirmed stages per initiator and eight in total across replicas. A full
budget returns HTTP 429. An oversized declared or streamed body returns HTTP
413. Document parsing runs on a blocking worker.

On Unix, `--restore` also accepts FIFOs and shell process substitution. The
producer must close the stream: restore reads the complete document into
memory until EOF before validating or staging it. This preserves the CLI's
existing artifact-size behavior; it is not an incremental streaming restore.
`--verify-backup` continues to require a regular file and enforce its configured
size limit, so save streamed input to a file before using the verifier.

The CLI stages and confirms the document, then runs one executor iteration in
the same process. It appends the `restore.succeeded` provenance event on
success and rolls back to the old application data if validation, insertion,
or constraint checks fail. See
[PostgreSQL Database Roles](database_roles.md) for credential handling and
workload isolation.

## Configuration ownership

The startup configuration layer resolves environment values once and translates
them into consumer-owned `BackupSettings` and `RestoreSettings`. Runtime config
reports only the safe projections.

| Variable | Default | Purpose |
| -------- | ------- | ------- |
| `HUBUUM_BACKUP_OUTPUT_RETENTION_HOURS` | `24` | Hours a successful backup remains downloadable |
| `HUBUUM_BACKUP_MAX_ACTIVE_TASKS_PER_USER` | `1` | Maximum active backup tasks per administrator |
| `HUBUUM_BACKUP_MAX_OUTPUT_BYTES` | `268435456` | Maximum compact artifact and individual source-row size in bytes; also bounds retained logical row bytes during capture |
| `HUBUUM_BACKUP_MAX_CAPTURE_ROWS` | `1000000` | Maximum enumerated rows, including excluded active tasks and deliveries |
| `HUBUUM_EXPORT_OUTPUT_CLEANUP_INTERVAL_SECONDS` | `300` | Shared cleanup cadence for expired export and backup artifacts; the legacy name is retained for compatibility |
| `HUBUUM_RESTORE_STAGE_RETENTION_MINUTES` | `60` | Minutes a validated restore stage remains confirmable |
| `HUBUUM_RESTORE_MAX_UPLOAD_BYTES` | `268435456` | Maximum restore upload and `hubuum-admin --verify-backup` document size in bytes |

## Capture resource limits

Both storage backends receive validated byte and row budgets before enumeration.
Each projected row is measured through a bounded counting writer before it is
retained. The complete artifact, including metadata, section names, separators,
and manifest, is serialized through a bounded writer. Exceeding either budget
fails the backup with a size/resource-limit error; no partial artifact is stored
or written. Diagnostics include scanned rows and retained logical row counts and
bytes, without row contents.

PostgreSQL uses one repeatable-read snapshot transaction, holds the shared
deletion-authority lock through capture, and fetches one source
row at a time from cursors ordered by primary keys. Excluded history rows still
consume the work budget. At most one additional row is fetched to detect that
the row ceiling would be exceeded; that row is never retained. Eligibility uses indexed task/event lookups instead of
building full-table membership sets. Source JSON is truncated on the server
before transport, then checked before JSON parsing. A raw source row larger than
the byte budget is rejected even when removing private fields would make its
logical representation smaller.

The bounds describe logical bytes and row work, rather than a process RSS limit.
JSON trees, validation indexes, and the final artifact require additional memory
proportional to the admitted data. PostgreSQL can materialize one source row
before applying the transport bound; it never builds a table-sized JSON array.
The default ceiling remains 256 MiB. Raising it requires provisioning additional
memory for both backup and restore; external artifact storage and lifecycle
support above the ordinary ceiling remain tracked by
[#252](https://github.com/hubuum/hubuum/issues/252) and
[#366](https://github.com/hubuum/hubuum/issues/366).

`hubuum-admin --backup` and isolated verification recapture honor the same
variables. They also accept `--backup-max-output-bytes` and
`--backup-max-capture-rows`. Set the row limit high enough for retained history
and excluded operational rows. Configure `HUBUUM_RESTORE_MAX_UPLOAD_BYTES`
separately when verifying or restoring larger artifacts. Restart API and worker
processes together after changing deployment settings.

Streaming preserves the document's format, sections, fields, exclusions,
revision validation, and history semantics. PostgreSQL section arrays use
primary-key order instead of full serialized-row order. Memory membership sources
also use their stable composite key order. Offline output uses the
same compact JSON representation as API output. Whitespace and row order can
therefore differ from earlier artifacts; restore does not depend on either.

## SQL safety

Backup and restore values are always Diesel bind parameters, including uploaded
JSON bound as `jsonb`. The few statements that must format table or column
identifiers accept only identifiers from closed, compile-time lists; arbitrary
predicates and request-provided identifiers are not accepted.

## Benchmark dataset seeding

For manual and functional testing, download the committed
[comprehensive test corpus](https://github.com/hubuum/hubuum/blob/main/test-corpora/README.md) from the same branch or
release tag as the server. It is an ordinary full-system backup containing
3,000 objects, twelve classes with mixed schema policies, permission scenarios,
relations and retained history. Consumers can restore it directly without
running the generator.

The extended import graph can seed deterministic users, groups, memberships,
permissions, collections, classes, objects, relations, templates, remote
targets, event sinks, and subscriptions. That makes import a suitable setup
mechanism for a separate performance harness that varies dataset size,
principal count, and permission topology. Benchmark measurement should remain
separate from backup and restore code so setup cost is not mixed into query
latency.

## Retained credential approval evidence

Logical backup documents exclude approval records and their digests. Restore
preserves local approval evidence, invalidates every outstanding approval, and
includes the consumed restore approval in completion provenance. Previously
consumed approvals remain consumed. Normal audit history follows the existing
restore history policy.

These fresh-authentication requirements apply to the HTTP API used by frontend
and API CLI clients. The offline `hubuum-admin` recovery workflow continues to
use explicit privileged database credentials and its existing confirmation
checks; it does not depend on a live human API session during recovery.

## Operator monitoring

Use the [shared operator package](../observability/README.md) for Grafana dashboards,
Prometheus recording and alerting rules, SLO definitions and response runbooks.
The same assets work with the optional single-host stack, independently managed
Prometheus/Grafana installations, and Prometheus Operator. Pin the package to
your server release and scrape every process directly with deployment labels.
