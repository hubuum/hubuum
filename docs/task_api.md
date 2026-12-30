# Task API

The task API is the generic interface for long-running operations.

Imports, exports, backups, remote target invocations, and computed-field
rebuilds use the generic task lifecycle. Reindex tasks have server-owned
payloads and are created only through computed-field definition changes or the
class rebuild endpoint.

The current architecture is:

- generic task framework: task submission state, lifecycle, polling, and event history
- typed per-task-kind result tables: import results and export outputs live behind task-kind-specific endpoints rather than in a fully generic result table

Endpoints:

- `GET /api/v1/tasks`
- `GET /api/v1/tasks/{task_id}`
- `GET /api/v1/tasks/{task_id}/events`
- `POST /api/v1/tasks/{task_id}/cancel`
- `POST /api/v1/tasks/{task_id}/acknowledge`
- `POST /api/v1/tasks/acknowledge`

Authentication:

- Bearer token required

Access rules:

- the submitting user can view the task
- unscoped administrators can view any task under local authorization
- a scoped token can read only tasks submitted by its principal, subject to
  the configured policy backend and the separate restrictions on output downloads
- Schema validation requires administrator access. Schema profiling tasks
  follow the usual task visibility rules. Report access also requires the
  permissions described in [schema profiling](schema_profiling.md).

## Task kinds

Enabled task kinds:

- `import`
- `export`
- `backup`
- `reindex`
- `remote_call`
- `schema_validation`
- `schema_profiling`
- `archive_query`

The closed task vocabulary also includes `history_expiry` for the gated history
lifecycle foundation. Production workers do not claim it, and no public or
periodic producer submits it. See [history retention](history_retention.md).

Public task-producing endpoints today:

- `POST /api/v1/classes/{class_id}/schema/profiles` ([profiling options and reports](schema_profiling.md))
- `POST /api/v1/imports`
- `POST /api/v1/exports`
- `POST /api/v1/export-templates/{template_id}/exports`
- `POST /api/v1/archive-queries` ([collection archive queries](history_archive_reads.md))
- `POST /api/v1/backups`
- `POST /api/v1/remote-targets/{target_id}/invoke`
- `POST /api/v1/classes/{class_id}/computed-fields/rebuild`

## Recovering a submission

Import, export, template export, backup, remote invocation and schema profile
requests accept one optional `Idempotency-Key` header of 1–255 bytes. Archive
queries require a key. Save it before sending the request. On HTTP 202, save
the returned task UUID and the status URL in `Location`. A recognized retry
can return the same task.

If the outcome is uncertain, reuse the same key, principal and payload within
the receipt window. After retirement the key can start new work. Never replace
the key automatically after a conflict, an unverifiable legacy request or an
expired task. See the [receipt outcomes](lifecycle_task_policy_contract.md#receipt-outcomes-reviewed-for-512).
A server without protected receipts can also return an ordinary HTTP 409
without a machine-readable reason.

## Task timestamps

Interpret offset-free task timestamps as UTC. This includes creation, start,
finish, cancellation, redaction, deadlines, events and export or backup expiry.
For example, `2026-12-03T09:00:00` means `2026-12-03T09:00:00Z`. Preserve the
offset of an explicitly zoned timestamp when parsing it. Compare instants
after normalization and convert to local time only for display.

## Task statuses

- `queued`
- `validating`
- `running`
- `waiting`
- `succeeded`
- `failed`
- `partially_succeeded`
- `cancelled`

`waiting` is a durable, nonterminal state with no execution lease. Its original
execution deadline continues to apply. An archive worker can enter this state
while a provider prepares the captured source. The scheduler resumes the same
task when its wait is due. Checkpoint contents and wake tokens stay private.
See [durable waiting](task_admission.md#durable-waiting-foundation).

Terminal statuses:

- `succeeded`
- `failed`
- `partially_succeeded`
- `cancelled`

## Return to an export from another session

Keep the `task_identity` UUID and the task link from the export submission.
Logging out ends that session
and leaves the accepted task with its submitting principal. A worker can
finish the export while the API is offline. After signing in again, request
`GET /api/v1/tasks?kind=export&status=succeeded` to discover visible results,
or use `GET /api/v1/tasks?task_identity=UUID` for one exact task. A fresh login
can use this filter even if a restore changed numeric IDs. An inaccessible,
purged or unknown UUID yields an empty page. A malformed UUID yields HTTP 400.
Older responses and records with unresolved identity can omit `task_identity`.
Use `links.export_output` from the discovered task and the reported
`details.export.output_expires_at` to retrieve the output during its retention
window. The download checks the current caller's authorization.

For saved references, check that `GET /api/v1/config/lifecycle` returns
`task_identity_precondition: "available"`. Send the saved UUID in
`X-Hubuum-Expected-Task-Identity` on each of these requests, including each
page of results or events.

- `GET /api/v1/tasks/{task_id}/events`
- `GET /api/v1/imports/{task_id}/results`
- `GET /api/v1/exports/{task_id}/output`
- `GET /api/v1/backups/{task_id}/output`
- `POST /api/v1/tasks/{task_id}/cancel`
- `POST /api/v1/tasks/{task_id}/acknowledge`

A malformed or repeated header returns HTTP 400. An absent or different task
identity returns HTTP 404. Rediscover by UUID and recheck access before trying
again. A concurrent change during review can still return HTTP 409. The guard
does not grant access. Requests without it retain numeric lookup semantics.
Bulk review uses its own filters and cutoff.

Older servers can ignore unknown headers. Only rely on this check once every
replica supports it and proxies forward the header. If the capability or UUID
is missing, stop any operation that requires a saved identity.

The packaged `task-reconnect` integration test logs out with the export still
queued, stops the API, and starts a separate worker. It checks the completed
result from a new login after restarting the API and tests a second principal's
access. Its 48-hour warm-output configuration leaves more than 24 hours on the
reported deadline when the worker finishes.

For the elapsed-time check, run the command below on a host that can keep the
disposable PostgreSQL container available for 25 hours. It stops the worker,
waits, then starts the API and downloads the original output with a new login.
The normal CI run checks reconnect and the reported deadline immediately.

```bash
python3 -I -S tests/python/run.py integration task-reconnect --image hubuum-server:verify --next-day
```

## Acknowledge completed tasks

**Acknowledgement is shared.** Anyone who can read a task can mark its result
as reviewed for everyone. Reading, polling and cancellation leave the review
state alone. Acknowledgement preserves the original status, timestamps,
artifacts, events and retry behavior. History backups retain this state.
Tasks from older backups start unacknowledged.

For one task, send an empty POST after reviewing its result.

```http
POST /api/v1/tasks/12/acknowledge
Authorization: Bearer <token>
```

The first request and any repeats return `204 No Content`. All four terminal
statuses qualify. A task still in progress returns `409 Conflict`.

### Dismiss all matching failures

Fetch the outstanding failures. Save the `X-Task-Review-Before` response
header from the first page, for example `2026-12-16T11:15:30.123456Z`.

```http
GET /api/v1/tasks?status=failed&acknowledged=false&sort=finished_at.desc,id.desc&limit=5
Authorization: Bearer <token>
```

Send the same filters without `limit`, `sort` or `cursor`. Set
`finished_before` to the saved value. If the original query already had an
earlier upper bound, keep the earlier value.

```http
POST /api/v1/tasks/acknowledge?status=failed&acknowledged=false&finished_before=2026-12-16T11:15:30.123456Z
Authorization: Bearer <token>
```

The server acknowledges visible matches on every page and returns
`204 No Content`. The usual task visibility, credential scope and discovery
checks apply. Specify `status=failed`, `status=partially_succeeded` or both
comma-separated. The operation only selects unacknowledged tasks. An
absent or future cutoff, other statuses or pagination parameters return
`400 Bad Request`.

The cutoff uses the storage clock and excludes tasks that finish at or after
that instant, even if submitted earlier. Each batch commits independently.
If a request is interrupted or a task changes during review (`409`), retry
with the **same filters and cutoff**. Refresh the list to see new failures.

## Cancel a task

```http
POST /api/v1/tasks/12/cancel
Authorization: Bearer <token>
Content-Type: application/json

{"reason":"Submitted with the wrong collection","expected_status":"queued"}
```

Both fields are optional; send `{}` for an unconditional cancellation request.
A reason must be a nonempty single line of at most 512 UTF-8 bytes. Unknown
request fields are rejected. `expected_status` returns `409 Conflict` if a
previously uncancelled, nonterminal task has moved to another status.

A queued or waiting task becomes terminal atomically and returns `200 OK`. An active task
retains its status and lease while its durable cancellation request returns
`202 Accepted`. Poll the task until cleanup is acknowledged with a terminal
status. Repeating a request returns the existing state without replacing the
first actor/reason or emitting another event. A task that already finished
returns `200` with its original result, even if `expected_status` differs.

Local authorization allows the submitting principal, an unscoped administrator,
or an unscoped human member of the submitting service account's owner group.
The owner-group rule also permits withdrawing a disabled service account's
work. Authentication still rejects disabled callers. A scoped token may cancel
only tasks submitted with that exact token; it cannot exercise administrator
or service-account management authority. Internal reindex tasks, including
manually requested rebuilds, and schema validation tasks require an unscoped
administrator. Schema cancellation additionally checks `UpdateClass`.

With Treetop, cancellation requires the independent `CancelTask` action; a
`ReadTask` grant does not authorize cancellation. The local scoped-token and
internal-task restrictions still apply. Deploy the updated Cedar schema and
appropriate `CancelTask` policies before enabling the endpoint.

Task responses include `cancel_requested_at`, `cancel_requested_by`,
`cancel_reason`, `execution_deadline_at`, `terminal_reason`, and
`unattempted_items`. Request metadata is distinct from terminal acknowledgement.
`terminal_reason` is `cancel_requested` or `deadline_exceeded` when the task
terminates as `cancelled`. Deleting an actor clears the live actor reference;
audit provenance remains. Reason text is returned to authorized readers but
is excluded from metric labels and lifecycle log messages.

| Kind | Cancellation behavior |
| --- | --- |
| Strict import | Uncommitted domain writes and receipts roll back together. If the domain transaction committed first, its factual completed result is retained. |
| Best-effort import | Committed items remain. Remaining work stops. The summary and `unattempted_items` report the exact remainder. Results include an aggregate `unattempted` row with `details.count`; this row does not increase processed or failed counts. |
| Export | Query, hydration and rendering stop at checkpoints. A cancelled task publishes no partial output. |
| Backup | Capture stops at checkpoints and discards incomplete output. Cancellation is separate from backup verification failure. |
| Reindex | Committed object batches remain, class materialization stays incomplete, and a later class rebuild can restore freshness. |
| Remote call | Before dispatch, no request is sent. After dispatch, external effects may have occurred; cancellation cannot undo them and never automatically retries. |
| Schema profiling | Sampling and inference stop at checkpoints. Cancellation publishes no partial report. |
| Schema validation | Completed batches remain. Further commits are fenced, and cancelled work is never requeued by lease recovery. The existing schema DELETE endpoint retains its atomic batch-fencing behavior. |

For remote calls, `remote_side_effect_state` is `not_sent`, `possibly_sent`, or
`legacy_unknown` for older executions without dispatch evidence. The durable
result retains the task ID, target, method, rendered URL, and any known response
for reconciliation. A known response does not imply that cancellation undid its
effects. Review the remote system before manually submitting replacement work.

Deadlines use the same cleanup protocol and the stable `cancelled` status.
The server pins a per-kind maximum duration at the first claim; queue wait is
excluded. Changing configuration, renewing a lease, or recovering a schema
checkpoint never extends that deadline. See [execution limits](task_system.md#execution-limits).

Request cancellation before confirming a destructive restore. Once maintenance
draining begins, the cancellation endpoint follows the normal API gate and
returns `503`. Workers continue observing already persisted cancellation requests
and deadlines while draining; the restore coordinator waits for their cleanup.
Restore confirmation itself is outside the generic task cancellation protocol.

## Get task

`GET /api/v1/tasks/{task_id}`

Example:

```json
{
  "id": 12,
  "kind": "import",
  "status": "running",
  "acknowledged": false,
  "submitted_by": 7,
  "created_at": "2026-03-07T10:15:22",
  "started_at": "2026-03-07T10:15:22",
  "finished_at": null,
  "progress": {
    "total_items": 4,
    "processed_items": 2,
    "success_items": 2,
    "failed_items": 0
  },
  "summary": null,
  "request_redacted_at": null,
  "links": {
    "task": "/api/v1/tasks/12",
    "events": "/api/v1/tasks/12/events",
    "import": "/api/v1/imports/12",
    "import_results": "/api/v1/imports/12/results"
  },
  "details": {
    "import": {
      "results_url": "/api/v1/imports/12/results"
    }
  }
}
```

## Response fields

### Top-level state

- `id`
  - task identifier
- `kind`
  - generic task type
- `status`
  - current lifecycle state
- `submitted_by`
  - user ID of the creator

### Timing

- `created_at`
- `started_at`
- `finished_at`
- `request_redacted_at`

### Progress

`progress` reports item counts and the activity recorded for the task.

```json
{
  "total_items": 10,
  "processed_items": 7,
  "success_items": 6,
  "failed_items": 1,
  "observation": {
    "updated_at": "2026-11-27T12:10:00Z",
    "phase": "waiting",
    "wait_reason": "awaiting_resume"
  }
}
```

The four counters measure logical items. A positive `total_items` can be used
as a denominator when it covers the reported items. Zero can mean that the
producer supplied no total, including when the task has processed items.
Waiting and resuming preserve the counters. They do not measure the physical
work of retries or provide a phase-specific percentage.

| Recorded state | `observation.phase` | `observation.wait_reason` |
| --- | --- | --- |
| Queued, including after a wake-up | `waiting` | `awaiting_claim` |
| Waiting with a durable checkpoint | `waiting` | `awaiting_resume` |
| Validating | `validating` | Omitted |
| Running | `processing` | Omitted |
| Validating or running with recorded cancellation intent | `cancellation_pending` | Omitted |
| Any terminal status | `finished` | Omitted |

For a recognized archive checkpoint, `observation.wait_operation` identifies
the work awaiting resumption. `archive_retrieval` means the query is waiting
for its source. `warm_source_retirement` means the destination has been
published and the worker must revisit removal of the closed hot version.
`warm_migration_source_retirement` means the catalog now points to the verified
replacement and the original archive still has a cleanup obligation.
Use the ordinary phase and wait reason when this optional field is absent.

`updated_at` is the UTC timestamp of the task row's last persisted update.
Polling the same row preserves that time. An update can include a lease renewal.
An authorized caller may request cancellation while a task is nonterminal.
`cancel_requested_at` records durable intent and `terminal_reason` reports a
terminal stop. Each cancellation request checks the caller's current permissions.
The task's execution deadline, the client's local wait timeout and a ready
result's expiration are independent. Stopping a local wait leaves the task active.

Clients reading older servers can use the existing status and counters when
`observation` is absent. If a future phase or reason is unfamiliar, display
the task status and follow its original task link. Queue position, provider
readiness and retry timing cannot be inferred from these phases.

### Links

`links` always contains generic task URLs and may contain task-kind-specific URLs.

Example for an import:

```json
{
  "task": "/api/v1/tasks/12",
  "events": "/api/v1/tasks/12/events",
  "import": "/api/v1/imports/12",
  "import_results": "/api/v1/imports/12/results"
}
```

For a non-import task kind, the import-specific links may be `null`.

Example for an export:

```json
{
  "task": "/api/v1/tasks/22",
  "events": "/api/v1/tasks/22/events",
  "export": "/api/v1/exports/22",
  "export_output": "/api/v1/exports/22/output"
}
```

## List tasks

`GET /api/v1/tasks`

This returns a paginated list of tasks visible to the caller.

Visibility rules:

- unscoped administrators see all tasks under local authorization
- scoped credentials list only tasks submitted by their principal, including
  when an external task-read policy grants broader access
- non-admin users automatically see only their own tasks; no `submitted_by` parameter is needed or effective

Example response:

```json
[
  {
    "id": 13,
    "kind": "import",
    "status": "queued",
    "acknowledged": false,
    "submitted_by": 7,
    "created_at": "2026-03-07T10:20:00",
    "started_at": null,
    "finished_at": null,
    "progress": {
      "total_items": 3,
      "processed_items": 0,
      "success_items": 0,
      "failed_items": 0
    },
    "summary": null,
    "request_redacted_at": null,
    "links": {
      "task": "/api/v1/tasks/13",
      "events": "/api/v1/tasks/13/events",
      "import": "/api/v1/imports/13",
      "import_results": "/api/v1/imports/13/results"
    },
    "details": {
      "import": {
        "results_url": "/api/v1/imports/13/results"
      }
    }
  }
]
```

Pagination:

- supports cursor-based pagination using `limit`, `sort`, and `cursor`
- when following `X-Next-Cursor`, keep the same `sort` and filters
- response may include `X-Next-Cursor` when more results are available

Sorting:

- supported sort fields: `id`, `kind`, `status`, `submitted_by`, `created_at`, `started_at`, `finished_at`
- multiple sort fields are supported with comma-separated order, for example `sort=kind.asc,id.desc`

Filters:

- `kind` (optional, comma-separated): `import`, `export`, `backup`, `reindex`, `remote_call`, `schema_validation`, `schema_profiling`, `history_expiry`, `archive_query`
- `status` (optional, comma-separated): `queued`, `validating`, `running`, `waiting`, `succeeded`, `failed`, `partially_succeeded`, `cancelled`
- `submitted_by` (optional): admin-only filter by user ID; non-admin callers are always restricted to their own tasks regardless of this parameter
- `terminal`: `true` selects succeeded, failed, partially succeeded, or cancelled;
  `false` selects queued, validating, running or waiting. Explicit statuses must agree.
- `created_after`, `created_before`, `started_after`, `started_before`,
  `finished_after`, `finished_before`: timezone-qualified RFC 3339 timestamps.
  Lower bounds are inclusive; upper bounds are exclusive. Null timestamps do
  not match a range. Paired bounds must have `after < before`.
- `acknowledged` selects reviewed tasks with `true` or outstanding tasks with
  `false` before counting and pagination. Unfinished tasks are unacknowledged.
  Omit this filter to see both. See [bulk review](#dismiss-all-matching-failures).
- `cancel_requested`: boolean matching durable cancellation intent.
- `terminal_reason`: `cancel_requested` or `deadline_exceeded`.
- `trace_id`: a nonzero 32-digit hexadecimal originating trace ID.

Different filters combine with AND; kinds and statuses within their respective
comma-separated lists combine with OR. Single-value requests remain supported.
Duplicate filter parameters, empty lists, invalid values, unsupported filters,
and statuses that contradict `terminal` return `400`. Keep all filters when
following cursors. Schema tasks remain restricted to unscoped administrators.

Example:

```text
GET /api/v1/tasks?kind=import&status=running&submitted_by=7&sort=id.desc&limit=25
GET /api/v1/tasks?kind=export,backup&terminal=true&sort=finished_at.desc,id.desc
```

### Details

`details` contains exactly one typed task-kind variant when its associated
resources are authorized. It now includes `schema_validation`, `reindex` and
`remote_call`; exhaustive client decoders must handle these variants.
Schema details expose the captured class/revision and, while work is retained,
its kind, status and existing JSON results URL. Polling never assembles reports.
Rebuild details contain class and computation revision. Remote-call details
contain the configuration identity and explicit subject.

Import, export and backup details include a `retained` object containing captured
options. Export retained facts include scope, explicit target, resolved template
identity, effective limits, warning count, truncation and output state. These
facts survive payload redaction and artifact purge until the task is deleted.
Missing historical facts are null, not false. Import and full-system backup
searches never infer per-resource targets from their contents.

Scoped tokens can see retained import details only when they cover the
submitting scope. Filters on those details exclude imports outside that
scope from both the page and its total. Ordinary task status queries still
show visible tasks with their import details hidden.

Additional task filters:

| Parameters | Meaning |
| --- | --- |
| `class_id`, `object_id`, `collection_id` | Explicit operation target or captured class context |
| `relation_type`, `relation_id` | Both required; type is `class_relation` or `object_relation` |
| `schema_revision` | Target revision; requires `class_id` |
| `schema_work_kind`, `schema_work_status` | Kind/status of retained schema work |
| `computation_revision` | Target computation revision; requires `class_id` |
| `remote_target_id`, `remote_side_effect_state` | Configuration identity; `not_sent`, `possibly_sent`, `legacy_unknown` |
| `export_scope_kind`, `export_template_id` | Captured scope and resolved template identity |
| `export_has_warnings`, `export_truncated` | Known boolean outcomes |
| `import_dry_run`, `import_atomicity`, `import_collision_policy`, `import_permission_policy`, `import_has_failed_items` | Retained effective options and known terminal outcome |
| `backup_include_history` | Effective backup history option |
| `output_state` | `available`, `expired`, `not_produced`, or `unknown` for exports, backups, schema profiles, and archive queries |

Task-specific filters imply applicable kinds. Conflicting kind restrictions return
`400`. Boolean predicates match known values only. Output expiry uses one instant
per list request. `available` means a retained downloadable artifact; `expired`
means output was produced but is no longer downloadable; `not_produced` means
known absence of output; `unknown` means historical evidence is unavailable.

Resource searches do not infer present-day class/collection membership or parse
export query text for targets. Resource and configuration references require
current authorization before matching or counting. Associated details and output
links are suppressed when access cannot be established; basic authorized task
status remains available. Result endpoints enforce the same resource access.

Deploy migration `2026-09-18-000001_task_discovery` before starting the new server.
Schedule a quiet deployment window: the atomic backfill and index builds take table
write locks, with a five-second lock timeout and a sixty-second timeout per SQL
statement. A timeout rolls back the entire migration; resolve contention or capacity
limits before retrying. The metadata constraint is added as `NOT VALID` and validated
separately after backfill.
Backfill uses only retained payloads, schema work and artifacts, so historical
coverage is incomplete. Backups retain metadata; older backups without it remain
accepted. Task success remains distinct from domain findings and current schema
applicability.

Current example:

```json
{
  "import": {
    "results_url": "/api/v1/imports/12/results"
  }
}
```

Export example:

```json
{
  "export": {
    "output_url": "/api/v1/exports/22/output",
    "output_available": true,
    "output_expires_at": "2026-04-06T10:15:23",
    "template_name": "export.host_room_people",
    "output_content_type": "text/plain",
    "warning_count": 1,
    "truncated": false,
    "total_duration_ms": 148,
    "query_duration_ms": 42,
    "hydration_duration_ms": 31,
    "render_duration_ms": 68
  }
}
```

The export phase timings are returned while the stored export output remains available; after output expiry these fields are `null`. `total_duration_ms` covers query execution, relation-aware hydration, and rendering plus the intervening task bookkeeping. It does not include initial template preparation or final output persistence.

## Task events

`GET /api/v1/tasks/{task_id}/events`

- supports cursor pagination via `limit`, `sort`, and `cursor`

This returns append-only lifecycle and progress history for the task.

Example:

```json
[
  {
    "id": 201,
    "task_id": 12,
    "event_type": "queued",
    "message": "Task queued",
    "data": null,
    "created_at": "2026-03-07T10:15:22",
    "provenance": {
      "actor": {
        "kind": "user",
        "principal": {
          "principal_id": 7,
          "name": "admin"
        }
      },
      "initiator": {
        "principal_id": 7,
        "name": "admin"
      },
      "task_id": 12
    }
  },
  {
    "id": 202,
    "task_id": 12,
    "event_type": "validating",
    "message": "Task claimed for validation",
    "data": null,
    "created_at": "2026-03-07T10:15:22",
    "provenance": {
      "actor": {
        "kind": "worker",
        "principal": null
      },
      "initiator": {
        "principal_id": 7,
        "name": "admin"
      },
      "task_id": 12
    }
  },
  {
    "id": 203,
    "task_id": 12,
    "event_type": "running",
    "message": "Import execution started",
    "data": null,
    "created_at": "2026-03-07T10:15:22"
  },
  {
    "id": 204,
    "task_id": 12,
    "event_type": "succeeded",
    "message": "Import finished with 4 succeeded and 0 failed items",
    "data": {
      "processed_items": 4,
      "success_items": 4,
      "failed_items": 0
    },
    "created_at": "2026-03-07T10:15:23"
  }
]
```

The actor identifies who or what performed that lifecycle transition. The
initiator identifies the principal that submitted the root task and stays the
same for worker, recovery, cleanup, and terminal events. Queue events record
the submitter as both actor and initiator. Names are resolved in one batch for
the response page; deleted principals keep their durable ID and may have a
`null` name. Legacy task events without stored initiator fields use their
queued event as a bounded fallback.

## Polling pattern

Typical client flow:

1. Create a task indirectly through a task-producing endpoint such as `POST /api/v1/imports` or `POST /api/v1/exports`
2. Read the `Location` header or the returned `links.task`
3. Poll `GET /api/v1/tasks/{task_id}` until the status is terminal
4. Optionally fetch `GET /api/v1/tasks/{task_id}/events`
5. If the kind exposes a domain endpoint, follow the typed links

This is where typed per-task-kind result storage shows up in the API. The generic task endpoints tell you what the task is doing; task-kind-specific endpoints expose the typed output model for that kind.

Example:

```text
POST /api/v1/imports
-> 202 Accepted
-> Location: /api/v1/tasks/12

GET /api/v1/tasks/12
-> status: queued

GET /api/v1/tasks/12
-> status: running

GET /api/v1/tasks/12
-> status: succeeded
```

## Task shapes by kind

### Import task

- `kind` is `import`
- `details.import.results_url` is present
- `links.import` and `links.import_results` are present
- import item outcomes come from the import-specific result model, not a generic shared result table

### Export task

- `kind` is `export`
- `details.export.output_url` is present
- `links.export` and `links.export_output` are present
- the stored output lives behind `GET /api/v1/exports/{task_id}/output`

## Errors

Common responses:

- `401 Unauthorized`
  - missing or invalid bearer token
- `403 Forbidden`
  - task belongs to another user and the caller is not admin
- `404 Not Found`
  - task ID does not exist
