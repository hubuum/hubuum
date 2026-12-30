# Delayed task queue

Alert: `HubuumTaskQueueDelayed`.

## Meaning

The oldest queued task of a kind has exceeded five minutes for ten minutes. Database gauges are deduplicated across scrapers.

## Diagnose

Check worker readiness, configured worker counts, active long-running jobs, database connectivity and lease recovery. Inspect authorized task records for the affected kind.

If submissions are slow while workers have little queued work, check protected
admission on each API replica. The following query gives the mean duration
in seconds per operation over five minutes, including a separate series for
failures. A missing series may mean the process has never run that operation.

```promql
sum by (deployment, instance, operation, outcome) (
  rate(hubuum_control_checkpoint_operation_duration_seconds_sum{operation=~"admission_.*|session_.*"}[5m])
)
/
sum by (deployment, instance, operation, outcome) (
  rate(hubuum_control_checkpoint_operation_duration_seconds_count{operation=~"admission_.*|session_.*"}[5m])
)
```

| Operation | What the process measures |
| --- | --- |
| `admission_gather` | Time allowed for concurrent reservations to join before trying to open the repository |
| `admission_session` | Opening and authenticating a session, including retries while another process owns the lock |
| `admission_open` | Final successful API attempt, including dispatch, key validation, lock acquisition and authenticated read |
| `admission_publish` | Capturing current database authority and publishing it when the session does not already cover the tickets |
| `admission_activate` | Checking the application fence and activating one group of tickets, including the slowest transaction |
| `session_read` | Reading and authenticating the current checkpoint while opening any session under lock, including directory sync |
| `session_hold` | Time from acquiring the session lock through closing it, including reads, publication, activation or worker cleanup |

On each API, compare successful `admission_session` and `admission_open`
observations over the same interval. When counts match, subtract the mean
open time from the mean session time to estimate time spent on prior busy
attempts, sleeps and scheduling. Check failed acquisitions separately.

Compare `session_hold` on APIs and workers to see who is holding the
repository. A successful observation means the hold ended, even when a read
or a later operation failed. Check `session_read` failures for authentication
or I/O errors. The hold timer covers sessions only. Direct maintenance locks
and sessions still open at scrape time are absent. The duration of a hold
crossing an interval boundary is recorded in full at release.

Check `hubuum_control_checkpoint_admission_timeouts_total` and contended lock
attempts alongside session duration. A timeout counts refused callers. The
operation counter counts publisher attempts. One session may activate an
already protected prefix and a newly published suffix in separate groups.
An activation group reports failure if any activation fails. A caller can
disconnect while a group completes. Keep the existing `coalescing_wait`,
`verify` and `publish` series separate because their intervals overlap these
stages. Never add their durations to estimate time spent by one request.

### Investigating a slow admission

For a short diagnostic window, append `,hubuum::task_admission=debug`
to the effective `log_level` in the [runtime settings](../../docs/runtime_settings.md#operational-policy-updates).
Save the previous value and ownership first and restore both afterwards.
The filter applies across replicas. It can emit a line for each committed
activation, so check log volume while it runs. Separate APIs from workers
before aggregating. Both can capture a checkpoint and activate tickets.

Start with `Task admission session completed` on the APIs. The phases below
sum to `hold_us`, in microseconds. The clock starts at lock acquisition.
Estimate acquisition wait from `admission_session` and `admission_open`
as described above.

| Field | Work included |
| --- | --- |
| `open_us` | Reading and authenticating the checkpoint under lock |
| `select_us` | Selecting waiters and identifying the already protected prefix |
| `covered_us` | Activating that prefix and filtering disconnected waiters |
| `capture_us` | Capturing current database state for remaining tickets |
| `publish_us` | Publishing the capture to the checkpoint repository |
| `published_us` | Activating the remaining tickets against the published checkpoint |
| `close_us` | Releasing the session |

Use the following events to explain a long phase. Their durations overlap
the session and can cross sampling boundaries.

- `PostgreSQL checkpoint capture completed` separates connection setup,
  query and transfer, typed decoding and validation, and connection release.
- `Task admission group completed` records the source (`covered` or
  `published`), ticket outcomes and group setup including the fence read.
  Subtract `first_us` from `last_us` to measure the gap between the first
  and last results after dispatch. Concurrent tickets contribute their
  individual durations to `ticket_total_us`, which may exceed wall time.
- `PostgreSQL task activation completed` separates the API slot, pool,
  transaction setup, initial shared lock call, validation, activation and
  events. The lock call includes the database round trip. `finish_us`
  includes result conversion and commit. Only committed outcomes appear.

Check the operation failure counters alongside the logs. A session that
fails to publish can already have delivered results to covered tickets.
Its earlier groups still appear even though the session summary is absent.

### Investigating a long cleanup pass

To investigate long worker holds, append `,hubuum::task_sweep=debug` to
the effective `log_level` in the [observability runtime settings](../../docs/runtime_settings.md#operational-policy-updates).
Save the previous value and ownership first. The filter applies across
replicas. The startup flag accepts only a single level.
The `Task retention sweep completed` event
reports one successful worker pass after releasing the repository lock.
The following phases add up to `hold_us`, in microseconds.

| Field | Work included |
| --- | --- |
| `open_us` | Lock acquisition through the authenticated read and return to the worker |
| `select_us` | Selecting pending admissions and receipts eligible for expiry |
| `initial_us` | Capturing and publishing current state to repair missing acknowledgements |
| `activate_us` | Activating pending admissions against that checkpoint |
| `prepare_us` | Reading the budget and preparing and listing purge manifests |
| `protect_us` | Expiring selected receipts and publishing the protected state for expiry or pending purges |
| `purge_us` | Checking manifests and removing task data within the shared budget |
| `complete_us` | Publishing and checking any completed removals and closing the session |

Compare `admissions` and `expirations` selected, `manifests` available,
`removed` manifests completed, and physical `rows` and `bytes` removed.
A hold above one second can consume an API publisher's entire acquisition
budget. This event omits failed sweeps, busy attempts and administrator
sessions. Compare it with the hold histogram and worker errors. Restore
the previous filter or release the override after diagnosis.

For an export with `Artifact operation failed`, check for a nearby
`Artifact operation refused` warning. Its `reason` is a bounded storage
code, such as `task_capacity_resident_bytes`. It identifies the type of
refusal. Concurrent tasks can interleave their messages, so log order
alone cannot associate a refusal with a particular task.

## Recover

Restore workers or capacity. Cancel only work whose consequences you understand; remote calls may already have external effects. Do not delete task rows to clear the alert.

## Inspect and confirm

Evaluate the alert expression in Prometheus, selecting the affected deployment:

```promql
max by (deployment, kind) (hubuum_task_oldest_age_seconds{state="queued"}) > 300
```

Inspect non-secret settings with an administrator token:

```sh
curl --fail --silent -H "Authorization: Bearer $HUBUUM_TOKEN" \
  "$HUBUUM_API/api/v1/admin/config" | jq .
```

Check the affected process logs for the same time window. For a single host:

```sh
cd /opt/hubuum
sudo docker compose logs --since 15m hubuum-api hubuum-api-standby
```

Use `sudo podman compose` for Podman, or the equivalent workload logs in a
distributed installation. Keep credentials and raw resource details in controlled
logs, not metric labels or alert titles.

Escalate to the deployment owner when the symptom persists after the documented
recovery, affects every replica, or indicates an integrity problem. Confirm the
underlying operation succeeds and observe a full alert window with current
scrapes. A vanished series alone does not prove recovery.

Tune thresholds and `for` durations in the shared rule file to the deployment's
workload. Review [service objectives and aggregation](../README.md#service-objectives)
and the [metrics guide](../../docs/metrics.md) before changing queries.
