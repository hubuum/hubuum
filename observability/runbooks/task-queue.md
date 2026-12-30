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
