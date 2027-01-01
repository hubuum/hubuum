# Task admission and queue delays

## Which step is slow?

- `HubuumTaskAdmissionTimeouts` warns when the five-minute increase in waiters
  refused at the checkpoint lock stays positive for five minutes. This can
  happen before a worker can claim a newly submitted task.
- `HubuumTaskQueueDelayed` means the oldest queued task of a kind has exceeded
  five minutes for ten minutes. Database gauges are deduplicated across scrapers.

Open **Hubuum tasks and workers** in Grafana and select one deployment.
Verify current scrapes for every API and worker. Check snapshot freshness
before interpreting task counts. Missing worker data can hide long sweeps.

## Diagnose admission pressure

Compare affected requests and timed-out batches. One batch can refuse
multiple waiters, and clients may retry the same submission. Prometheus
needs two samples to calculate an increase. A new histogram series can
already include an event at its first scrape, so a short incident may be
missing from the batch graph. Check the waiter counter and the administrator
snapshot as well.

```promql
sum by (deployment, instance) (
  increase(hubuum_control_checkpoint_admission_timeouts_total[5m])
)
```

```promql
sum by (deployment, instance) (
  increase(hubuum_control_checkpoint_wait_duration_seconds_count{owner="admission",outcome="timeout"}[5m])
)
```

Compare checkpoint hold p95 with total hold time and holds over one second.
Frequent short holds can also delay submissions. To find which phases
contributed the most time, use the same window for each owner.

```promql
sum by (deployment, owner, phase) (
  increase(hubuum_control_checkpoint_phase_duration_seconds_sum[5m])
)
```

For long `sweep` holds, check preparation and purge against database pool
pressure. For long `publish` phases, compare read, verification and file
sync latency. Those operations can be nested. The counters describe
completed work and cannot tie a specific timeout to an individual holder.
If clients see 503s without checkpoint timeouts, check capacity limits and
other API failures. A worker finding the lock busy can simply defer a sweep.

## Diagnose the queue

Check worker readiness, configured worker counts, active long-running jobs,
database connectivity and lease recovery. Compare queue age with the rate
of terminal outcomes. Inspect authorized task records for the affected kind.

```promql
max by (deployment, kind) (hubuum_task_oldest_age_seconds{state="queued"}) > 300
```

## One-off administrator snapshot

Use an unscoped human administrator token over the protected API connection.
The response includes database queue counts and a `process_checkpoint`
summary for the responding process. The example selects aggregate fields.

```sh
printf 'Authorization: Bearer %s\n' "$HUBUUM_TOKEN" |
  curl --fail --silent --show-error --header @- "$HUBUUM_API/api/v0/meta/tasks" |
  jq '{queued_tasks, active_tasks, waiting_tasks, configured_task_workers, process_checkpoint}'
```

The summary is available even with Prometheus disabled. Compare
`process_checkpoint.admission_timeouts` (affected waiters) with `timeouts`
in the `admission` row of `owners` (timed-out batches). Each row also
reports acquired and busy counts, total and maximum wait and hold times
in milliseconds, and the number of holds over one second.

Counters and maxima reset on restart. Compare snapshots from the same
process between restarts. Separate workers have their own counters.
Use Prometheus for interval rates and cross-process comparisons. Avoid
polling `hubuum-admin --task-retention status` for monitoring, as that
command needs the same publication lock.

## Recovery and escalation

Restore workers or capacity as indicated by the evidence. Cancel only work
whose consequences you understand. Remote calls may already have external
effects. Never delete task rows, receipts or checkpoint files to clear an alert.

Check the affected process logs for the same time window. On a single host,
use the Compose service names.

```sh
cd /opt/hubuum
sudo docker compose logs --since 15m hubuum-api hubuum-api-standby
```

Use `sudo podman compose` for Podman, or the equivalent workload logs in a
distributed installation. Restrict access to logs. Keep credentials and raw
resource details out of metric labels and alert titles.

Escalate to the deployment owner when the symptom persists after recovery,
affects every replica or indicates an integrity problem. To report a problem,
include the UTC window, Hubuum version, number of API and worker processes,
worker counts, task kinds, queue ages, terminal rates, timeout totals, hold
p95 and busiest phases. Note restarts and missing scrapes. Omit tokens,
task identifiers, idempotency keys, raw logs, request bodies and hostnames.

Confirm the underlying operation succeeds and observe a full alert window
with current scrapes. A vanished series alone does not prove recovery.

Tune thresholds and `for` durations in the shared rule file to the deployment's
workload. Review [service objectives and aggregation](../README.md#service-objectives)
and the [metrics guide](../../docs/metrics.md) before changing queries.
