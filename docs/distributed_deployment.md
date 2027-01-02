# Distributed Deployment

Hubuum supports multiple API and background-worker replicas backed by one
PostgreSQL database. Valkey or Redis is optional and adds shared login-throttle
state; the default in-memory limiter remains fully functional for deployments
that do not configure it.

```text
clients -> load balancer -> API replicas ----+
                                             +-> PostgreSQL
                         worker replicas ----+
                                             +-> Valkey/Redis (optional)
```

## Runtime Roles

Set `HUBUUM_RUNTIME_ROLE` on each long-running process:

| Value | HTTP API | Background workers | Intended use |
| ----- | -------- | ------------------ | ------------ |
| `all` | Yes | Yes | Default; preserves the single-process behavior |
| `api` | Yes | No | Horizontally scaled stateless API replicas |
| `worker` | No | Yes | Independently scaled task and event workers |

An `api` process cannot start workers through a later queue notification. When
metrics are enabled, a `worker` process binds the configured address and port
with only `HUBUUM_METRICS_PATH`; it does not expose the application API or
health probes. Scrape every worker directly so worker counters and histograms
are not hidden behind an API load balancer. Use process/container liveness for
worker replicas rather than `/healthz`; the image's built-in Docker health check
accounts for the worker role. API replicas expose `/healthz` and `/readyz` as
documented in [Configuration reference](quick_start.md#health-probes). See
[Runtime Metrics](metrics.md#scrape-each-process-directly) for aggregation
semantics.

Worker-only processes require at least one configured background worker and
supervise every worker thread they start. If any worker stops unexpectedly, the
server process exits so the container liveness check fails and the orchestrator
can replace the replica. The `all` role applies the same supervision whenever it
starts background workers.

The `all` role is the default, so existing single-instance deployments continue
to behave as before.

## One-Shot Migrations

For **v0.0.17 → v0.0.18**, stop all API, worker, and restore-executor writers,
take a PostgreSQL snapshot, apply the collection-event-sinks migration and
reconcile database grants, then deploy matching binaries. This is an **offline**
upgrade; keeping an old API replica online is unsupported. Binary-only rollback
is unsupported. Follow the [release upgrade procedure](deployment.md#upgrade-from-v0017-to-v0018)
for recovery and backup-format requirements. The v0.0.16 → v0.0.17 transition
also requires an offline upgrade.

Every server container role checks schema readiness without applying
migrations. Run exactly one migration job before rolling out the new
application version. The production image contains `hubuum-admin` and embedded
migrations; it does not require the Diesel CLI or `psql`. See
[PostgreSQL Database Roles](database_roles.md) for initial provisioning and the
complete least-privilege contract.

With the default `HUBUUM_DATABASE_ROLE_MODE=single`, give the Job
`HUBUUM_DATABASE_URL`, using the same Secret as the application. The example
below shows the opt-in split topology; set the mode on every workload and keep
the migration Secret out of API and worker Deployments.

```yaml
apiVersion: batch/v1
kind: Job
metadata:
  name: hubuum-migrate
spec:
  template:
    spec:
      restartPolicy: OnFailure
      containers:
        - name: migrate
          image: ghcr.io/hubuum/hubuum-server:VERSION
          command: ["/usr/local/bin/hubuum-admin", "--migrate"]
          env:
            - name: HUBUUM_DATABASE_ROLE_MODE
              value: split
            - name: HUBUUM_MIGRATION_DATABASE_URL
              valueFrom:
                secretKeyRef:
                  name: hubuum-migration-database
                  key: database-url
```

Wait for the job to complete successfully before starting candidate API or
worker replicas. Drain workers before every migration. Keep older API replicas
online only when the candidate reports a rolling-compatible migration and the
release's upgrade instructions explicitly permit it. Historical task-lease,
provenance, and resource-revision migrations allowed particular overlaps; that
is not a general guarantee for later releases.

The `api` and `worker` entrypoints wait until the database records the latest
migration required by the binary. API `/readyz` performs the same schema check.
This prevents a missed or incomplete migration job from making a replica appear
ready, while keeping migration ownership in the one-shot job.

When adopting split database roles, first verify maintenance is `normal` and block
`POST /api/v1/restores/*/confirm` at the ingress. The migration shares the
restore advisory lock and refuses to run if a confirmed restore is draining;
validated stages are preserved. After the Job succeeds, deploy and verify the
restore executor before rolling API and worker replicas or unblocking that
route. Existing single-role databases should follow the complete adoption and
rollback sequence in
[PostgreSQL Database Roles](database_roles.md).

## Isolated Restore Executor

API confirmation queues a restore but never performs privileged SQL. Run one
long-lived executor replica from the same image:

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: hubuum-restore-executor
spec:
  replicas: 1
  selector:
    matchLabels:
      app: hubuum-restore-executor
  template:
    metadata:
      labels:
        app: hubuum-restore-executor
    spec:
      containers:
        - name: restore-executor
          image: ghcr.io/hubuum/hubuum-server:VERSION
          command: ["/usr/local/bin/hubuum-admin", "--restore-executor"]
          env:
            - name: HUBUUM_DATABASE_ROLE_MODE
              value: split
            - name: HUBUUM_MIGRATION_DATABASE_URL
              valueFrom:
                secretKeyRef:
                  name: hubuum-migration-database
                  key: database-url
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities:
              drop: ["ALL"]
```

Do not add a Service. In split mode, do not mount the migration secret into API
or worker pods. The executor polls database control state, revalidates the
staged document, and uses the configured single or migrator identity only for
the closed, transaction-protected restore operation.

## Kubernetes And Helm HTTP Availability

This repository does not currently publish a Helm chart. Direct Kubernetes
manifests and externally maintained charts should implement the following
contract for rolling-compatible application upgrades. Offline migrations still
require the maintenance procedure above:

- Run API and worker processes in separate Deployments with the `api` and
  `worker` runtime roles. Do not put `all`-role pods behind the API Service.
- Run at least two API replicas and use a `RollingUpdate` strategy with
  `maxUnavailable: 0` and `maxSurge: 1` or greater. The default 25% values do
  not state the availability requirement clearly and can behave differently as
  the replica count changes.
- Use `/readyz` for readiness and `/healthz` for startup and liveness. Only
  ready API pods should receive Service or ingress traffic.
- Allow endpoint and ingress changes to propagate before terminating the
  process. A short `preStop` delay is a practical starting point, and the pod's
  termination grace period must cover that delay plus Hubuum's 30-second
  graceful worker-shutdown bound. Start with 60 seconds and tune the drain
  delay for the actual ingress implementation.
- Add a PodDisruptionBudget that keeps at least one API replica available, and
  spread replicas across nodes or failure domains. A disruption budget protects
  against voluntary evictions; the Deployment strategy still controls rolling
  updates.

The relevant API Deployment settings look like this. This is a fragment rather
than a complete manifest:

```yaml
spec:
  replicas: 2
  minReadySeconds: 5
  strategy:
    type: RollingUpdate
    rollingUpdate:
      maxUnavailable: 0
      maxSurge: 1
  template:
    spec:
      terminationGracePeriodSeconds: 60
      containers:
        - name: hubuum-api
          env:
            - name: HUBUUM_RUNTIME_ROLE
              value: api
            - name: HUBUUM_DATABASE_URL
              valueFrom:
                secretKeyRef:
                  name: hubuum-runtime-database
                  key: database-url
            - name: HUBUUM_DATABASE_PRIVILEGE_MODE
              value: strict
          ports:
            - name: http
              containerPort: 8080
          startupProbe:
            httpGet:
              path: /healthz
              port: http
            periodSeconds: 5
            failureThreshold: 30
          readinessProbe:
            httpGet:
              path: /readyz
              port: http
            periodSeconds: 5
            failureThreshold: 1
          livenessProbe:
            httpGet:
              path: /healthz
              port: http
            periodSeconds: 10
            failureThreshold: 3
          lifecycle:
            preStop:
              exec:
                command: ["/bin/sh", "-c", "sleep 5"]
```

Before selecting a rollout strategy, run the candidate's
`hubuum-admin --migration-mode` with its migrator credentials. `offline` requires
stopping every old API, worker and restore executor. Keep old binaries,
configuration and credentials until the upgrade is accepted. A failed
preflight must block deployment. Follow the recovery plan for the specific
release pair.

Back up PostgreSQL and the independent recovery repository together before
the [Project 3 offline upgrade](deployment.md#project-3-workload-lifecycle).
With writers stopped, run the target build's embedded migrator in a one-shot
Job. Follow the [independent object collections](deployment.md#independent-object-collections)
procedure when upgrading from an earlier release.
The old ownership revert command rejects this migration history. For
recovery, restore a matching backup and keep v0.0.25 binaries offline.
Earlier offline upgrades such as 0.0.16 to 0.0.17 still require a
pre-upgrade database snapshot and restore for recovery.

For a `rolling` migration plan, make the one-shot migration Job a blocking `pre-install` and
`pre-upgrade` hook, or run and await an equivalent uniquely named Job in the
release pipeline before `helm upgrade`:

```yaml
metadata:
  annotations:
    "helm.sh/hook": pre-install,pre-upgrade
    "helm.sh/hook-weight": "-5"
    "helm.sh/hook-delete-policy": before-hook-creation,hook-succeeded
```

The migration Job must use the new application image. In single mode it may use
the application database Secret. In split mode it must use a distinct migrator
credential that is not mounted into any application Deployment. If the chart
creates that credential, make it available before the hook runs or keep
migration ownership in the release pipeline. A failed migration must stop the
rollout while the old API replicas remain online.

Every migration used in this sequence must be compatible with both the old and
new API versions. Use expand/backfill/switch/contract changes across releases;
do not drop or reinterpret schema that the old pods still use. Helm rollback
does not undo a completed database migration, so the previous application image
must also remain compatible with the migrated schema. The task-lease and
task-provenance migrations still require the worker drain order described
above.

These settings protect the HTTP application rollout. They do not make the
ingress controller, Kubernetes nodes, PostgreSQL, or Valkey highly available;
those layers need their own redundancy and maintenance procedures.

## Shared Configuration And Secrets

Environment-backed credentials are the default. For mounted credentials, set
`HUBUUM_SECRET_SOURCE=file` and `HUBUUM_SECRET_FILE_ROOT` on each workload, or
pass `--secret-source file --secret-file-root DIRECTORY` to either binary.
The [secret-source mapping and precedence](secret_sources.md#configuration-interfaces-and-precedence)
apply to API replicas, workers, one-shot migrations, and restore executors.
In single-role mode those workloads can share `database/url`; in split mode
mount `database/migration-url` only into migration and restore workloads.
See [split-role mounts](secret_sources.md#split-role-mounts) for the layout.

All replicas must use the same values for settings that define cluster-wide
identity or behavior. In particular:

- The effective database URL (`HUBUUM_DATABASE_URL`, `database/url`, or an
  explicit `--database-url`) must point to the same PostgreSQL database.
- The token hash key ring (active ID, ordered previous IDs, and every key's
  material) must be equivalent on all replicas except during the documented
  staged rotation boundary. Compare the redacted ring identity in runtime
  configuration before advancing a rollout.
- Set `HUBUUM_RUNTIME_SETTINGS_ENCRYPTION_KEY_REF` on every API and worker.
  Distribute the same active key and any keys still needed to decrypt stored
  credentials. Run `hubuum-server --validate` on each replica before rollout.
- Give each replica the same deployment-owned LDAP definitions, provider secret
  references and credentials. For hosted login, set the same public origin and
  registered return targets in `HUBUUM_AUTH_BROWSER`. After activating a runtime
  provider, check that each replica has applied the committed revision.
  [Authentication setup](authentication/index.md#configure-the-deployment).
- Task lease and event lock durations should be consistent across worker
  replicas.
- Client-visible pagination defaults and maxima must be consistent across API
  replicas.
- Reverse-proxy trust and client-allowlist settings should be consistent across
  API replicas.

The effective non-secret configuration is available through the existing
running-configuration endpoint. Secret fields report only whether they are
configured. Its database section also reports the selected complete storage
backend and effective pool settings. Every replica in one deployment must
report the same backend and compatible settings.

Use the [token key-ring rotation procedure](secret_sources.md#token-key-ring-rotation)
for multi-replica changes. Changing a single key in place is not a safe online
rotation.

## Shared Login Throttling

The default backend is local memory:

```env
HUBUUM_LOGIN_RATE_LIMIT_BACKEND=memory
```

This has the same behavior as earlier releases and needs no external service.
Each API replica enforces its own limits.

To coordinate attempts and lockouts across API replicas, configure Valkey or
Redis:

```env
HUBUUM_LOGIN_RATE_LIMIT_BACKEND=valkey
HUBUUM_LOGIN_RATE_LIMIT_VALKEY_URL=rediss://valkey.example:6379/0
HUBUUM_LOGIN_RATE_LIMIT_VALKEY_PREFIX=hubuum:login-rate-limit
HUBUUM_LOGIN_RATE_LIMIT_VALKEY_IO_TIMEOUT_MS=1000
```

The local limiter remains active as a safety net. If the shared backend is
unavailable, password logins continue under per-instance limits, a warning is
logged on the transition, and
`hubuum_login_limiter_backend_failures_total{backend="valkey",operation="..."}`
increments. Shared enforcement resumes automatically after Valkey recovers.
Existing bearer-token authentication never depends on Valkey.

Limiter administration remains strict during an outage: shared list, release,
and clear operations return an error when they cannot operate on the canonical
shared state. See [Login Rate Limiting](login_rate_limiting.md).

## Task Ownership And Recovery

PostgreSQL remains the task queue. Claims use `FOR UPDATE SKIP LOCKED`, and each
claimed task now carries a durable random lease token and expiry. The owning
worker renews the lease while executing. State updates and terminal writes are
fenced by that token, so a stale worker cannot overwrite recovery performed by
another replica.

Configure the lease with:

| Variable | Default | Description |
| -------- | ------- | ----------- |
| `HUBUUM_TASK_LEASE_SECONDS` | `60` | Lease duration for an active task |
| `HUBUUM_TASK_HEARTBEAT_SECONDS` | `20` | Renewal interval; must be shorter than the lease |
| `HUBUUM_TASK_RECOVERY_INTERVAL_SECONDS` | `30` | Minimum interval between recovery scans in one process |
| `HUBUUM_COMPUTED_REINDEX_BATCH_SIZE` | `100` | Objects processed per computed-field rebuild transaction; valid range is 1 through 1000 |

An expired task is failed, its request payload is redacted, and a system event
records the prior state and recovery reason. Hubuum does not automatically
replay abandoned tasks because imports and remote calls can have external side
effects. Inspect the task history and submit a new task only when replay is
known to be safe.

## Capacity Planning

Each PostgreSQL-backed server process owns a main pool and listens
for runtime settings on a separate connection. Budget one additional
listener per enabled topic in that process. Task lease renewals use a
separate connection so task execution cannot starve them.

| Per process | Connections to budget |
| --- | ---: |
| Main pool | `HUBUUM_DB_POOL_SIZE` |
| Runtime settings | 1 |
| Task queue and lease renewal, if task workers run | 2 |
| Event fan-out, if enabled | 1 |
| Event delivery, if enabled | 1 |

For example, two APIs and eight task-only workers with pool size eight
can use **106 connections**. Each API needs up to nine, and each
worker needs up to eleven. Adding task slots to an existing worker
shares its listeners and lease pool. Adding a process brings another
set of pools and listeners.

Add the budgets for all processes, including any overlapping replicas
during a rollout. Leave room for reserved connections, other clients,
migrations, administration and maintenance. API and worker replicas can
use different main pool sizes. See [Database pool tuning](performance.md)
for measurement and pool metrics.

### Sizing Hubuum task workers

Set `HUBUUM_TASK_WORKERS` to choose how many tasks one Hubuum process
can run at once. Scale the number of `worker` replicas to add independent
processes. Each replica has its own pool, lease renewals and recovery scans.
Include any `all` processes in the slot and connection budgets. An `api`
process contributes no task slots.

For example, four `worker` replicas with `HUBUUM_TASK_WORKERS=2` register
eight slots. If all eight are eligible and one is reserved for internal
work, up to seven ordinary tasks can run. The reservation applies once
across the deployment. A single slot is shared. Check `scheduling` in
`GET /api/v1/admin/task-capacity` for the [active limits and reservation
mode](task_scheduling.md#worker-availability-and-reservations).

For small imports, start with **four processes at two slots each**.
The [scheduler comparison](performance/task_scheduler_refill.md)
used four PostgreSQL 18.7 CPUs throughout. Each preloaded queue held
5,000 dry-run imports of one collection each. During live refill,
32 clients submitted replacements as old receipts expired. Each entry
averages two runs, or four for preloaded queues at four and eight
processes.

| Hubuum processes | Ordinary slots | Backlog tasks/s | Whole drain tasks/s | Backlog completion p95, ms | Live refill tasks/s |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 48.38 | 48.31 | 3.20 | 32.40 |
| 2 | 3 | 111.13 | 109.68 | 5.64 | 61.25 |
| 4 | 7 | 178.37 | 171.81 | 9.15 | 66.14 |
| 8 | 15 | 185.88 | 174.55 | 50.61 | 53.56 |

Try eight processes if the queue consistently has a
[backlog](performance/task_scheduler_refill.md#preloaded-queue)
and the time to complete each task can increase. Doubling the
processes from four to eight raised throughput by 4.2% with a full
queue and 1.6% over the whole drain. Completion p95 rose from 9.15 to
50.61 ms. That interval covers the first completion lock request through
commit. Workers waiting to write a terminal receipt still occupy leases.

During [live refill](performance/task_scheduler_refill.md#live-refill),
eight processes found the queue empty 59.4% of the time. Throughput
fell 19.0% compared with four. Check how quickly new tasks become
ready before adding workers. Two processes finished 61.25 tasks/s,
but the p95 wait from readiness to lease was 31.38 seconds. At four
it fell to 0.31 seconds.

Workers [space out repeated wakeups](task_system.md#notification-on-submit)
after an empty attempt. This reduces unnecessary claims but can delay
a small group arriving on an empty queue. At eight processes the
p95 wait for those tasks increased from 40 to 50 ms. Compare with
the [wakeup measurements](performance/task_poll_wakeups.md)
when evaluating a latency budget.

If you need eight processes for availability, try one slot per process.
Earlier [fixed-slot measurements](performance/task_claim_overlap.md#eight-slots-across-different-numbers-of-processes)
show how to compare replica counts with eight slots in total. Those
runs predate the [shorter import transaction](performance/task_import_completion.md)
and the change to receipt locking.

For larger imports, check the PostgreSQL CPU quota. In a separate
[comparison at `ca80d6dd`](performance/task_worker_processes.md), each
import planned 128 collections. With eight processes the database hit
its four-CPU quota in every sampled period. Raising the quota to eight
CPUs cleared the throttling and let the extra processes do more work.

| Hubuum processes | Ordinary slots | Tasks/s with 4 PostgreSQL CPUs | Tasks/s with 8 PostgreSQL CPUs |
| ---: | ---: | ---: | ---: |
| 1 | 1 | 3.77 | 3.89 |
| 2 | 3 | 6.99 | 8.53 |
| 4 | 7 | 13.44 | 14.13 |
| 8 | 15 | 12.93 | 23.29 |

To size a deployment, keep the queue supplied and change one setting at a
time. First vary slots per process, then vary the replica count with slots
fixed. Compare successful completions, oldest queued age, pool waits and
database CPU throttling. Test live submission and cleanup separately.
Workers can drain an existing queue faster than clients can refill it.

## Storage And Networking Checklist

- Put a load balancer only in front of `api` replicas.
- Configure `HUBUUM_TRUSTED_PROXIES` for the actual load-balancer networks
  before enabling forwarded-IP headers.
- Do not use local event archive files across replicas. Keep retention archive
  disabled or deliver audit events to shared external storage.
- Mount identical TLS, CA, and authentication configuration where those files
  are used.
- Keep clocks synchronized for logs and external integrations. Valkey supplies
  the shared limiter clock, and PostgreSQL supplies the task-lease clock.
- Use graceful termination and allow at least the worker shutdown timeout
  before forcibly killing a pod.

For a single-host installation, continue to use
[Single-Host Container Deployment](deployment.md).

## Operator monitoring

Use the [shared operator package](../observability/README.md) for Grafana dashboards,
Prometheus recording and alerting rules, SLO definitions and response runbooks.
The same assets work with the optional single-host stack, independently managed
Prometheus/Grafana installations, and Prometheus Operator. Pin the package to
your server release and scrape every process directly with deployment labels.
