# Task receipts and retention

Protected task receipts preserve submission deduplication after task details are
removed. They apply to imports, backups, direct exports, template runs, remote
target invocations and schema profiles submitted with an idempotency key.

## Retry behavior

A receipt binds a stable principal UUID and a protected idempotency-key digest
to the original request fingerprint, task UUID, kind and bounded outcome. It
contains no request body, raw key, credentials, result body or output bytes.
The independent repository key authenticates checkpoints and derives receipt
digests in separate domains. Changing that key does not create a fresh namespace:
an activated deployment rejects a mismatched or missing key.

New keyed tasks remain unclaimable until their exact admission generation has
been independently protected. A duplicate consumes no new task capacity,
credential approval or external effect. Matching retries return the existing
task while its details are available. A changed request conflicts during the
receipt window, even when dependencies have since changed or disappeared.

After details are removed, an authorized matching retry returns HTTP 410 with
only the stable task UUID, kind, expiry and reason. The caller must still own the
receipt and pass the selected authorization backend's task-read check. The
response grants no old integer task location, output access or cancellation
rights. External policy uses the resource identity `receipt:<task UUID>`.

Archive query receipts also bind the original collection and selected history
version to the submitting principal and the history authority in effect at
admission. For an empty selection the receipt retains its lookup point.
An available archive output protects its task details through the original
post-ready download window, including when the configured detail retention is
zero. A terminal request without an output can be purged in the same sweep.
After task details expire, a matching retry can return HTTP 410 only after
the caller passes the receipt's task-read policy and can read both the current
collection and the original historical scope. The same checks apply before a
changed request can return HTTP 409. If the archived scope cannot be verified or read, the receipt lookup returns
HTTP 404. These checks create no retrieval work.

Upgrade API, worker and control-recovery binaries together before admitting
reviewed archive queries. Older readers reject the new protected metadata. If
rolling back, use a recovery procedure that preserves the latest deletion and
task-receipt authority with binaries that understand its format.

The deduplication duration is captured at admission and anchored once at the
first known terminal outcome. Retries and restore do not extend protected terminal
deadlines; active work never
expires merely because time has passed. Terminal anchors are independently
protected before receipt retirement advances the monotonic expiry floor. Only
then can a reused key create another generation. An old admission ticket cannot
activate that generation.

### HTTP outcomes and consumer actions

The same rules apply to keyed import, backup, export, template export, remote
invocation and schema-profile submissions. Treat these as distinct outcomes:

- HTTP 202 for a recognized request returns its existing task. Continue reading
  that task; do not assume the operation executed again.
- HTTP 409 with `reason: idempotency_key_conflict` means the key still identifies
  a different protected request or kind. No new work was created. Do not replace
  the key automatically to get past the conflict.
- HTTP 410 with `reason: task_details_expired` recognizes the original submission
  after its details were removed. No work or capacity reservation was created.
  Keep the receipt outcome; do not turn this response into a new submission.
- After independently protected receipt retirement, normal admission can accept
  the key as a new generation and return HTTP 202 with a new task reference.
  That is new work with new effects. A client clock, HTTP 404, or HTTP 410 does
  not prove retirement or authorize it. Require an intentional new user request.

For example, a changed protected request returns:

```http
HTTP/1.1 409 Conflict
Content-Type: application/json
Cache-Control: no-store

{"error":"Conflict","reason":"idempotency_key_conflict","message":"The idempotency key identifies a different protected request; no new work was created"}
```

A recognized submission with removed details returns:

```http
HTTP/1.1 410 Gone
Content-Type: application/json
Cache-Control: no-store

{"error":"Gone","message":"Task details have expired; the original submission is still recognized; no new work was created","reason":"task_details_expired","task_identity":"00000000-0000-4000-8000-000000000001","kind":"export","expires_at":null}
```

Both responses preserve the standard `error`/`message` envelope so existing
clients can explain the outcome without parsing prose. Neither response includes
`Retry-After`. The receipt's `expires_at` is its
deduplication deadline, when known; it is not a result-availability deadline or a
promise that a later retry will be accepted. Preserve unknown optional response
fields and handle unknown reasons using the HTTP status without parsing messages.
Shared examples live in
`tests/fixtures/lifecycle/task_submission_outcomes.json`.
The server's HTTP tests exercise these examples for every keyed submission kind.

Task/result inspection still requires current authentication and permission.
An authorized retained task can report an expired output as HTTP 410. A missing
or already purged task/output returns HTTP 404; an unauthorized request follows
the route's permission-safe denial behavior. Neither response grants output
access, a different principal's receipt, or permission to submit new work.
The existing output routes may use the general `ApiErrorResponse` shape for
expiry; the submission receipt response above is a separate typed contract.

## Upgrade and activation

Complete the [Project 3 offline migration](deployment.md#project-3-workload-lifecycle),
reconcile grants and deploy matching binaries with the same independent
control repository and authentication key.
Keep these outside supported database rollback, following
[deletion recovery](deletion_recovery.md). The migration leaves receipt protection
disabled until explicit activation; existing behavior remains available during
this initial state.

Every command below requires `--control-recovery-directory` and
`--control-recovery-key`, or their `HUBUUM_CONTROL_RECOVERY_DIRECTORY` and
`HUBUUM_CONTROL_RECOVERY_KEY` environment variables. Initialize a new repository
using the existing control-checkpoint bootstrap procedure before activation.

```bash
hubuum-admin --task-retention status
hubuum-admin --task-retention preview
hubuum-admin --task-retention enable --task-retention-confirmation '<preview confirmation>'
```

`status` waits up to one second for the publication lock. While another
publisher finishes, a waiting status command can reserve the next session
by locking the repository directory. Task admission and worker maintenance
honor that reservation across local processes. The directory lock requires
local Unix advisory locking and adds no repository files. It releases when
the wait ends or the process exits. Status must still acquire the exclusive
publication lock, authenticate the current checkpoint and check the primary
against it. If the wait expires, retry the busy command.

Review the preview before enabling: the first finite legacy deduplication window
uses original terminal timestamps, so an old terminal receipt can become eligible
for retirement immediately. The preview reports a bounded sample, not an exact
whole-database count. Its confirmation binds the current authority and policy.
Repeat `enable` while its report says `more: true`; each invocation handles a
bounded backfill batch and protects its progress. New keyed submissions are
unavailable during backfill. The final transition to protected operation requires
all legacy candidates and pending acknowledgements to be resolved and the new
activation checkpoint to be durably read back.

Backfill preserves original identity and clocks. It never reconstructs an
unprovable original request from a redacted or expanded payload. Those legacy
requests return a conflict rather than executing again during their window.
For a keyed archive query, backfill checks the retained collection and exact
version or as-of instant against the stored request digest. A matching retry
refers to the original task and source pin. Reusing the key with a changed
query produces `idempotency_key_conflict`.
Existing tasks are grandfathered out of detail expiry; activation does not
silently apply a new deletion deadline to old details.

The default deduplication window is seven days after terminal completion; detail
expiry is disabled. Policy changes affect subsequent admissions. An update
compares the policy revision: concurrent receipt settlement does not invalidate
it, while a competing policy edit requires reading the latest policy before
retrying. Hold creation and release similarly compare the captured decision for
that hold ID, preserving concurrent receipts and other holds. For example:

```bash
hubuum-admin --task-retention set-policy \
  --task-retention-deduplication-seconds 604800 \
  --task-retention-details-seconds 86400
hubuum-admin --task-retention run
```

Omitting `--task-retention-details-seconds` in `set-policy` disables detail expiry
for subsequent admissions. The `run` command performs one bounded maintenance
pass; normal workers continue eligible work automatically.

## Holds, outputs and bounded cleanup

When another publisher holds the independent repository, background workers
leave cleanup due and continue already admitted task work under the current
application permit and task execution checks. Explicit cleanup commands return
the retryable repository-busy refusal. Missing or changed keys, invalid evidence
and filesystem failures remain errors. A deferred attempt performs no retention
mutation or completion acknowledgement.

Each process with task execution enabled runs one maintenance loop alongside
its configured task claimants. Cleanup retains its own application admission,
maintenance/quarantine checks, execution scope and shutdown handling. Its local
schedules avoid backend polling between cleanup intervals. A bounded pass can
continue pending work without making a queue claimant wait for that pass;
protected admission activation wakes the queue separately. Productive passes and
repository-busy refusals normally retry after a 100 ms pause. While grouping
new detail expirations, a worker pauses for 300 ms if it found no pending
admissions or purge manifests and selected fewer receipts and reservations
than the expiry limit. This gives task claims and completions more time to
use the shared control row. A pending history retry keeps the 100 ms pause.
The current worker poll interval caps both pauses. Idle, blocked-only
and failed passes use that poll interval. Shutdown or a runtime settings
change interrupts the wait. Artifact cleanup uses the same maintenance loop.

Worker processes sharing a recovery repository also share the short pause
between protected cleanup passes. After a successful pass, a worker
writes a 16-byte scheduling hint to the existing `LOCK` file while
holding its exclusive lock. The hint gives a retry time at most 100 ms
ahead, capped by the poll interval in the current task policy. A peer
that sees a future time within its own short retry interval releases
the lock before reading the checkpoint. It retries after the normal
short pause. No worker has to stay alive to release a turn. Workers
ignore stale or implausibly distant times and leave unknown file
contents untouched. Older versions ignore the hint.

The timestamp is only a scheduling hint. It grants no authority, carries
no receipt state and needs no recovery. Any worker that proceeds must
still authenticate the checkpoint. Admissions, status reads, recovery and
explicit administrator sweeps ignore the hint.

Each detail purge consumes one retained recovery manifest even when it covers
only one task. After preparing a detail manifest below its task or row limit,
a worker waits until three seconds after preparation before selecting another
new detail batch. The worker releases publication ownership between passes.
It continues processing prepared manifests, expired outputs, pending admissions
and receipt expirations. This scheduling hint is local to each process and
resets on restart. Explicit administrator sweeps bypass it. Original deadlines,
eligibility checks and the 1,024-manifest ceiling still apply.

PostgreSQL considers expired tasks in task ID order. It skips tasks that
already have a purge target for the requested scope before checking holds
and dependencies. A held task leaves room for the next candidate. The
worker checks blockers again after locking the parent row. If another
writer changed that row while the worker waited, the worker leaves the
new version for a later sweep. Each preparation locks at most 64 matching
parents and commits separately, so new admissions can proceed between
preparations.

Task visibility compares stable UUIDs directly against retained targets, and
queue claims use an index matching their status, kind and creation order.
Retained decisions therefore do not require a full target scan for each claim. Explicit administrator sweeps use the same
protected cleanup service. Their reports describe the exact verified
completion checkpoint, even when another publisher subsequently acquires the
repository. Receipt expiry can reuse an existing checkpoint only if it covers
the selected revision, exact generations and original terminal anchors.

When a sweep has both receipt expirations and pending purges, one checkpoint
acknowledges the expiry floor and removed generations and protects the exact
purge intents. This saves one publication under the exclusive repository lock.
If intent preparation fails, the sweep still attempts to acknowledge receipt
expiry and returns an error without deleting task data. Physical cleanup
requires a verified intent for each manifest and a separate checkpoint to
acknowledge completed removals.

Use stable UUIDs when retrying hold commands:

```bash
hubuum-admin --task-retention hold --task-hold-id '<hold UUID>' \
  --task-hold-task '<task UUID>' --task-hold-reason legal
hubuum-admin --task-retention release-hold --task-hold-id '<hold UUID>'
```

Holds can have a fixed `--task-hold-expires-at` timestamp; otherwise they remain
until explicitly released. Released hold decisions remain in protected authority.
Publishing their release is required before a previously protected purge may use
that release. A new hold still blocks deletion immediately.

Cleanup protects an immutable manifest before deleting its selected scope and
protects completion before acknowledging removal. One manifest contains at most
64 distinct task UUIDs. Each pass has an aggregate budget of 1,000 persisted rows
and 16 MiB of measured row input, including owned children. Oversized indivisible
rows block explicitly. Held or blocked targets do not prevent progress on other
eligible targets.

One pass can prepare and process up to eight fixed manifests under that shared
budget. It publishes their intents together and protects all completed removals
before returning acknowledgement. Interrupted completion publication is repaired
at the start of the next pass. Receipt retirement uses a separate batch of up to
1,000 metadata references, with exact terminal-anchor checks and a protected
expiry floor; it does not inherit the 64-task physical manifest limit.

Detail cleanup preserves available outputs, repair reports without an expiry,
active dependencies and required provenance. Expired export, backup and profile
outputs use a separate manifest scope, so their cleanup does not depend on detail
expiry. Global audit records retain captured stable task identities even after a
task row is removed. Scoped task reads disappear when their purge intent becomes
effective. Reads already started under an earlier database snapshot may finish;
retention cannot retract bytes already delivered.

Published task-owned artifact chunks, manifests and reservations participate in
the protected purge. Their independent verification digest preserves this
requirement after an output reference or its original task disappears.
Each physical row consumes the same batch row/byte budget. Reservations remain
charged through the local producer cleanup grace and until the physical
obligation has been retired. A removed output catalog row alone is not evidence
that its bytes are gone.
An abandoned unpublished attempt becomes eligible once its task is terminal;
it does not wait for a result-availability window that never began.
Unpublished staging also retains its existing lease-fenced cleanup path, so an
abandoned attempt can release capacity during a retry. Both adapters pin current
holds before that cleanup; a hold still prevents removal.

### Result availability and reconnecting

Existing task discovery is principal-owned rather than session-owned. After
re-authentication, list `/api/v1/tasks` with the appropriate kind/status filters
and use the returned links. Closing a browser or local wait does not cancel the
task. Each later read checks current authorization again.

For new export and backup results, the configured output lifetime starts at
atomic successful completion. Preparation time does not consume that window.
Configure `HUBUUM_EXPORT_OUTPUT_RETENTION_HOURS=48` and
`HUBUUM_BACKUP_OUTPUT_RETENTION_HOURS=48` for a two-day post-ready window.
The terminal task's `finished_at` is the ready-time anchor;
`details.export.output_expires_at` or `details.backup.output_expires_at` is the
availability deadline. Detail cleanup preserves discovery while an output is
available, even if its detail policy would otherwise expire sooner. Receipt
deduplication has its own independently protected window.

Restoring a recorded result preserves its original deadline. Retrieval does not
extend source-version retention or override erasure, holds, or current
authorization. For exact-version and as-of collection archive requests,
`HUBUUM_ARCHIVE_RESULT_RETENTION_SECONDS` defaults to 172800 seconds (48 hours)
from publication. A new authorized session can rediscover the task by UUID and
download its result until the original deadline. The delayed-provider test covers
next-day access across API and worker restarts. Live AWS retrieval remains disabled.
See [archive result availability](history_archive_reads.md).

Receipt authority has independent limits of 16,384 records and 12 MiB. Admission
reserves each record's worst-case terminal growth, so the byte limit can be reached
before the count limit. Each receipt must fit 1,024 encoded bytes. Retention
authority has a separate 4 MiB limit, at most 1,024 manifests, 64 policy revisions
and 1,024 retained hold decisions. These are safety limits, not promises that all
maximum populations fit simultaneously. Capacity exhaustion refuses new protected
work instead of discarding applicable obligations.

## Erasing one receipt

An operator can erase a terminal receipt's principal, request fingerprint, task
reference, outcome and archive authorization scope after protected task-detail
removal finishes. A current hold blocks erasure. The operator reviews the task's
stable UUID to obtain a receipt generation and its original deduplication
deadline. Use the control repository and key configured for this deployment.

```bash
hubuum-admin --task-retention review-receipt --task-receipt-task "$task_uuid"
hubuum-admin --task-retention erase-receipt --task-receipt-generation "$reviewed_generation"
```

Repeat an interrupted erase command with the same generation. A successful
report returns `managed_erasure_complete: true` after the operator has
verified the managed checkpoint payloads. Both the current checkpoint and its
predecessor omit the erased receipt. Existing purge manifests retain the
stable task UUID needed to suppress resurrected task details. Physical database
backups, WAL archives, replicas and separately retained exports have their own
retirement procedures.

A principal-specific keyed digest, random generation and original deadline
continue to suppress duplicate work. A retry of an ordinary keyed task returns
the following response after erasure. Archive-query retries return HTTP 404
because erasure removes the historical authorization scope. Clients must keep
the original key and avoid automatically submitting fresh work.

```http
HTTP/1.1 409 Conflict
Cache-Control: no-store
Content-Type: application/json

{"error":"Conflict","reason":"idempotency_key_reserved","message":"This key is reserved through its original deduplication window. No new work was created."}
```

After the deadline, an independently protected sweep releases the reservation.
An intentional new admission gets a fresh generation. An erase command naming
the old generation cannot erase the replacement.

The [Project 3 migration](deployment.md#project-3-workload-lifecycle) includes
erased-key reservations. Reconcile runtime grants and upgrade every checkpoint
reader before the first targeted erasure.
Downgrade requires completing interrupted erasures and sweeping all reservations
after their original deadlines. Keep a compatible reader for signed checkpoints
containing reservations.

## Recovery and retained evidence

The signed checkpoint contains independent deletion and task-control revisions.
Ordinary admission, terminal settlement and retention advance task authority
without invalidating unrelated application's deletion fences. A checkpoint keeps
the latest complete state; it is not an unbounded operation log.

After physical recovery, `--recover-control` restores compatible authority while
leaving the application quarantined. `--reapply-control` settles old nonterminal
tasks and orphaned unresolved receipts as recovery-unknown, establishes their
fixed settlement anchor, reapplies retained output/detail purges, independently
protects the exact completion and only then releases the recovered incarnation.
Logical restore preserves authority and follows the same reapplication rules.
A prior removal receipt is never proof that an older restored copy is absent.

Backups predating stable task and principal identities can synthesize new UUIDs
on restore. Such derived identities cannot prove that an old purge target is
absent or that an old receipt belongs to a different person. With retained purge
decisions or receipt ownership, unresolved correspondence keeps recovery
quarantined. Use a backup carrying matching stable identity evidence; removing
the independent evidence would discard the promised recovery protection.

The repository retains the current checkpoint and its predecessor. It collects
only authenticated superseded files after durable latest-reference readback.
Unknown, conflicting and unrelated partial files consume capacity and are not
silently removed. Publication may complete an interrupted candidate only when
its existing contents are the exact prefix of the expected unpublished bytes.
Repository entry and byte caps include staged files and temporary references.

Checkpoint metrics use bounded operation labels and include actual encoded and
verified work, file reads/writes, synchronization, collection and lock contention.
Set `HUBUUM_CONTROL_CHECKPOINT_MEASURE=true` to include a cumulative
`checkpoint_measurement` object in administrator retention reports. It measures
this administrator process only and changes no lifecycle behavior; aggregate
separate invocations explicitly when measuring a multi-command operation.
For time spent under the worker lock, use the
[per-sweep debug event](../observability/runbooks/task-queue.md#investigating-a-long-cleanup-pass).

Purge decisions and hold releases currently remain for the full lineage. This
does not erase other backups, WAL, artifacts outside the selected scope or prior
downloads. Receipts keep sensitive matching fields in explicit bounded records
for a later authorized targeted-erasure operation; retention alone does not claim
that separate erasure capability.

## Scheduler integration

Concurrent protected admissions share one verified publication session for at
most 32 requests from the same storage handle. One or two requests wait
2 ms when there are no other local reservations in progress. A burst arriving
during that interval can extend the wait to 10 ms in total. Larger groups
wait up to 10 ms and full groups proceed immediately. The batching delay
does not renew a protection deadline. Their exact-ticket activations may
overlap while that session stays locked. PostgreSQL activation holds shared
deletion and retention authority locks through its transaction, plus the exact
task row lock. A worker can only lease a protected task after its exact
activation commits.

PostgreSQL takes the deletion authority lock first. Each receipt update
creates a new version of the retention control row. At `READ COMMITTED`,
claims coordinate with full writers using a transaction advisory lock.
This lets a worker lease a task without locking the row that changes
each time another worker completes an import.

| Operation | Locks after deletion authority, in order | Can run alongside |
| --- | --- | --- |
| Ordinary claim | Shared advisory lock on `(785, 2)` | Activation and import completion |
| Exact activation | Control row `FOR SHARE` | Other activations and ordinary claims |
| Import completion | Exclusive advisory lock on `(785, 1)`, control row `FOR NO KEY UPDATE` | Ordinary claims |
| Admission, other completions, recovery, purge, policy and hold changes | Exclusive advisory lock on `(785, 1)`, control row `FOR UPDATE`, exclusive advisory lock on `(785, 2)` | None of the above |

The first key queues writers before they reach the control row.
A full writer waits its turn before it starts blocking new claims. It
must wait for existing claims to end before it can proceed. Locks last
through commit or rollback. A claim reads the header after its wait.
At other isolation levels a claim keeps the control row lock
(`FOR KEY SHARE`) so PostgreSQL can reject a stale transaction snapshot.
See the [worker measurements](performance/task_receipt_writers.md).

The capacity lock still serializes scheduler turns. A claim cannot use the
retention revision it reads to change a receipt. If a waiting archive task
is due, the worker ends its poll and rechecks the task under the full lock
in a new transaction. A stop during that check can settle a receipt.
History expiry workers take the full lock from the start. The lease, worker
binding, event and execution fence still commit together. Completion checks
the execution fence, lease and stop state before committing the terminal
outcome and any receipt change.

### Checkpoint publication

Before returning HTTP 503 for a busy repository, an admission batch waits up to
one second to acquire the cross-replica publication lock. Each attempt reopens
the repository and checks its key; an acquired session verifies current recovery
evidence. Authentication and recovery failures still fail immediately. Waiting
does not renew a task deadline or authorize execution without its exact proof.
The bounded group is selected after session acquisition, so requests arriving
during lock contention or verification can share that session. If the wait
expires, only requests already queued when it began receive the busy response.
Later arrivals keep their place for the next publisher. This can add one
bounded wait for those arrivals. The
`hubuum_control_checkpoint_admission_timeouts_total` counter counts live
waiters refused for this reason. A single timeout can affect several waiters.
It excludes administrator probes, failed key checks and individual lock polls.

The publisher selects the group once. It first activates the oldest consecutive
requests already covered by the verified checkpoint. If the group also has
unprotected requests, the same session publishes once for the rest. Both
phases share the 32-request limit. A failed publication leaves the first
phase's activation results intact. New arrivals wait for the next session.

For each checkpoint, the publisher reads the application fence once for the
activation group. Worker recovery also reads it once for its bounded group of
pending admissions. Each task still requires its exact ticket in the verified
checkpoint. Storage checks the fence and ticket again inside every activation
transaction.

PostgreSQL builds
complete snapshots as JSON text for direct decoding into validated domain types;
stored receipt and authority records remain JSONB. The publisher can reuse the exact
immutable payload it just signed and read back; every session still checks the
independent files, authenticated HEAD, digest, key and durability afresh.
At most three authenticated decodings are retained per configured receipt
service, covering the current, previous and collectible checkpoint. Collection
also reads and checks the actual file and signing key before reuse, charges the
same byte budget, and independently checks that the current checkpoint supersedes
the candidate. Missing, changed or unauthenticated files cannot be collected by
consulting the cache alone.

Protected receipt and detail maintenance runs at the configured task-worker poll
interval, including after an idle pass. It does not inherit the legacy output
cleanup interval (300 seconds by default). Each pass still releases publication
ownership; productive or contended passes use the shorter publisher pause.
Its row, byte and manifest bounds remain in effect. Legacy output and artifact
cleanup retain their configured interval.

Receipt activation and task visibility are checked while choosing each queue
head, before scheduling counters or worker leases advance. A pending receipt,
retained purge restriction or unavailable recovery binding cannot execute or
block an eligible task behind it. Memory and PostgreSQL retain this behavior
for ordinary selection and overdue promotion.

This layer advances the SDK train from scheduling's 0.15 to 0.16. Upgrade all ten
SDK crates together and implement the complete retention and combined recovery
proof contracts. The earlier scheduler P3/P4 report predates retention's
additional receipt checks. The [Project 3 scope decision](performance/task_retention_measurement.md#29-december-2026-scope-decision)
accepts the implementation while P6 remains unqualified.
