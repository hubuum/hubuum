# Collection history archive reads

The archive query API retrieves a single collection version by UUID or as of a
timestamp. The standard worker reads the captured primary row or a verified
[archive segment](performance/history_segment_prototype.md). Production AWS
retrieval is disabled. The [internal timeline reader](lifecycle_archive_contract.md#internal-collection-timelines)
can reopen a prepared window under a new login for the same principal.
Timeline and predicate search remain unavailable over HTTP.

## Submit and download a query

Check `GET /api/v1/config/lifecycle` for the modes available to the current
credential and connection. Submit up to 4096 bytes of JSON to
`POST /api/v1/archive-queries` with a bearer token and an `Idempotency-Key`.
For example, this selects the collection version effective at midnight UTC.

```json
{"collection_id":12,"point":{"kind":"as_of","at":"2026-12-01T00:00:00Z"}}
```

For an exact version, use `{"kind":"exact","version":"<version UUID>"}` as the
point. A successful submission returns HTTP 202 with `id` and `task_identity`.
Poll the task URL in `Location`. The `Link` header gives the download URL,
`/api/v1/archive-queries/{task_identity}/output`. After signing in again, list
`GET /api/v1/tasks?kind=archive_query` and follow `links.archive_output`
on the visible task. An authorized retry with
the same key and query returns the original task. A changed query can return
409 after the server checks access to the original.

Both the task list and individual task response include `archive_result` when
the collection reference is visible. Its `state` is `not_produced` before
publication. A published result reports `available` or `expired` with its
original UTC `expires_at` deadline. If the result has been removed, discovery
can report `expired` before that deadline. Older tasks may lack this field or
report `unknown`. Download checks current access to the historical version.
Requesting a fresh result after expiry is a new submission with its own key.

Once the task succeeds, an authorized session of the submitting principal
can download its complete JSON document. Inspect `coverage` even when the
HTTP response succeeds. The document includes the selection, capture time and
UUID, and the selected row when available. New results also identify the
catalog generation captured at submission. `Content-Digest` contains the
base64-encoded SHA-256 of the entire body. The server sends identity encoding,
disables caching and serves complete documents for range requests. Read
`X-Hubuum-Result-Ready-At` and `X-Hubuum-Result-Expires-At` for the UTC
download window. An unavailable result returns 404.

Submission and download require an HTTP/1 connection on which the server
can confirm that its response has drained. The server closes that connection
after each archive response. On supported listeners, budget one additional
socket descriptor per connection for this check. Windows listeners and multiplexed connections currently
report these modes as unsupported.

See the [archive result contract](lifecycle_archive_contract.md) for shared
request and response examples, the distinction between an empty answer and
incomplete coverage, and the checks required before displaying a result.

## Archive request audit events

A caller with `ReadAudit` on the original collection can filter
`GET /api/v1/events` by the stable archive task UUID using `operation_id`.
The collection UUID captured with the event must still match the authorized
collection. Older system-only records and records published after the
collection was removed remain available to unscoped administrators.

The `lifecycle.data_request.requested` event
commits with the queued request. When protected task receipts are enabled, the
event commits when the receipt activates. Replaying an accepted key preserves
the first event. A delayed provider produces `lifecycle.data_request.provider_wait`
when the worker first commits its checkpoint and releases its execution slot.
Subsequent provider polls and worker restarts reuse that checkpoint. A directly
readable source proceeds to preparation without a provider wait.
The authorized worker records `lifecycle.data_request.preparing` on entering
preparation under its task lease. This happens once per capture across worker
replacement. A status check or a provider poll leaves that phase unchanged.

The `lifecycle.data_request.ready` event commits with the
verified result and terminal task transition. Its `availability` records the
actual publication time and result deadline. Rolled-back publication leaves
the request without a ready event.

A verified result can describe a source that could not be verified. When a
pinned artifact is missing, a check detects corrupt data, or a dependency is
unresolved, the same transaction also records `lifecycle.archive.integrity_failed`
under the original request and collection. Its reason is `verification_failed`
for corrupt data or `evidence_unavailable` for missing evidence. The result
still reports its own coverage. A missing publication requires confirmation from
its registered destination. An unregistered destination or a provider unable to
confirm absence yields unavailable coverage. An unknown exact version, unavailable service,
unsupported format or exhausted read allowance supplies no integrity finding.

When a worker commits a terminal failure, the collection audit records
`lifecycle.data_request.failed` with the original task UUID. The event omits
private task diagnostics and provider details. A retry by the former lease
owner cannot add another failure. A restored legacy task whose original
principal or collection is unresolved retains its ordinary task failure event.
A terminal cancellation records `lifecycle.data_request.cancelled` once. A running
request can still be stopping when its cancellation is accepted. The audit
records settlement, the original submitting principal and the bounded reason
`cancel_requested` or `deadline`. An immediate user cancellation includes the
stable identity of the caller who cancelled the task. A worker or system
settling an earlier stop records its own actor kind.

These events retain the original collection and submitting principal UUIDs.
The ordinary audit retention policy applies. The ready event describes result
availability. Download still requires current source and caller authorization.
Administrators can preview the accepted, ready, failed, cancelled and expired
transitions using a granted webhook template for the original live collection.
They can also preview a confirmed `lifecycle.archive.integrity_failed` event.
This event uses revision 5 of the request and carries a single reason,
`verification_failed` or `evidence_unavailable`. A separate ready event at
revision 6 can describe the verified result with incomplete source coverage.
Previews include the scoped request UUID. Only ready and expired results
include the original availability window. Previews omit principal identities, provider
diagnostics, result locations and access credentials. Preparation and provider
wait are audit-only. Live delivery stays disabled.

Filter by the warm movement task UUID to follow a closed collection version.
The collection audit records four distinct transitions.

| Transition | What committed |
| --- | --- |
| `lifecycle.archive.transfer_started` | The worker claimed the original version and destination before writing the file. |
| `lifecycle.archive.verified` | The worker recorded the destination verification checkpoint. |
| `lifecycle.archive.published` | The catalog accepted the verified destination under the expected generation. Readers may still need the hot copy. |
| `lifecycle.archive.source_retired` | The worker removed the hot row after reviewing the source, policy and readers again. |

Each event identifies the original task, initiating principal, trigger, policy
revision, warm destination and artifact. The events share the original
publication's one-member manifest. After ordinary audit retention, a reader
with `ReadAudit` on the original live collection can still retrieve the exact
resource and version by event UUID. If the collection has been removed, an
unscoped administrator can retrieve the member.
A retry of an already recorded checkpoint or publication keeps the original
revision. A blocked retirement leaves the hot row in place.

For a warm movement, a granted webhook can preview publication and source
retirement. Transfer start and verification are audit-only. Removing the hot
row can leave retained captures and the authorization needed to read the
archive. The retirement event makes no claim that these copies have been
erased. Live delivery remains disabled.

## Supported mode

Catalog reads, initial captures and reads through the submitting handle require
their original application/deletion permit and live registered runtime owner. A missing, retired, mismatched
or stale owner fails closed. Captures preserve their original application image,
deletion revision, runtime owner, stable principal/resource/version identities,
catalog generation and deadline across segment I/O. They never refresh an old
permit. Configured permission checks apply before admission, execution and result
access, including current and captured collection names. Changing authorization
invalidates access without returning payloads or coverage to the rejected caller.
The original runtime and application fence are rechecked after external
authorization completes, before admitting a handle or returning a result.

The [Project 3 offline migration](deployment.md#project-3-workload-lifecycle)
installs the shared history-authority checks and original publication/producer
entry. Both adapters accept Legacy before retained expiry and OnlineV1 with its
original history scope. Unknown protocols, schema or permission errors fail
closed. There is no configuration or TTL bypass. A retained collection-expiry
member makes archive capture unavailable for that resource; a descriptor cannot
restore access through archive fallback.

Production still registers Legacy. These adapter boundaries do not establish
complete production transport or online-expiry acceptance. Never edit shipped
migration history to activate expiry. Keep matching recovery tools for
retained history authority, expiry membership, publications, catalog records
and query pins. Downgrade guards protect retained state.

## Archive tasks and upgrade

The submission service checks the collection's current and historical permissions
before placing a fresh keyed query on the task queue. Reviewing the historical
version and name requires no payload read or source pin. If a concurrent write
changes the selected version before admission, the caller can retry the same key.
The task and the original source pin share a UUID and commit together. Retries
return the existing task even after a later publication changes the catalog.
Before reporting that a key was used for a different query, the service checks
permission to read the original task and its original historical collection.
A caller who has lost that permission receives the same unavailable response
as a caller who cannot see the request.
The query uses the ordinary task capacity pools with its own class limits.
A replacement reader can prepare the same primary row or published segment after
the admitting runtime exits. The original task must still permit execution and
access to its output. The reader checks current task-read permission, the
submitting and current token scopes, and the collection's current identity and
permissions. A captured row also requires historical permission.
A query before collection creation keeps its complete empty result. An unknown
exact version keeps its unavailable coverage.

An unenrolled task reports `Preparing` during source preparation. A verified
segment read spends the original capture's budget. Cancelling the task or
revoking collection access prevents delivery even after preparation. Task
cancellation also releases that task's provider subscriptions. Another request
for the same block keeps its subscription and the shared physical charge.

When a delayed provider serves the selected destination, submission resolves
the exact publication before admitting the task. Storage reserves every block
with the task and its original source pin. A conflict on any block rolls back
the whole admission, leaving the original idempotency key available for retry.
The provider receives a dispatch grant only for a newly reserved physical
version. A second authorized request for the same blocks with a different
idempotency key joins the existing restore, even if the first dispatch reply
was lost. Retrying the second key returns that same second task. Cancelling
the first task leaves it without a result. The second task can still deliver
its own result once a worker verifies the blocks using the saved tickets.

After a lost dispatch reply, a worker can still observe that the exact block
is directly readable even if all consumers have cancelled. A later authorized
task can use that observation without issuing another restore. The physical
charge remains because the original dispatch was never acknowledged.

After the provider acknowledges the original dispatch, a destination worker
obtains a fresh observation. It releases the physical reservation once the last
consumer leaves and the exact version is directly readable, or once a verified
temporary copy has expired and the version is back in archive storage. An expired
S3 restore header still present on the exact version retains the physical charge.
Each pass releases up to sixteen attempts. The database moves their attempted
block counts and bytes into cumulative counters. A missing publication, an
unconfirmed dispatch, an expired poll lease or a local timeout keeps the
charge. Earlier binaries leave their original dispatch owner unknown.

An authorized reservation for the same block and provider ticket joins the
outstanding attempt. After settlement, a new retrieval of the same block gets
a new attempt UUID and incurs a new physical charge. A dispatch confirmation
or poll from the previous attempt cannot release the new charge. Each settlement
adds one attempt and its block size to the cumulative counters. Repeating
cleanup for that attempt leaves those counters unchanged.

A database operator can inspect outstanding and released work in one snapshot.

```sql
SELECT attempts, reserved_bytes, released_attempts, released_bytes
FROM hubuum_control.archive_retrieval_capacity
WHERE id = 1;
```

The [Project 3 migration](deployment.md#project-3-workload-lifecycle) installs
retrieval settlement accounting. Downgrade refuses after physical settlements
have added to cumulative accounting.

The standard worker processes directly readable sources in its first claim.
When the provider is still preparing a copy, storage rechecks the original
subscription and task lease before recording a wait. This releases the
execution slot and preserves the task UUID, source pin, original deadline and
cumulative charges. If the provider cannot be reached, the consumer remains
waiting while the original deadline and polling budget allow another attempt.
A missing or corrupt block prevents delivery.
A replacement worker can resume a wait fifteen minutes
after it was recorded. Later changes to the task or submitting credential
preserve that clock. Each scheduling pass considers one due wait and uses normal task
scheduling for its next claim. A lost execution lease also returns the
original archive task to the queue.

A worker holding the task lease can stage the prepared result in the primary
artifact store. It reserves space before encoding the collection's public fields,
original catalog generation, selected version, validity interval and coverage. An empty or unavailable result
has a null row and retains its specific coverage. The worker seals the artifact,
reads its blocks back to verify the digest, then rechecks access to the captured
source. Staging uses the input deadline. Publication checks the original source
and worker lease again, then records the verified artifact, its expiry and the
successful task event in one transaction. The result has its own retention
window starting at publication. Set `HUBUUM_ARCHIVE_RESULT_RETENTION_SECONDS`
to change that window. Its default is 172800 seconds (48 hours).
The worker releases its source reader after
the read task has joined and the artifact store has confirmed publication or
accepted cleanup of the staging attempt. If cleanup is unconfirmed, the
reader remains registered. A new authorized session can read the verified
document by stable task UUID after the input pin expires. The reader checks
task access, the submitting token's scope and the current and original
collection permissions before opening the artifact and again before returning
the verified bytes. A completed task with a protected receipt keeps the same
download window. After expiry, the task's result link returns HTTP 404 and
task discovery reports an expired output while the details remain visible.
Its physical copy stays in the source version's erasure inventory until cleanup
removes the bytes. With protected retention enabled, a task hold preserves the
expired bytes until the hold is released. The public download still expires
at its original deadline.

An artifact maintenance pass records `lifecycle.data_request.result_expired`
against the stable request and original collection. Its occurrence time is the
published expiry, including when a worker resumes maintenance after that time.
The event carries the original principal and download window. A hold can keep the
artifact or a separate retention worker can already have removed it. Each
maintenance pass can record one expiry and process one physical cleanup batch.

The [Project 3 offline migration](deployment.md#project-3-workload-lifecycle)
includes result expiry, retrieval and task output storage. Every retained
published output needs original attribution from its capture, task or ready
event. If the available records disagree or all have expired, recover the
matching evidence or drain the affected outputs with their matching deployment.
When downgrading, let active preparations settle, finish pending download
windows and run artifact maintenance
until it records their expiry. The migration protects outstanding records from
being discarded by rollback.

The archive query task class inherits the existing export limits and scheduler
weight. Before downgrading, drain archive-capable workers, finish or cancel
tasks with a saved archive checkpoint, clean up retained result copies, and
settle outstanding accounting, receipts and physical retrieval obligations.

## Reopening an attached retrieval

A retrieval subscription belongs to the logical principal and capture UUID.
A newly registered reader can use that UUID after the original handle is gone.
It checks the original application image, deletion and history revisions,
active subscription, and source availability. The service checks both current
and captured collection permissions before disclosing progress or cancelling
the request. An authorized new login can repeat cancellation after losing the
reply and inspect the withdrawn state until the capture is reclaimed. Other
consumers keep their subscriptions. A different principal sees the same response
as for an unknown UUID. A pending or withdrawn subscription also fences reads
through the original handle, including a row prepared before cancellation.

Polling status returns the capture UUID, admission time, request expiry and
the observed source state. A readable source reports the earlier of request
expiry and temporary-copy expiry. Polling spends no read budget, even after
the source becomes readable.

Pending, missing, corrupt and expired temporary copies have distinct internal
outcomes. Once every attached block is readable, an independent read reserves 16 MiB
from the capture's 64-MiB cumulative read budget and reads the pinned segment.
It verifies the archive identity, interval and payload and repeats the authority
and availability checks before returning a row. The earliest temporary-copy
deadline and the capture's original expiry bound this read.

## Sharing a read allowance

An internal caller following a retained collection to its ancestors can
start a group with the leaf and join each new capture to its UUID. The
leaf owns one 64 MiB allowance. Every capture keeps its own selection,
generation, authorization and provider subscription. A member must share
the root's principal, application fence and history epoch. It cannot
outlive the root, own a nested group or change groups on retry.

Before segment I/O, each grouped read reserves 8 MiB and enforces the
same limit on actual work. The direct enrollment fixture separately
reserves the full 4 MiB format ceiling before each manifest discovery.
The ordinary 16 MiB attempt remains available to independent reads.
Larger grouped work can stop at the smaller allowance. There is no
automatic retry against a fresh independent budget.

| Three enrolled captures | Additional reservation | Root total |
| --- | --- | --- |
| Discover three manifests | 3 × 4 MiB | 12 MiB |
| Read each selection once | 3 × 8 MiB | 36 MiB |
| Resume the original pins under new readers | 3 × 8 MiB | 60 MiB |
| Attempt a further 8 MiB read | Rejected before I/O | 60 MiB |

The table groups charges by operation. Discovery and execution can
alternate. Child counters are already included in the root total.
Reservations survive a lost reply. No refund depends on a worker proving
that it stopped, and deleting a member cannot replenish the budget.
Status inspection remains available without spending additional bytes.
Withdrawing the root prevents new member charges.

These controls apply to explicitly grouped, non-task collection captures.
See the [storage contract](storage_boundary/contract.md#grouped-archive-reads)
and [adapter upgrade](storage_adapter_sdk.md#upgrading-from-019-to-020).

## Checking a collection path before access

An internal caller can pass the prepared leaf and its prepared ancestors
to `HistoryArchivePath::access`. Keep the results opaque until this call.
The leaf must own the read allowance. Supply parents in order and stop
before the built-in root. The root's durable identity proves where the
path ends. The service never returns a root row.

For an exact version, every parent lookup uses the time the leaf version
became valid. For an as-of lookup, every parent uses the requested instant.
Each historical row must name the next collection by both numeric ID and
captured UUID. Moving a segment leaves the original selection and catalog
generation intact. Current parent relationships cannot fill gaps.

The service checks the token scope and submits every live and historical
collection name to the configured permission backend in one batch. It
then checks the whole path in one storage snapshot. The caller's identity
and groups, collection identities and names, root boundary and every
reader must still match. For local policy the snapshot also verifies
administrator membership or read access to every collection.

All readers must share the same API request binding, if present.
After authorization, a mixed group returns no rows or metadata without
opening the final snapshot. Reusing a capture ID fails validation.

For example, if a reader is withdrawn while the policy backend answers,
the snapshot rejects the entire path. A withdrawal committed after the
snapshot begins takes effect on the next check. The service checks all
deadlines again before releasing any rows.

| Condition | Result |
| --- | --- |
| Every link is verified and authorized | The full path in leaf-first order |
| A parent is absent, out of order, from another group or selected at another instant | `DependencyIncomplete` with no rows or pin metadata |
| A read exhausts its allowance or the encoded rows exceed 16 MiB | `BudgetLimited` with no rows or pin metadata |
| A grant is denied, a reader is withdrawn or a name changes during policy evaluation | Access fails for the whole path |

At most eight selections can fit the 64 MiB allowance at 8 MiB per
attempt, even without discovery. The service rejects longer input.
The snapshot spends no read allowance and holds no transaction open
during external policy evaluation or artifact access. External policy can
change independently. Public archive tasks still select one collection.
For explicit version references, use the separate operation below.

## Checking version dependencies

An archive descriptor can name other versions by UUID. For example, a
collection version can refer to a second version that requires a third.
The caller supplies all three prepared reads from the same group to
`HistoryArchiveDependencies::access`. The first selection can be exact or
as-of. Every other selection must be exact, even if an as-of lookup happens
to return the same row. This keeps an older required version from being
replaced by a newer one at the root's timestamp.

The caller must already know the collections and versions to prepare.
The service verifies each frame against its original descriptor, then
follows the version references from the first row. Supply each required
version once, in any order after the first. Two references can share a
single verified version. A missing reference, duplicate version, cycle or
unrelated extra row gives `DependencyIncomplete` with no rows, pins or
joint deadline. Corruption and exhausted read budgets retain their own
outcomes. All supplied readers require authorization.

Only the combined result can establish complete coverage. Reading one
dependent frame leaves its stored coverage at `DependencyIncomplete`.
Neither a standalone result nor a parent path can release that row.
The combined read uses the same final storage snapshot as a collection
path and returns rows in the supplied order. Its `available_until()` is
the earliest participating deadline. Eight pins, 64 MiB of cumulative
read reservations and 16 MiB of encoded rows remain the limits.

This internal operation covers retained collection history. Public tasks
still select one collection. It adds no automatic discovery, live provider
planning or source retirement.

## PostgreSQL catalog upgrade

Complete the [Project 3 upgrade](deployment.md#project-3-workload-lifecycle)
before starting matching readers and publishers. Existing JSONB
catalogs remain readable. A successful publication normally converts that
resource's catalog to the packed representation. Catalogs above the packed
row ceiling use the bounded JSONB representation. Both go through the same
owner and generation checks.

A packed row contains the resource and generation, version count, compressed
metadata, and the complete UUID and SHA-256 commitment of each version.
The database checks that the envelope matches the row and that its declared
length covers every commitment. The reader reconstructs and validates the full
logical catalog. The upgrade leaves existing query captures unchanged.

An older reader reports an upgrade error when it encounters a packed row.
The down migration refuses to proceed while any packed row exists. Roll
forward, or follow the documented [physical recovery procedure](deletion_recovery.md)
using the pre-upgrade backup, matching binaries and independent authority.

## Reading a warm filesystem destination

On Unix, set `--history-archive-filesystem UUID=ABSOLUTE_DIRECTORY` or
`HUBUUM_HISTORY_ARCHIVE_FILESYSTEM` to read published collection history from
one private filesystem destination. Supply the UUID registered by the writer
and the absolute path to its existing owner-only artifact directory. Use a path
without symbolic links. Every server or worker configured with this setting
needs access to the same root.
Startup checks the directory layout and registration. The administrator
configuration reports `history_archive_filesystem_configured` and keeps the
directory and UUID private.

When changing the active filesystem, keep each draining destination registered
on every API and worker replica with
`--history-archive-filesystem-reader UUID=ABSOLUTE_DIRECTORY`. Repeat the flag
for multiple readers or set `HUBUUM_HISTORY_ARCHIVE_FILESYSTEM_READERS` to
one registration per line. The active destination and all reader UUIDs must
be distinct. Startup verifies each registration. New warm movements still
use the active destination selected by policy. Existing captures and catalog
references select a reader by their original destination UUID. Configuring
a reader does not transfer data or authorize deleting the source. Finish
in-flight writes on the original destination before changing the active writer.
The administrator configuration reports the additional reader count. Unscoped
human administrators can also see it in `history_management.warm_filesystem_readers`
at `GET /api/v1/config/lifecycle`.

An exact-version or as-of query keeps its selected reader for the life of its
capture. Reads verify the published manifest and segment against the captured
reference. A sealed copy returns unavailable coverage even if another store
holds the same bytes. References to other destination IDs continue to use the
primary artifact store. An erasure plan reads each current and displaced copy
from the store selected by that exact reference. A failure to verify any
observed copy prevents admission of the rewrite batch.

An unscoped human administrator can review a proposed warm filesystem migration
with `POST /api/v1/admin/history-lifecycle/warm-migration-preview`. Supply the
registered source and active replacement UUIDs and a window for one resource.

```json
{
  "source": "d464fee3-c883-4e8e-a210-2df793d991c6",
  "replacement": "0eb57c70-470e-4abf-832a-b60399522571",
  "window": {
    "resource": "6c4defb6-f696-471d-b6d6-dad4188ce54f",
    "from": "2026-10-01T00:00:00Z",
    "until": "2026-11-01T00:00:00Z"
  }
}
```

The response lists up to 1,000 closed versions intersecting the half-open
interval, in stable version UUID order. Each member carries its original
validity interval and current catalog assignment (`source`, `replacement` or
`other`). The fingerprint binds the window, destination pair, application
incarnation, deletion fence, catalog generation and selected assignments.
An empty selection still has a fingerprint. A larger selection returns HTTP
413. A missing source reader returns 404 and an inactive replacement returns
409. To request the transfer, send the preview's `selection` and `fingerprint`
fields to `POST /api/v1/admin/history-lifecycle/warm-migration-runs`. The server
checks the current catalog and the effective policy for each source version.
The operation requires protected online execution and both registered filesystems.
A new task returns 202. Repeating the same active assignment as the original
administrator returns 200 with the original task. A catalog or policy conflict
requires another review. After the replacement is verified and becomes
authoritative, the task can wait for source retirement. Keep the original
filesystem registered during that wait.

The [Project 3 migration](deployment.md#project-3-workload-lifecycle) installs
the task index and the records that preserve migration ownership across restarts.
Roll forward if any warm migration task, attempt
or migrated custody record remains, or if physical retrieval work has been
settled. The downgrade refuses to discard this evidence.

Both archive window previews report `catalog_intervals`. With
`state=non_overlapping`, `gaps` lists the half-open `from` and `until`
intervals where the catalog has no member. An empty selection returns the
whole requested interval as one gap. With `state=overlapping`, the members
have ambiguous validity intervals and remain visible for operator review.
Hot-history availability and physical verification require independent checks.
Before removing a reader, also account for displaced copies, pinned reads,
provider retrievals, pending publications and erasure obligations across all
resources.

Run `hubuum-admin --control-status <repository> --control-checkpoint-key <key> --archive-destination <uuid>`
for a destination-wide review under the independent recovery checkpoint.
The `archive_destination_review.recorded_references` list reports current catalog
assignments, retained readers, historical locations, pending publication claims,
provider attempts (including detached attempts), unfinished movement tasks,
retained policies naming the destination, outstanding erasure sources
and recorded survivor replacements. Historical locations can represent copies
that were already removed. Reconcile them against their physical removal receipts.
After a migration switches the catalog, `migration_source_retirement` identifies
the draining destination and `verified_migration_replacement` identifies the
destination recorded by the committed handoff. Both references survive deletion
of the ordinary task row.
An earlier prospective policy can still apply to older closed versions.
The catalog check reads at most 1,000 resources and 64 MiB of logical catalog
metadata and stops at the first matching assignment. A limit or failed snapshot
returns an error. An empty list still requires draining policy and worker writes,
checking the filesystem and reconciling external copies before removing a reader.
With a matching active or draining filesystem registration, the separate
`archive_destination_filesystem` observation inspects its on-disk metadata under
the root lock. It counts staged, sealed, published, cleanup and tombstone entries
for this destination and its retained attempt and version indexes. The bound
is 10,000 entries across all three namespaces of the root. An unattributed
directory, unreadable state or exhausted budget fails the review. Without a
matching local registration, the report says `unconfigured`. The filesystem
observation follows the database snapshot. Stop all writers before relying on
a drain, and preserve the issuer and fencing tombstones.

After the lifecycle worker retires a closed collection version, submit the
same exact-version or as-of query to read it from the warm segment. The
retirement record supplies the original authorization facts and content
commitment. The worker checks the archived row against that commitment.
The caller needs permission for both the current collection and the historical
version. See [warm source retirement](history_retention.md) for the handoff.

## Catalog and captured inputs

A per-resource catalog persists its generation and explicit
`PrimaryCopiesRequired` coverage. Each descriptor preserves the logical version,
original closed half-open interval, payload commitment, dependency version UUIDs,
format version and immutable artifact reference. Locations contain destination,
object version, attempt and trusted manifest digest. Catalog descriptors contain
no payload. Publication checks the exact retained primary version and uses a
short generation-checked transaction. A stale generation requires replanning.
Within one publication, repeated entries for a version must agree on every
descriptor field, including its format and immutable location. Conflicting
entries reject the entire batch and preserve the previous catalog generation.
A later generation can still relocate a version whose logical content matches.

Admission takes a short snapshot of at most one matching hot collection version
and pins the selected catalog descriptor in the same transaction. PostgreSQL uses
one bounded statement for candidate selection and canonical collection presence.
A concurrent hot closure cannot alter the captured row. Catalog replacement
cannot rebind an admitted pin: the pin retains its original immutable location
and generation. Publication does not delete or move any artifact or primary row.

For a retained collection read, admission compares the observed closed primary
with the selected descriptor. If the identity, half-open interval and SHA-256
commitment match, the query pin records those facts and the historical
collection ID and name under `hot.verified_primary_v1`. Subsequent permission,
owner, expiry and read-budget checks reload that small pin. Execution hashes the
payload from the selected segment before normalizing it, checks the frame's
identity, interval and dependencies, and reconstructs the original collection.
If the hot row has been retired, admission checks the protected retirement
record against the published descriptor. Complete coverage requires matching
evidence. A hot-only query retains its original full-row snapshot.

When a new collection descriptor covers a description of at least 1 MiB, it
also records `primary_commitment_v1`. This commits to the SHA-256 digest of
the description's UTF-8 bytes and the complete remaining collection payload,
including historical identity evidence and any additional fields. Publication
checks both commitments against the original closed row. At read admission
PostgreSQL returns the description digest, its escaped byte count and the rest
of the primary from one statement snapshot. Admission charges the original
encoded row size. Changed data fails verification. The verified archive frame
still has to match the original full-payload SHA-256 digest before delivery.

The [Project 3 offline migration](deployment.md#project-3-workload-lifecycle)
scans collection history and derives a SHA-256 digest and JSON-encoded byte
count for descriptions from 1 through 4 MiB. Allow time for the scan and
backfill. Runtime logins have read access under the existing history-table
grant policy. PostgreSQL updates the facts in the source
transaction and removes them when the source row is deleted or its description
leaves that range. A restored history rebuilds them from the restored rows.
If a matching observation is missing, admission computes both values from
the primary. The archive changes cannot be rolled back independently.

Upgrade catalog, query-pin and recovery readers before publishing large
descriptions with the added field. Old descriptors take the full-primary path
without a catalog rewrite. An older reader rejects a descriptor with the new
field. Preserve the catalog and use a matching reader to recover those entries.

**Query pin compatibility.** Updated readers can reopen full-row and verified
pins. Upgrade processes that read persisted pins before admitting retained
queries with the updated service. Older readers reject `verified_primary_v1`.
If recovery must reopen such a pin, use a matching reader and preserve its
original ownership and deadline.

Segment work happens after that transaction ends. Readers resolve durable artifact
publication and verify the trusted manifest, index blocks, selected record and
captured content commitment. The pinned catalog format must match the header and
footer. Readers accept JSON indexes (v1), fixed-width indexes (v2), and bounded
compressed indexes with segment-local version keys (v3). A v3 lookup verifies
the selected record's complete UUID before returning an exact match. Upgrade
readers and recovery tools before publishing v3 segments.
As-of execution reads the exact version selected at
admission; it does not run a newer as-of search. A corrupt or missing archive
cannot fall back to a hot row and claim complete coverage.

Catalogs and captures live outside application logical replacement. Memory restore
preserves them explicitly; PostgreSQL stores them in the protected control schema.
Restoring application data changes the application fence, invalidating older
query handles. A missing source version or restore gap cannot become a complete
empty result, and an older archived version is never a fallback.

After signed control recovery, obtain a new reader. A retired warm version
can supply complete coverage only when its protected dataset identity still
matches the application data and the original handoff matches the removal.
A logical restore rotates the dataset identity. Matching collection and
version UUIDs alone cannot reactivate a previous dataset's authorization.

## Coverage and lifetime

In-process execution consumes its query handle, and access consumes the opaque
result. A replacement task worker resumes through the durable capture and its
original source pin.
The result is opaque until fresh principal, original-fence and configured
permission checks succeed. Its authorized projection includes the immutable capture
ID and captured selection,
generation, capture time, original availability deadline, coverage and charged
read work. Coverage states are `Complete`, `Unavailable`, `Expired`, `Corrupt`,
`DependencyIncomplete`, `BudgetLimited` and `Unsupported`. Incomplete states
return no payload. Oversized rows retain only bounded historical authorization
facts; those facts must pass configured authorization before overflow coverage
is exposed. Authorization or authority failures fail the operation instead
of exposing a coverage distinction to an inaccessible caller.

Standalone reads support collection history without version dependencies.
Other families, unknown formats and unresolved dependencies have explicit
incomplete outcomes. A catalog miss by itself proves nothing about completeness.
An authorized as-of query before the canonical resource's preserved creation time
can produce a complete empty result. Unknown exact versions and uncovered time
intervals are unavailable. Deleted collections are outside this first service.

The caller supplies a positive deadline at most 48 hours after capture. Reads and
catalog changes never renew it. PostgreSQL observes expiry using its own clock.
Expired capture staging is reaped in bounded admission work; a reaped or unknown
handle fails access with the existing gone/unavailable operation error.
Published task output has its own availability window starting at readiness.
A rejected task submission releases up to 16 expired, unclaimed captures and
leaves its idempotency key available. A retry can reclaim the next batch. Each
removed capture releases its own staging and consumer slots. Shared physical
retrieval charges remain until the provider obligation is settled.

## Staging a claimed filesystem copy

The internal collection-history producer commits the original capture, execution
owner, destination, issuer binding and 16 MiB reservation before creating a byte
attempt. It writes one closed version in 64 KiB blocks. A retry with the same
live claim can replay matching blocks or independently verify an already sealed
segment. Verification compares the stored manifest and every block with the
segment derived from the original capture. The claimed producer retains the format-2
encoding so a restart can replay a staged block or recover the same verified
manifest. New unclaimed segments use the compressed format-3 index.

Sealing leaves the primary row authoritative. The archive catalog gains a
location only through a separate handoff. Process death leaves the reservation
and capture pin in the recovery ledger. Offline recovery can discard the
unpublished attempt using its original private root and issuer. Recovery checks
the target version’s catalog, query pins and previously recorded locations before
touching the filesystem. A reference to the claimed object version preserves the
attempt and its reservation, including when the recorded manifest digest differs.
Settlement checks the references again before it releases ownership.

## Bounds and remaining qualification

| Input or obligation | Enforced bound |
| --- | --- |
| One encoded hot row | 4 MiB, including capture framing; JSON escaping counts |
| Catalog allocation per selected resource | 4 MiB and 10,000 version candidates |
| Publication batch | 1,000 descriptors and 16 MiB descriptor/source input |
| One captured input manifest | 5 MiB |
| Retained captures | 1,024 and 1 GiB staging reservations per backend |
| Expired capture cleanup during admission | At most 16 captures |
| Segment read attempt | 16 MiB independently or 8 MiB in a group, reserved before I/O |
| Cumulative read work | 64 MiB per independent capture or shared group, including repeated attempts |
| Successful result | One row per selection, up to eight in an internal group |

Memory candidate examination is capped cumulatively at 10,000 per operation.
PostgreSQL uses stable identity/time indexes and fetches at most two bounded
candidates to reject ambiguity. Catalog and staging exhaustion stop admission;
there is no unbounded page or whole-history capture. Staging reservations include
fixed headroom for cumulative-work metadata changes and remain charged until
capture record removal. PostgreSQL MVCC allocation and vacuum costs are distinct
and remain unqualified. Successful manifest calls charge actual bytes after a
preflight envelope check; failed calls charge the retained manifest ceiling.
Fetched index/data blocks always charge their full physical size.

The [initial PostgreSQL collection fixtures](performance/history_segment_prototype.md#large-description-observations-in-postgresql)
met their catalog and read allowances. A [paired layout comparison](performance/history_archive_layouts.md)
found that 16 KiB blocks reduced small reads but exceeded the metadata
allowance for 1,000 resources with 100 versions each. Default writes keep
64 KiB blocks. [Follow-up measurements](performance/history_archive_layouts.md#small-indexes-and-linked-collection-reads)
include segment framing, three separately authorized collection reads,
a cold retry and concurrent worker memory. The 100,000-version catalog
exceeded the original inclusive allowance in four of five runs.
The [short history comparison](performance/history_archive_budgets.md)
also tests less compressible text. A bounded single block saved physical
space and met the revised PostgreSQL metadata target at the cost of
larger early reads. It remains a test option. [Cold exact retries after
relocation](performance/history_archive_relocation.md) exceeded the
shared-read target for the first small row in both layouts.
The earlier sequential model left
three independent durable allowances. [Grouped reads](#sharing-a-read-allowance)
now share a single durable limit when selected explicitly.
The [combined measurements](performance/history_archive_budgets.md#combined-version-dependencies)
cover three referenced versions in one authorized group. Deployment
resource accounting and other history families still need
qualification against the [lifecycle budgets](performance/lifecycle_budgets.md).

A published mixed segment can stage a fresh replacement from exact resource and
version UUIDs. Before staging, the batch admits up to 1,000 selected frames
and 16 MiB across all supplied sources. A resource version present at two
immutable destinations consumes two frame slots and the bytes of both copies.
The coordinator requires coverage of every selected resource version and
accepts each published source once. The worker authenticates and decodes
every frame, including selected frames. Surviving frames retain their original
bytes. An absent version, a
survivor depending on a selected version, corruption or a depleted read budget
stops staging. After a restart the same owned attempt can recover a sealed or
published replacement. The worker verifies the destination and compares every
surviving frame with the original source before returning its provider state.
Mixed and untouched segments can be checked against all versions in the batch.
When every frame in a segment is selected, the worker verifies the complete
resource and version UUID in each authenticated frame and returns the original
artifact reference and selection commitment. This produces no replacement.
The same 16 MiB selected-frame limit applies before reading the frames.
For collection history with retained primary rows, the rewrite coordinator
can switch surviving catalog members to the published replacement at the same
destination. It checks the observed generation, the execution fence, the
original selection and the replacement frames. One transaction records the
new references and the displaced locations. A concurrent catalog change
requires a fresh observation. A retry after a successful switch preserves the
catalog generation and skips members already moved elsewhere. Existing queries
can finish against their pinned segment. The erasure operation still has to
withdraw the selected members and account for every copy and reader before
retiring the original segment. See the
[local subset-rewrite measurements](performance/history_segment_prototype.md#local-mixed-segment-rewrite).

Capture staging exhaustion preserves at most 4 KiB of encoded historical
authorization facts plus fixed original request/fence/lifetime metadata in a
private validated error proof. Both adapters preserve this proof across their
error boundary. The service checks its bindings, configured historical policy
and the original registered authority before exposing budget-limited admission; bare size
errors do not establish authorized coverage. Error display/debug and transport
serialization omit these facts. This does not establish a publication fence or
activate the service alongside retained online expiry.

## Preserving superseded archive locations

Erasure review can look up the immutable version of an artifact that a catalog
previously named, even when no query ever captured it. Publication records the
former location and manifest digest with the catalog generation change.
Replaying a location or rejecting a stale publication adds no evidence. The
operator lookup returns the current catalog generation and the exact version’s
active location, together with query pins and references retained after query
reclamation or catalog replacement. A single snapshot covers all of these reads.
A relocation appears either before or after its commit, with the corresponding
set of immutable copies. In the offline status report, the `destinations` map
groups those observed copies by destination UUID. For each destination it shows
whether this version is authoritative there, how many recorded segments still
have catalog members, and how many readers and physical retrievals depend on
those segments. A displaced segment can still be in use by another version.
Pending publications without a verified address, source captures, result copies
and declared external copies stay in the wider review. An empty map covers
only the selected version. Decommissioning requires evidence across the entire
source, including residual bytes and incomplete writes.

Rewrite planning observes all selected versions at the supplied application fence
in one storage snapshot. A publication that commits during the scan appears in
the next inventory. PostgreSQL reuses each resource's catalog across its selected
versions. The snapshot ends before the planner opens any segment. A later
handoff must recheck the current authority, catalog and copy obligations.
The planner groups
selected frames by immutable artifact before opening an index, charges repeated
physical copies to the batch, and carries the observed generations forward for
the catalog handoff. Selected versions with no recorded archive copies still
participate in dependency checks on surviving frames.

After the [Project 3 migration](deployment.md#project-3-workload-lifecycle),
PostgreSQL rejects an unaccounted replacement at commit.
After the first displaced location is recorded, use roll-forward recovery.
Earlier catalog replacements cannot be recovered from this migration.

## Publishing a claimed filesystem copy

The filesystem producer reopens the published segment and reads the original
version by identity before registering the file in the catalog. New captures
can select that location once the catalog transaction commits. Existing captures
retain their original inputs. If the transaction rolls back after the file was
published, the live producer can retry with the same file and claim. After a
lost commit response, a retry checks that the current catalog still contains the
verified copy and that no other version overlaps its validity interval. Two
versions may meet at the instant one ends and the next begins. If the original
version moves to another file or its interval becomes ambiguous, the producer
retains its claim and the primary row stays available to recovery. Offline
reconciliation applies the same interval check before releasing the claim.

After handoff, a live transfer waits for its producer task to exit and the
filesystem driver to verify the complete published copy. The original claim records
a commitment to the driver’s publication response before I/O. Storage verifies
that response before it releases the reservation. It also confirms the
original catalog receipt and current location. One transaction records
completion, releases the producer and parent, and unpins the capture. A lost
commit response can be confirmed with the same producer evidence. If the
transaction fails, the reservation stays available for retry or offline recovery.
Both the primary version and the published bytes survive completion.

Complete the [Project 3 upgrade](deployment.md#project-3-workload-lifecycle)
and refresh runtime function grants before starting the updated producer.
After the first live completion, use roll-forward recovery.

## Upgrading archive databases

Apply the [Project 3 workload lifecycle migration](deployment.md#project-3-workload-lifecycle)
as one offline upgrade. It includes the scheduler's bounded idle check and
the shared history protocol. Unknown runtime checkpoints fail closed. Older
archive compatibility checkpoints are not separate deployment targets.

Earlier project databases, including those that reused an external authentication
migration number for archive result expiry, have no in-place upgrade path.
Recreate disposable project fixtures from a clean `main` database.
Never relabel migration records. Preserve retained data, the matching
binaries and all independent recovery checkpoints and keys.
