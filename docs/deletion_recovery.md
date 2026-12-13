# Deletion authority and independent checkpoint foundation

Protected control records, independent checkpoints, runtime fencing, and restore
reapplication implement [#511](https://github.com/hubuum/hubuum/issues/511).
The enabled destructive scope is one exact closed object-history copy. General
resource erasure and discovery remain separate consumers of this foundation.
Unknown copy obligations, ambiguous identities and unsupported selectors remain
quarantined; they are never interpreted as proof of absence.

## Protected audit evidence

New offline hot-history deletions commit their exact membership and canonical
audit facts with the corresponding authority transition. Required audit failure
rolls back the transition, including physical row removal. Events distinguish
request, access restriction, verified independent protection, copy removal and
completion. A rejected request or unchanged retry does not invent a new fact.

Format 3 retains the original event UUIDs, UTC recording times, operation revisions,
historical collection UUID and exact resource/version membership. The existing
independent checkpoint protects this minimum evidence before cleanup and before
acknowledging completion. It retains identities and proof references without
resource payloads or provider locations. Evidence has the complete control-lineage
lifetime; its membership declares `retention: "control_lineage"` and a null expiry.

The commands are trusted local administration rather than a Hubuum login. Their
canonical events have system scope and a system actor, with a manual trigger and
no fabricated principal. Lifecycle notifications remain disabled. The existing
`--control-status` report returns retained exact membership and original audit
facts independently of ordinary event, task, principal or resource rows. Unscoped
administrators can also look up the historical resource/version pair with
`GET /api/v1/events/{event_uuid}/members` using one of the retained event UUIDs. Older
control formats explicitly report `not_recorded` instead of fabricating history.

Recovery preserves original event identities and times. The application's distinct
incarnation and protected reapplication receipt identify the recovered image;
removing a restored copy does not emit another user deletion success. Completion
audit evidence can advance an existing physical reapplication proof only when
its exact deletion decisions, bindings and copy outcomes are unchanged. Access
remains restricted until the final receipt and required audit facts are protected.

**Breaking operational change:** stop all older producers, apply
`2026-10-30-000001_protected_deletion_audit`, reconcile grants, and deploy matching
binaries before issuing new deletion commands. Preserve the independent repository
and key. Downgrade refuses to discard retained format-3 evidence. The SDK's new
checkpoint-observation capability and lifecycle catalog require adapter upgrades.

## Authority and ownership

`DeletionControlState` contains a deployment lineage, recovery epoch, monotonic
revision, and exact UUID selectors. Resource selectors include their family;
version selectors use an immutable version identity. Integer IDs, names, erased
payloads, request bodies, and free-form diagnostics are absent. Retrying an intent
with the same identity and scope preserves its generation; changed scope conflicts.

Each intent retains explicit physical-copy identities. Copy outcomes distinguish
pending, blocked, and removed. A blocked copy remains an obligation. All copies
must be removed before physical completion is representable; that state alone
does not acknowledge completion to a caller. Completion requires a new independent
checkpoint covering the recorded outcomes.

PostgreSQL stores the bounded material in `hubuum_control.deletion_authority`,
without foreign keys into application tables. Runtime roles can read minimal
authority through an allowlisted function, but have no direct control-table
access or mutation authority.
Privileged transitions compare the entire expected predecessor in one transaction.
The complete memory adapter implements the same state transitions and preserves
control state across application replay. Common storage tracing and metrics cover
both adapters.

The initial ceiling is 1,024 retained intents, 64 copies per intent, and 4 MiB of
encoded control material. Reaching a ceiling rejects new work. There is no receipt
expiry, compaction, or eviction in this slice: the supported recovery horizon is
the entire retained lineage. A future retention policy must account for every
restorable copy before it can shorten that horizon.

## Independent repository contract

The first repository is an administrator-owned Unix directory on durable storage
outside the primary database's supported rollback boundary. It must remain intact
when PostgreSQL data, WAL, and the database's own control ledger are restored.
Putting it in the same restorable database volume does not meet this contract.
The administrator must also retain the signing key independently. No always-on
ledger service is required.

The trusted writer has filesystem ownership and privileged database access. The
directory must have mode 0700; key, lock, checkpoint, and latest-reference files
must be ordinary owner-only files. Symlink files and multiply linked files are
rejected. The signing key contains exactly 32 random bytes. Files contain only
minimal authority and PostgreSQL cluster/WAL coordinates; the key is never written
to a checkpoint or report.

All writers and readers use a nonblocking advisory lock. A busy repository fails
closed and can be retried. Only filesystems that provide local Unix locking,
atomic rename, and durable file/directory synchronization are supported. This
slice does not claim NFS, distributed-filesystem, or multi-host writer support.
Repository ownership, the host administrator, and the filesystem are trusted.

Publication proceeds in this order:

1. Capture committed control state and adapter recovery coordinates.
2. Authenticate the latest reference and its referenced recovery material.
3. Reject another lineage/epoch, an older revision, missing decisions, or
   conflicting content at an existing revision.
4. Write a content-addressed checkpoint with HMAC-SHA-256 authentication, sync
   the file and directory, and independently read it back.
5. Write and sync a signed `HEAD` reference, atomically replace `HEAD`, sync the
   directory, and reread the published checkpoint before returning success.

The signed reference binds lineage, epoch, revision, and the SHA-256 identity of
the complete authenticated recovery material. That material includes exact
intent generations, copy outcomes, and PostgreSQL system identifier, WAL filename
(including timeline), and insertion LSN. These coordinates identify the captured
physical context; an LSN alone is not proof of recovered control coverage, and
positions from different timelines are not compared numerically.

A retry after lost acknowledgement can return the identical published checkpoint.
A crash before latest-reference replacement leaves unacknowledged staged material;
it cannot grant cleanup authority. Missing or corrupt staged bytes fail closed.
An uncertain rename/synchronization result requires rereading the latest durable
evidence before any acknowledgement or cleanup. The managed-copy command below
retains this proof through cleanup and completion protection.

The repository itself must not be rolled back. HMAC authentication detects
modification, not replay of an older valid copy of the entire independent
repository. A missing, unavailable, or uncertain latest reference is an operator
recovery problem, never permission to initialize a fresh empty ledger.

## Administrator commands

Apply the migration with `hubuum-admin --migrate` and reconcile split-role grants.
Checkpoint commands use the privileged migration connection when configured.
The database credential must be able to read the protected control table and
execute `pg_control_system()`; grant that PostgreSQL function only to the trusted
checkpoint operator where required. Ordinary runtime credentials must not receive
these permissions.

Provision the directory and signing key through the deployment's normal durable
storage and secret-management procedures. Initialize exactly once, before any
deletion intent exists:

```bash
hubuum-admin --control-checkpoint /independent/control \
  --control-checkpoint-key /independent-secrets/control.key \
  --initialize-control-checkpoint
```

Subsequent publication omits the initialization flag:

```bash
hubuum-admin --control-checkpoint /independent/control \
  --control-checkpoint-key /independent-secrets/control.key
```

After physical recovery, keep API and worker processes stopped and the deployment
quarantined. Check control coverage against the independently retained latest
reference:

```bash
hubuum-admin --verify-control-recovery /independent/control \
  --control-checkpoint-key /independent-secrets/control.key
```

The JSON report includes `authority_covered` and always reports
`application_quarantine_released: false`. Successful coverage is necessary but
does not reapply restrictions, authorize cleanup, or release traffic. A stale or
wrong-lineage database returns an error. Preserve the database and independent
repository and recover the missing control material before retrying. Use the
offline recovery command below when the authenticated checkpoint is a compatible
successor. Conflicting lineages/epochs or divergent decisions require
operator recovery of the correct deployment; they cannot be reset or merged.

Initialization requires empty control authority and an empty directory. It cannot
repair a missing `HEAD` in an existing repository. An interrupted first bootstrap
requires an operator to establish that no checkpoint was acknowledged before
reprovisioning; do not delete files to bypass an uncertain recovery history.

## Offline control recovery and runtime gates

Apply the recovery-gate migration and reconcile split-role grants with all API
and worker replicas stopped. Configure both settings on every runtime replica,
keeping configuration outside the primary database rollback boundary:

```bash
HUBUUM_CONTROL_RECOVERY_DIRECTORY=/independent/control
HUBUUM_CONTROL_RECOVERY_KEY=/independent-secrets/control.key
```

The equivalent flags are `--control-recovery-directory` and
`--control-recovery-key`. The trusted runtime and administrator must share the
Unix owner account for this repository; the existing owner-only files remain
required. Treat that account and host as trusted checkpoint writers because
HMAC verification uses the signing key. Paths and key contents are omitted from
administrator configuration; `control_recovery_required` reports activation.

Every runtime role checks authority before it binds an HTTP listener, initializes
application workers, or joins the restore coordinator. Missing/unavailable latest
evidence, invalid authentication, a different lineage/epoch, or a rolled-back
primary prevents startup. Omitting both settings is supported only for deployments
without physical-recovery guarantees; configuration is an operator trust boundary
and must not be removed to bypass a failed gate. Retained local intents without independently protected reapplication block
startup even without these settings.

With all replicas stopped, recover missing control material:

```bash
hubuum-admin --recover-control /independent/control \
  --control-checkpoint-key /independent-secrets/control.key
```

Recovery holds the repository publication lock from authenticated latest lookup
through the primary transaction and independent read-back. An exact-predecessor
comparison rejects competing primary changes. A compatible newer local ledger is
preserved. Different lineage/epoch, conflicting decisions, and same-revision
conflicts fail without replacing authority. Recovery neither adopts another
lineage nor resets the epoch. Physical WAL coordinates remain evidence of the
captured context; recovery does not compare LSNs across timelines.

A crash before commit leaves the primary unchanged. A crash after commit and
before acknowledgement is retried idempotently. The OS releases the publication
lock when the process dies; the next attempt authenticates the latest evidence
again. Do not copy an arbitrary older checkpoint into `HEAD` to make recovery pass.

Importing authority creates a new local application incarnation and quarantines
it, even when the recovered authority already matched the checkpoint. It does
not import the checkpoint's old exposure permission. Maintenance/readiness reports
`recovery_quarantine`, ordinary application requests return 503, and new productive
work is denied. Health and metrics remain available.

The same offline archive reconciliation also accepts a handoff whose catalog
transaction committed before the producer stopped. It reopens the original
registered filesystem, verifies every published block, and checks the exact
version in the current catalog. A corrupt file, different root or relocated
member keeps the producer reservation and the quarantine in place. A successful
reconciliation keeps both the primary row and the archive. Repeating the
command reads the completion recorded by the first transaction.

Apply the reconciled-archive-handoffs migration offline with matching recovery
tools. The first completion record requires roll-forward recovery.

After recovery, reapply every retained decision and protect the resulting receipt:

```bash
hubuum-admin --reapply-control /independent/control \
  --control-checkpoint-key /independent-secrets/control.key
```

The command holds the independent publication session while it protects all
pending intents, reapplies known bindings transactionally, publishes and reads
back the exact completion receipt, then releases the matching application
incarnation and authority revision. A failure leaves quarantine in place. Retry
uses the same decisions and never considers an old `Removed` outcome sufficient
proof that a recovered copy is absent. A matching live object version, unresolved
provenance, open history, or unsupported obligation blocks release.

The completion receipt contains only the application incarnation and control
revision. It is covered by checkpoint authentication. The local release marker
and its checkpoint identity are excluded from exported control material, so
restoring that material cannot manufacture permission to expose another image.
Optional receipt fields preserve canonical authentication of older checkpoints.

Physical rollback and control recovery require all producers stopped. Live
database replacement remains unsupported. Logical application restore holds
maintenance through replacement and reapplication as described below.

### Productive task transactions and request draining

Each admitted unit of application work carries a registered owner, application
incarnation and deletion-authority revision. Nested storage calls inherit that
permit; they cannot silently capture a newer revision. PostgreSQL takes an
authority shared lock before domain locks and holds it through the transaction.
Intent/recovery transitions take the conflicting write lock first. The memory
adapter validates the same facts while holding its state lock.

PostgreSQL also holds a key-share lock on the admitted runtime's registration.
Retiring that owner waits for its own transactions, while unrelated runtimes can
start and stop during a long backup. Registration serializes only its bounded
capacity check. Retired owners remain invalid even in older repeatable-read
snapshots; retirement cannot make previously admitted work valid again.

Task claims persist their original fence. Reopening the application does not
make an old claim eligible to publish. Cancellation, failure settlement, lease
renewal and control coordination remain available under quarantine, with their
own ownership checks. Snapshot reads hold the same barrier; PostgreSQL repeatable
read rejects an authority row changed while the snapshot waited for its lock.

An intent closes admission before cleanup. Each registered runtime acknowledges
the exact pending fence only after its ordinary work settles. HTTP bodies remain
counted through actual completion; archive/profile blocking jobs and template
subprocesses retain activity until they finish. Abandoned work keeps a conservative
uncertainty latch. Heartbeat expiry, a dropped future, or a returned streaming
response is insufficient proof. Health/readiness/metrics polling is control work
and does not prevent ordinary work from draining.

These fences cannot retract bytes already delivered or cancel a remote action
already received. The deletion guarantee describes the explicitly managed copy.

## Offline managed-copy cleanup

The first executor removes one **closed object-history row** selected by its
stable resource and version UUIDs. It does not erase live objects, open history,
backups, PostgreSQL MVCC/WAL, artifacts, or bytes already delivered to consumers.
Completion describes this one managed hot copy, not erasure of every possible
copy of the data. Existing opaque copy obligations cannot be guessed into an
executable target.

An active object-history retention hold blocks erasure at admission, cleanup, and
restore replay. Deployment holds cover every version. Collection and class holds
use the ownership UUIDs captured with the historical row. If an older row lacks
the evidence needed to exclude an active hold, the server preserves the row and
returns a conflict. Retry after the hold expires or is released, or after
recovering the missing ownership evidence. A conflict during replay keeps the
restored application quarantined.

Before upgrading, stop every older API and worker process. Apply the managed
cleanup migration and reconcile split-role grants, then start only matching
binaries. Its UUID index rejects malformed or ambiguous historical version
identities; repair their provenance before retrying. Older binaries do not
participate in the new runtime registration fence and must never remain active
when cleanup is enabled.

Each runtime registers before bootstrap writes, background work or listeners.
These bounded protected registrations survive logical restore and are separate
from restore-coordinator heartbeats. A successful shutdown removes its own
registration only after HTTP, workers and template processing have settled.
Cancelled handlers, incomplete responses, worker panic/timeout, lost shutdown
acknowledgement and process death (including abrupt signals such as `SIGQUIT`)
can leave uncertainty; their registrations stay
blocking. Heartbeat expiry does not prove that a disconnected writer stopped.
There is no force-clear command. Configured runtimes hold a shared lock on the
repository's stable `RUNTIME_LOCK` file for their entire lifetime. The protected
registration records its random nonce and local device/inode identity. Offline
recovery requires an exclusive lock on that same file, then drains old SQL under
the authority write lock before revoking owners. Revoked owners cannot capture a
new permit. Unknown or mismatched domains block recovery; age is never proof.

The lock file must never be replaced, unlinked or restored from a copied
repository to clear owners. A copied repository has a different file identity.
This protocol supports the trusted single-host Unix repository boundary above,
not multi-host file locking. An uncertain shutdown retains its shared descriptor
until process exit. Older registrations without a matching isolation domain
require the documented offline upgrade boundary; they are not force-retired.

Provision and initialize the independent repository as described above, then
stop all API and worker replicas cleanly. Generate an intent UUID once and reuse
it for every retry of the same target:

```bash
hubuum-admin \
  --delete-object-history-version VERSION_UUID \
  --history-resource RESOURCE_UUID \
  --deletion-intent INTENT_UUID \
  --control-repository /independent/control \
  --control-checkpoint-key /independent-secrets/control.key
```

For reviewed cleanup, run the archive inventory command before submitting the
decision. Check the resource, version, recorded locations and pending
publications. Supply its `inventory_fingerprint` on the deletion command
as `--reviewed-archive-inventory FINGERPRINT`. Admission checks the original
application incarnation, deletion revision, catalog generation, immutable
locations and unsettled publications in the transaction that records the intent.
A changed inventory requires a fresh review. A matching inventory with a
recorded archive copy or unsettled publication blocks this hot-copy operation.
Backups, replicas and unmanaged exports fall outside this review.

Retry a committed reviewed intent with the original fingerprint and intent UUID.
Before recording physical removal, cleanup and restore replay recheck whether
any managed archive copy has appeared since admission. A recovered obligation
preserves the hot row, its receipt, and quarantine until that copy is addressed.
The independent checkpoint retains the review across recovery. After the first
reviewed decision, all binaries reading that authority or its checkpoints must
support reviewed inventories. Roll forward if restoring an older application.

The command uses the privileged migration connection. It authenticates the latest
independent checkpoint and requires the primary to cover it. Prepare then locks
authority, validates the exact closed history copy and commits a minimal bound
intent. Active runtimes then drain and acknowledge that exact fence. New runtime registration now
fails under quarantine.

The owned repository session remains locked while the command publishes and
reads back the intent checkpoint. Only its private protection proof can reach
the cleanup service. The adapter locks authority again, compares the exact
protected state, checks that every runtime acknowledged the fence, and verifies
the UUID pair. Removing the row and recording its protecting checkpoint identity commit
together. No database transaction spans filesystem synchronization.

Final acknowledgement requires another independent checkpoint covering the
committed removal receipt. If that publication fails, the command reports pending
completion protection instead of success. Retry with the same intent identity;
it preserves the existing copy identity and receipt. Retries check physical
presence even when authority already says `Removed`, because recovery may have
reintroduced the same version. A recovered open or mismatched row remains blocked.
Every successful report keeps `application_quarantine_released: false`.

Bound intents use control format 2. Readers preserve the canonical bytes of
existing format 1 checkpoints and keep their unknown obligations unchanged.
Downgrade refuses format 2 authority or retained runtime registrations instead of
discarding them. Retain the repository and key for the entire supported recovery
horizon; no control eviction or receipt expiry is enabled.

## Logical restore and recovery horizon

Application backups exclude protected authority, runtime ownership and exposure
permission. Replacement locks authority before domain data, preserves retained
decisions, and rotates the application incarnation. Empty-authority replacement
can resume immediately. With retained obligations, maintenance stays draining
while the coordinator invokes protected reapplication. Only exact checkpointed
completion releases maintenance and application access. A post-commit failure
keeps the restored image quarantined for an administrator retry.

For scoped history expiry, protected reapplication uses the original finite
manifest before advancing the generic deletion fence. It requires the current
quarantined image, authenticated independent authority, and positive runtime and
publication drain. Full-history backups preserve exact version UUIDs: replay
rechecks current policy, holds, intervals and dependencies before deleting each
retained exact copy. A first receipt requires one actual deletion. An absent
already-receipted copy is idempotent; a reintroduced copy is removed again without
changing its first receipt, clock or canonical audit identity. Old task leases
and application images cannot authorize replay. Exposure release separately
rejects incomplete receipts and remaining excluded exact or derived copies.

A history-free backup is not evidence that deleted versions are absent: current
object identities are checked too. Synthesized baseline versions retain their
original source version and all earlier restore sources in validated identity
references. Subsequent backups and restores preserve that ancestry. A live or
closed derived copy of a retained target blocks release; exact hot-copy cleanup
does not silently expand to erase a different version. At most 64 source versions
are retained per baseline. A restore that would exceed this limit fails rather
than discarding older evidence.

Older derived version-8 identities without source evidence cannot establish that
another version of the same resource is unrelated to a retained target. Such
ambiguity keeps the image quarantined, and later baseline synthesis preserves
the uncertainty. Known unrelated version-4 identities remain usable. Legacy or
unresolved identities likewise cannot prove that a protected selector is absent.
Reused integer IDs never select a copy; cleanup compares immutable resource and
version UUIDs.

The supported control horizon is the entire deployment lineage. No retained
intent or receipt expires or is evicted. Restorable copies remain obligations
until explicitly resolved. A backup without sufficient identity evidence, from
another lineage/epoch, or whose independently required control material is
missing stays quarantined. Reaching the bounded control ledger limit rejects new
deletion work; it never shortens the horizon to admit more work. Later lifecycle
consumers must provide an explicit bounded retirement policy before changing it.

## Upgrade and rollback

Stop every older API, worker, restore executor and administrator producer before
applying `2026-10-29-000006_application_reapplication`. Apply runtime grants and
start only matching binaries. The migration must not discard retained owners.
Configure the same independent repository and key on every producer before
activating recovery guarantees. Do not roll back to an older executable that
ignores application permits or the completion receipt.

After physical recovery, run `--recover-control`, then `--reapply-control`, then
verify matching runtime startup before admitting traffic. Missing or mismatched
process-isolation evidence requires restoring the original trusted repository
and stopping its processes; it cannot be bypassed by deleting registrations.
Retain the original repository, signing key and supported backups throughout the
recovery horizon.

## Machine-readable operational status

The offline administrator interface supplies the recovery-status contract for
this milestone of [#545](https://github.com/hubuum/hubuum/issues/545). Run it with
the trusted host account, administrative database credentials, and access to the
owner-only independent repository and key:

```bash
hubuum-admin --control-status /independent/control \
  --control-checkpoint-key /independent-secrets/control.key
```

This read-only command works while application startup is quarantined. It does
not expose an HTTP route that bypasses application authentication or recovery
fencing. Its JSON status is independent of task rows and task/result expiry.
Intent identifiers remain inspectable for the deployment's indefinite control
retention horizon. An unavailable primary produces an error, never an empty list
claiming there are no retained decisions.

When the API is serving, an unscoped runtime administrator can use
`GET /api/v1/lifecycle-receipts/{receipt_uuid}` with the original offline
erasure intent UUID. The receipt survives ordinary event and task retention.
Its original deletion generation is a positive decimal string.
It reports the protection state, pending, blocked and unbound copy counts,
recorded removals, application quarantine and the next operator action. Audited
decisions also include the original membership UUID and exact resource/version.
Older decisions can have a null membership. The
[shared receipt example](https://github.com/hubuum/hubuum/blob/project/workload-lifecycle/tests/fixtures/lifecycle/erasure_receipt.json)
shows a protected legacy intent with one pending and one blocked copy.

The receipt covers the managed copies declared by that intent.
`unmanaged_exports_covered` is always false. For reviewed decisions,
`reviewed_archive_inventory` identifies the observation confirmed at admission. The enabled
cleanup command declares one closed object-history row. Additional archives,
backups, replicas and exports are outside that acknowledgement. A restored
application requires fresh protected reapplication before the receipt can
confirm completion again.

Authenticated callers without unscoped administrator access receive the same
404 as an administrator looking up an unknown receipt.
If the independent evidence cannot be authenticated or primary control needs
recovery, the server returns 503. Responses use `Cache-Control: no-store`.
Receipt lookups use the shared audit-read admission limits while verifying
control evidence. A saturated limit returns 429. Use the offline command
while the application is quarantined.

An unscoped runtime administrator can preview a collection archive catalog
over HTTP when `GET /api/v1/config/lifecycle` reports
`archive_catalog_preview` as available. Post a resource UUID and two
timestamps to `/api/v1/admin/history-lifecycle/archive-catalog-preview`:

```json
{"resource":"59a119c2-9090-492f-9631-39ee26c8047f","from":"2026-12-01T00:00:00Z","until":"2026-12-02T00:00:00Z"}
```

The response contains the exact logical targets and a `selection_fingerprint`
for this application image, deletion revision, catalog generation and window.
Pass it to `--expect-archive-catalog-window` on the operator review below.
A stale preview fails before physical inventory review. The HTTP preview reads
catalog metadata and creates no deletion intent.
The fingerprint remains valid while the application image, deletion revision,
catalog generation and exact selection match. Before withdrawal, the operator
must obtain the physical rewrite fingerprint and the server rechecks the
current inventory and retention protections.

To select closed versions from one current collection archive catalog, run
`--control-status` with `--archive-catalog-window RESOURCE_UUID/FROM/UNTIL`.
Both timestamps use RFC 3339. A version qualifies when its validity interval
overlaps the requested half-open window. The report returns the catalog
generation, exact resource/version pairs, and their copy inventories. An
interval summary identifies portions with no catalogued member or flags
overlapping validity intervals. Hot-history availability needs separate evidence. An
empty window has no rewrite fingerprint. Narrow a window containing more
than 1,000 versions. A concurrent catalog change during inventory review
requires a fresh preview.

To withdraw the reviewed window, pass the same `--archive-catalog-window`,
its `--expect-archive-catalog-window` selection fingerprint, and the
`--expect-archive-rewrite` fingerprint from offline status. The withdrawal
command also requires its filesystem verification budget and independent
checkpoint settings. A change to the catalog, membership, or deletion
authority before admission requires a fresh review. Once admitted, the same
command resumes the original intent, including after the descriptors have
been withdrawn. Retrying that intent requires the same window and both
fingerprints. The receipt includes the original window, catalog generation
and selection fingerprint. Exact-target commands remain available for
reviewed resource/version pairs.

Upgrade API, administrator, worker and recovery binaries before recording
window-based decisions. Older recovery binaries reject a checkpoint that
contains the new selector evidence. Existing exact-identity decisions can
be retried with their original exact targets.

Versions present only in displaced copies, primary history or backups fall
outside this catalog selector. Review known displaced versions by exact identity.

To review the recorded archive copies of one version, add
`--archive-copy-target RESOURCE_UUID/VERSION_UUID` to the same command. This
requires authenticated recovery evidence and the privileged database role. The
optional `archive_copy_inventory` object identifies the exact target and catalog
generation. `currently_catalogued` reports whether the current catalog names
that version. `recorded_locations` counts distinct immutable locations in the
current catalog, retained query captures and recorded prior locations.
PostgreSQL matches the resource and version as UUIDs when reviewing restored
query pins and outstanding publications. A change in capitalization preserves
the original copy obligation.
`retained_source_captures` counts stored query inputs that hold the version's
row or historical authorization data. A hot-only query can create such a copy
before its first archive publication. The count includes expired inputs until
storage reclaims them. Changing the retained input identities changes the
review fingerprint even if the count stays the same. Reviewed hot-copy cleanup
blocks while the count is positive.

`pending_publications` counts producer claims for that same resource and
version awaiting settlement. It includes attempts whose bytes have yet to
reach a catalog and can overlap a recorded location after handoff.

`other_catalogued_versions` counts other current versions of the same resource
that still use any segment recorded for the target. A displaced target can
therefore have a positive count. After a survivor handoff, this count falls as
the other versions move to the replacement. The review fingerprint binds their
exact identities. Query captures can still retain the original segment.

A mixed filesystem segment can contain more survivors than fit one catalog
publication. Each handoff commits up to 1,000 survivors. Both the archive frames
it examines and the primary rows plus catalog descriptors it submits have a
16 MiB limit per step.
After interruption, a fresh review selects the survivors still pointing to
the original segment. Each committed batch preserves the selected versions,
prior reader pins, and the history of displaced locations.

`retained_segment_readers` counts stored queries pinned to any current or
displaced segment containing the selected version. A query for another
version in the same segment can still need the original bytes. A read
deadline passing does not release the pin. Physical reclamation releases it.
The review fingerprint includes which reader pins which physical segment.
`retained_result_copies` counts archive task results derived from this version.
The count begins when a worker reserves storage, before it writes any bytes.
Cancelled and abandoned results stay in the count until physical cleanup
finishes. An as-of result counts against the version it selected. Archive
review also reports `retained_provider_attempts`, the number of physical block
retrievals recorded for any immutable segment containing the version. A shared
attempt counts once for each affected version, including versions whose readers
did not request it. Cancellation, capture expiry and a provider's temporary
read deadline leave the physical reservation in the ledger. Its identity
contributes to the review fingerprint. The report omits provider tickets.
A batch review supports up to 1,024 retrieval memberships across its targets.
Rewrite planning waits for unsettled publications, retained results and
outstanding physical retrievals before reading segment indexes. Cutover requires current deletion authority and
revalidation of the observed catalogs.

When a publication settled for the selected version, `settled_handoff` reports
its publication UUID, committed catalog generation, original history fence and
publication generation, settlement time, and whether the producer or offline
recovery verified the destination. For a task-driven handoff, `movement` gives
the stable task UUID, manual or scheduled trigger, initiating principal UUID,
and governing policy scope and revision. These facts come from the original
publication and survive task detail expiry. Handoffs without a recorded task
omit this field. If several publications settled, the report
selects the highest committed catalog generation, breaking ties by publication
UUID. `destination_still_catalogued` compares the original immutable destination
and verified manifest digest with the current version's catalog entry. The
receipt remains visible after relocation. Verify current bytes, retention policy,
holds and reader pins before retiring a hot source.

Compare `inventory_fingerprint` across reviews of the same target. It changes
when a pending claim changes or settles, a result reservation is created or
released, or when the recorded locations,
their manifests, current catalog membership,
catalog generation, application incarnation or deletion revision change. Run
the command again after such a change. The review is an observation at the
time of the query. A zero count covers only these archive records. Backups,
replicas, live rows and unmanaged exports require separate accounting. The
command reads metadata and leaves copy bytes, authority and reservations intact.

Repeat `--archive-copy-target` to review several exact versions together. With
two or more targets the report returns `archive_copy_inventories`, ordered by
resource and version UUID. Each entry has the same fields as the single-target
review, including the fingerprint accepted by a later single-version cleanup.
All entries come from one storage snapshot, including targets with zero
recorded locations. An unfinished producer appears in the affected entry's
`pending_publications` count and blocks rewrite planning. Duplicate version
UUIDs are invalid. A batch exceeding 1,000 versions or 1,000 physical frames
fails as a whole. Reviewing the batch grants no deletion authority.

Every review with exact targets also returns `archive_rewrite_fingerprint`.
It covers the complete selection, including versions with no recorded archive
location. Repeat the status command with the same targets and
`--expect-archive-rewrite FINGERPRINT` to confirm the review. Target order
does not affect the result. A changed target, application fence or observed
copy invalidates it. Rewrite planning checks this fingerprint before opening
any segment. The single-version `inventory_fingerprint` remains the value
for reviewed hot-copy cleanup.

To check the archive data itself, add `--verify-archive-segments MAX_READ_BYTES`
to the command that confirms the fingerprint. The byte budget covers opening
indexes and reading every frame across all recorded sources. For a registered
Unix destination, supply `--history-archive-filesystem UUID=ABSOLUTE_DIRECTORY`
or set `HUBUUM_HISTORY_ARCHIVE_FILESYSTEM`. If the review spans draining
destinations, repeat `--history-archive-filesystem-reader UUID=ABSOLUTE_DIRECTORY`
for those readers. Retiring a physical segment still requires selecting its
original issuer with `--history-archive-filesystem`. The command checks surviving
records for dependencies on selected versions, then rechecks the catalog and
pins. On success, `verified_archive_segments` reports whole and mixed segment
counts, selected and surviving frame counts, and the bytes read. An exhausted
budget or a changed observation requires a new verification. Physical removal
and its receipt are separate operations.

To withdraw the reviewed descriptors, stop the deployment, use the privileged
database credential and repeat the selection with an explicit intent UUID.
Use the same UUID, targets and original fingerprint for retries.

```sh
hubuum-admin --withdraw-archive-catalog "$intent" \
  --control-repository "$repository" --control-checkpoint-key "$key" \
  --archive-copy-target "$resource/$version" \
  --expect-archive-rewrite "$fingerprint" --verify-archive-segments 67108864
```

The first attempt verifies the source frames and current holds, then records the
decision and signs an independent checkpoint before changing any catalog.
Each withdrawn descriptor retains its former physical location in inventory.
The report identifies each pending physical copy by an opaque UUID. It records
how many inspected frames were selected, how many survived and whether a
settled publication authenticated the original creation intent. These facts
remain available after restore without exposing a private storage location.
The independently checkpointed receipt retains the first withdrawal time,
revision, descriptor count and original intent checkpoint. Repeating the command
on the same catalog reports zero additional withdrawals. If a restore brings
back a selected descriptor, the command withdraws it again under the original
receipt. `--reapply-control` also replays every independently protected archive
decision against the current application fence after runtime drain. It checks
current holds and archive inventory,
withdraws the original versions and protects any missing first receipt before
it checks physical completion. Copies whose removal cannot be verified keep the
application quarantined. Records sharing the segment keep their own
descriptors. The deployment remains quarantined while the underlying managed
copies are pending. The protected decision uses control format 4. Downgrade is
blocked once a format 4 decision exists.

If a backup service or replica holds the selected versions, include each known
copy in the verified review with `--archive-declared-copy backup:UUID` or
`--archive-declared-copy replica:UUID`. Use a stable opaque UUID assigned to that
copy. A selection accepts up to 64 declarations. Check the IDs and kinds in
`declared_copies`. For withdrawal and each retry, repeat the declarations and
pass the returned `declared_copy_fingerprint` to `--expect-archive-declared-copies`.
The fingerprint covers the reviewed versions, their physical inventory and the
declared copies. Changing any of these requires another review.

Each declaration adds a blocked obligation to the signed recovery checkpoint.
The administrator receipt lists its ID and kind in
`archive_selection.unverified_declared_copies`. The server currently has no
adapter to authenticate a backup service's or replica's removal evidence.
These obligations keep managed-scope completion and application release blocked,
including after every local archive segment has been retired. Upgrade all
checkpoint readers before recording the first declaration. Unmanaged exports
and undiscovered copies remain outside this inventory.

To retire a whole segment at its original registered Unix filesystem, repeat
the withdrawal command with `--retire-archive-segment "$copy"` and
`--history-archive-filesystem "$destination=$directory"`. Use the copy UUID
from `archive_segments` and the original intent, selection and fingerprint.
The server checks current holds, catalog references and reader pins before it
protects the filesystem issuer's challenge in the independent checkpoint.
Each invocation removes up to 16 blocks. Repeat it until
`retirement_step.physical_absence_verified` is true. The original issuer must
verify its durable tombstone and physical absence on every retry, including
after restoring an older filesystem image.

A publication can leave a stored query input for the selected version. The
retirement command reclaims up to 16 expired, unclaimed inputs for that copy
per invocation and reports `expired_source_inputs_reclaimed` before attempting
filesystem removal on a later invocation. Live inputs retain their availability
window. Existing reader pins and publication claims continue to fence removal.

For a mixed segment on a registered filesystem, supply
`--history-archive-filesystem` when first withdrawing the catalog. The signed
decision reserves one replacement for the surviving frames before opening a
producer. Running `--retire-archive-segment` for that copy reopens the original
source, verifies its membership against the entire erasure selection, and
publishes the surviving frames to the reserved replacement. A retry checks
the same producer and published bytes at the original filesystem. The report's
`retirement_step.verified_surviving_frames` counts the verified replacement
records. The signed checkpoint retains the exact published manifest. A later
erasure of a surviving version must account for that replacement. Each invocation
moves a bounded batch of current descriptors and records the old locations.
The report exposes `survivor_handoff.moved_descriptors` and
`survivor_handoff.remaining_descriptors` under `retirement_step`. Repeat the
command until the remaining count reaches zero. A subsequent invocation checks
reader drain and retrieves a fresh proof of the replacement from its original
issuer before retiring the old source. The source must have an authenticated
creation intent, including when it was itself a replacement published by a
previous protected erasure. Retries after physical removal recheck the replacement
and the old issuer's removal receipt. A decision recorded without a replacement
keeps its original scope after recovery.

A later erasure can include a displaced segment already removed by an earlier
decision. During review, the original filesystem must authenticate the same
owner and operation, find its synced tombstone, and verify that the payload
directory is empty. The review reports these as `verified_prior_removals`.
The new decision keeps a separate copy obligation with the original
`prior_removal.intent` and `prior_removal.copy`. Use
`--retire-archive-segment` with the **new** copy ID to record its absence under
the new decision. If a restore brings the old bytes back, reapply the original
decision and retry. The later decision only reads the earlier tombstone.
Restore checks that each decision names the original removal already completed
when the decision was recorded. Overlapping decisions recorded before that
removal keep their original obligations.
When replaying an older removal, a replacement may itself have been retired.
Recovery verifies each later tombstone and the last surviving publication, if
one remains. It can then remove restored source bytes without recreating
erased history. A new decision leaves a mixed source blocked if its proposed
replacement would publish a previously restricted version or dependency.
This check includes deletions committed since the last independent checkpoint.
Review, withdrawal and recovery reject a different manifest for an archive
identity already recorded in a source obligation or survivor publication.

The report counts pending and blocked segments separately. A mixed segment
reports `survivor_handoff_required` before replacement publication.
An owned source with a protected replacement reports `catalog_and_reader_check_required`
until the catalog and reader checks authorize its retirement.
A protected replacement with an unverified original source owner, or a whole
segment without an authenticated creation intent, reports `publication_owner_unverified`. The authorized
erasure receipt carries the original `archive_rewrite_fingerprint` and,
after withdrawal, `archive_descriptors_withdrawn`. Its `archive_selection.targets`
lists the exact resource and version pairs confirmed in that review, in canonical
order, including versions whose descriptors have since disappeared.
`archive_selection.retirement_blockers` pairs each outstanding retirement
prerequisite with the stable copy UUID used by `--retire-archive-segment`.
An empty list allows pending cleanup, so use `confirmed_managed_scope_completion`
to check completion. The receipt
reports physical removal separately in `recorded_removed_copies`. See the
[shared archive erasure receipt](https://github.com/hubuum/hubuum/blob/project/workload-lifecycle/tests/fixtures/lifecycle/archive_erasure_receipt.json).
This command accounts for the selected filesystem copy. The deployment stays
quarantined while the remaining lifecycle obligations await reapplication.

The format-1 response contains these fields:

| Field | Meaning |
| --- | --- |
| `control_revision`, `checkpoint_revision` | Observed primary revision and authenticated latest checkpoint revision; the latter is null when evidence cannot be authenticated. |
| `recovery_protection` | `pending` means current authority needs publication; `protected` means independent evidence covers it; `blocked` means latest evidence is unavailable or primary recovery is required. |
| `block_reason` | Null, `evidence_unavailable`, `lineage_or_epoch_mismatch`, or `recovery_required`; no raw repository error or path is returned. |
| `access_restricted` | True unless the current application is released against matching independently protected reapplication. |
| `next_action` | Bounded operator action; consumers must display unknown future actions conservatively rather than infer permission. |
| `intents` | At most 1,024 identity/generation summaries with protection state, copy counters, completion, next action and retained audit evidence. This is the primary observation; when protection is blocked it cannot establish complete recovered scope. |

Each intent reports `pending_copies`, `blocked_copies`,
`recorded_removed_copies`, and `unbound_copies`. Blocked and unbound copies remain
obligations. Each intent also includes `audit_evidence`: `not_recorded` for legacy
unaudited decisions, or `retained` with the exact `target` resource/version pair
and an `audit` object containing the historical collection, membership identity
and original transition facts. This trusted administrator projection is independent
of transient tasks and ordinary event retention. It excludes provider locations,
physical copy lists, authentication material and erased payloads.
`confirmed_managed_scope_completion` becomes true only when every copy has an
implemented binding and recorded removal, the outcome is independently protected,
and the current application has matching protected reapplication and release.
Physical recovery resets this confirmation until fresh reapplication. A recorded
removal alone does not prove that an older restore has not reintroduced bytes.
No response establishes erasure of unmanaged or undiscovered copies.

The [shared JSON fixture](https://github.com/hubuum/hubuum/blob/main/tests/fixtures/lifecycle/control_status.json) is
checked against the server's serialized observation and is available for CLI and
other consumer contract tests. For example, a legacy unaudited primary intent
committed ahead of its checkpoint reports:

```json
{
  "format": 1,
  "control_revision": 1,
  "checkpoint_revision": 0,
  "recovery_protection": "pending",
  "block_reason": null,
  "access_restricted": true,
  "next_action": "publish_checkpoint",
  "intents": [{
    "intent": "bcdf80ed-4ba2-435a-ab11-db89ead89a33",
    "generation": 1,
    "recovery_protection": "pending",
    "pending_copies": 1,
    "blocked_copies": 0,
    "recorded_removed_copies": 0,
    "unbound_copies": 0,
    "confirmed_managed_scope_completion": false,
    "next_action": "publish_checkpoint",
    "audit_evidence": {"state": "not_recorded"}
  }]
}
```

`restore_independent_evidence` requires repairing or restoring trusted latest
evidence, not retrying cleanup without it. `recover_control` requires the offline
recovery procedure. `resolve_control_lineage` requires investigating the primary
and repository lineage/epoch and restoring the correct trusted pair; importing
another deployment's authority is prohibited. `publish_checkpoint` requires checkpoint publication and
readback. `resolve_copy_obligations` requires operator investigation of blocked or
unsupported copies. `retry_managed_cleanup` means repeat the exact managed-copy
command with the same intent UUID. `reapply_control` requires protected
reapplication; `none` means this observation requests no additional action.

Exit success means the status observation was encoded successfully, including a
`blocked` observation. It is not a recovery verification or cleanup
acknowledgement. Use `--verify-control-recovery` for strict verification and the
documented cleanup/reapplication commands for mutations. Status polling reserves
no execution capacity and grants no authority to delete or reopen access.
