# Storage Adapter SDK Compatibility

Status: accepted; current experimental release train is `0.20`.

## Upgrading from 0.19 to 0.20

**Breaking for Project 3 archive adapters, including earlier 0.20 builds.**
Implement the async method `HistoryArchiveStorage::validate_history_archive_timeline`
taking `&HistoryArchiveTimelineCheck<'_>` and returning `Result<(), StorageError>`.
The application dispatcher, PostgreSQL and memory adapters and downstream
compile fixture require all three timeline methods. External adapters must implement
the [single snapshot contract](storage_boundary/contract.md#collection-timeline-access)
before upgrading. Point-by-point reloads can miss concurrent revocation.
The check borrows the original inputs and permit for the duration of the
call. Finish with `validate_time` using a fresh adapter clock.

`capture_history_archive_timeline_batch` has a default implementation
using ordered point captures. The memory adapter and external compile
fixture inherit it. The application dispatcher forwards the operation
and PostgreSQL shares one catalog lock per batch. Existing adapters need
no change for this addition. Overrides must use `HistoryArchiveTimelineBatch`
to return the full ordered set or the saved prefix and refusal evidence.

Implement `validate_history_archive_refusal` to disclose a staging limit.
Both built-in adapters check authority and the original generation in one
snapshot, including when no point was saved. The default keeps a refusal
private and reports the request as unavailable. Existing adapters still
compile but must opt in to preserve the specific capacity response.

Add `stage_history_archive_timeline` taking a borrowed
`HistoryArchiveTimelineStage` and `load_history_archive_timeline` taking
the request UUID, principal identity and a borrowed live execution permit.
Stage once under the original producer and return a validated optional
`HistoryArchiveTimelineSnapshot` on load. Persist each member and charge
with its source. Restore in ordinal order with
`HistoryArchiveTimelineFragments::restore`. For a check with a checkpoint
ID, validate membership against that exact saved result. Direct checks
still require the original execution. No existing point task is converted.

Stop old processes and apply the [Project 3 migration](deployment.md#project-3-workload-lifecycle)
and matching runtime grants from a supported baseline. Recreate disposable
databases initialized by earlier project builds. The point task format and
HTTP discovery remain unchanged.

**Breaking for Project 3 storage adapters using earlier 0.20 builds.**
Upgrade task writers together to implement the
[hot expiry audit transaction](storage_boundary/transactions-and-events.md#native-history-expiry-admission)
with `HistoryExpiryRunTransition`. This changes the required behavior of
existing methods without changing signatures or tables. Earlier transitions
are not backfilled. Policy consumers must handle inaccessible and expired
reviews even when the expected policy revision has changed.

**Breaking for Project 3 archive adapters, including earlier 0.20 builds.**
Implement `HistoryArchiveStorage::validate_history_archive_path(&self,
check: &HistoryArchivePathCheck) -> Result<(), StorageError>` as an async
method. The application dispatcher, PostgreSQL and memory adapters and
the external adapter compile test now require this operation.

With the `openapi` feature, the schema for `StorageBackupHistorySection`
uses the same snake_case names as Serde. Regenerate clients that expect
PascalCase names. The Rust variants and existing data remain unchanged.
See the [archive result examples](lifecycle_archive_contract.md).

Follow the [group contract](storage_boundary/contract.md#grouped-archive-reads).
Check the leaf and up to seven ancestors in one snapshot after policy
evaluation. Use `HistoryArchivePathPin::validate` with the stored capture
and any live subscription. Recheck identities, local authority where
requested, and the original execution of each reader. Finish with
`HistoryArchivePathCheck::validate_time` using a fresh clock. Independent
captures retain their behavior.

Use `HistoryArchiveCaptureRequest::with_read_group` with
`HistoryArchiveReadGroup::start()` or `HistoryArchiveReadGroup::join(root)`.
Persist the optional `read_budget_root` with the original execution binding.
Use `HistoryArchiveCapture::validate_read_root` or its transactional equivalent
under lock and `read_attempt_bytes()` for the attempt allowance. Direct
reservations debit the requested amount. Resuming a grouped read must charge
both the original root and the current pin before work escapes the transaction.
Status inspection, authorization and physical retrieval ownership stay separate.

**Grouped version dependencies.** The 0.20 development SDK adds
`HistoryArchiveCapture::can_read_retained(now)`. Use it at frame admission
and on resume. An explicitly grouped, verified collection capture with a
nonempty dependency list can prepare its frame while its stored coverage
remains `DependencyIncomplete`. Check both the member and root before
enrollment and charging. Preserve the exact descriptor, verified primary
and original group on retry. A caller that used frame resolution as proof
of completeness must check [the full group](history_archive_reads.md#checking-version-dependencies)
before releasing rows. No additional trait method is required.

Older readers reject the new capture field. Stop earlier binaries and apply
the [consolidated Project 3 migration](deployment.md#project-3-workload-lifecycle)
from a supported baseline before using groups. Recreate disposable databases
initialized by earlier project builds. No released migration changes.

**Breaking for task adapters on the 0.20 project branch.** Update
`TaskQueueStorage::get_export_output` and `get_backup_output` to take
`StorageTaskReadTarget`. The first element from
`StorageTaskChildListQuery::into_parts` now has that type as well. Preserve
both `id()` and `identity()` through dispatch. Callers with a known UUID use
`StorageTaskReadTarget::new(id, Some(identity))` and
`StorageTaskChildListQuery::for_target`. Legacy numeric callers can use
`id.into()` and `StorageTaskChildListQuery::new`.

Follow the [task identity contract](storage_boundary/contract.md#task-identity)
for reads and cancellation. The application dispatcher, PostgreSQL and memory
adapters, and external adapter example migrate together. Run
`verify_task_output_identity` against a ready export and backup. No migration
or change to existing HTTP timestamp formats is required.

**Breaking for adapters using the earlier 0.20 project branch.** Handle the
new `LifecycleDeliveryChange::Acknowledge` variant. Persist the gap ID, source
generation and latest actor-bound review per slot. Use
`LifecycleDeliverySlot::from_retained` when reading existing slots. Resolve the
current operator, subscription, revision and original collection under lock.
Commit the audit returned by `acknowledge` with the slot, skipping writes for
an identical replay. Use `LifecycleDeliveryScope::for_dispatch` for fan-out.
On `Ok(None)`, advance the cursor without reserving capacity or recording a
gap. Propagate validation errors. Use `LifecycleDeliveryScope::from_audit`
to rotate affected slots' source generations on audit purge, including for
audit-only events. Refuse manual retry for an unavailable destination and
recheck grants at send admission.

PostgreSQL now uses the additive `LifecycleDeliveryScope::from_audit_metadata`
helper for retained lifecycle documents. Adapters with full envelopes can
continue to use `from_audit`. Both validate the same original scope. Roll back
the entire purge if a generation or completion receipt fails to persist.
During logical restore, clear prior event retention claims, their receipts
and lifecycle delivery state atomically with replacement of the event stream.
There is no new required trait method or database migration.

**Physical recovery correction for 0.20 adapters.** The recovery service
calls `DeletionControlStorage::recover_application_control` even when the
protected authority is unchanged. Update every adapter before running recovery.
Memory uses the additive `LifecycleDeliverySlot::invalidate_recovered_review`
helper. PostgreSQL applies the same operation in one verified update. Rotate
each retained source generation and clear the latest acknowledgement in the
incarnation transaction. Preserve the gap, canonical audit, charges and
tombstone deadlines. Ordinary source purge keeps its replay receipt.
Existing callers retain their signatures. No data migration is required.

**Breaking event adapter change.** Implement
`EventFanoutStorage::change_lifecycle_delivery` and
`EventFanoutStorage::lifecycle_delivery_slot`. Serialize slot allocation,
retirement, completion, fan-out and bounded purge with writes to the `events`
policy. Use the stable subscription UUID and original collection UUID or system
scope. Retain terminal charges through actual deletion. Refuse a new slot if
limits are absent or exhausted. Persist any omission in the same transaction as
the dispatch marker. A reservation grants no permission to send. See the
[lifecycle contract](lifecycle_audit_contract.md) for the retention rules.

**Breaking export submission change.** Implement
`ExportTemplateStorage::get_export_template_run` with a
`StorageExportTemplateRunTarget`. The server first loads the template's name and
owning collection through the authorization resource lookup. When returning
settings, match the target ID, name and collection in the same snapshot. A
changed identity returns `NotFound`. Check the target's remaining source-byte
allowance before copying or decoding settings. Return `api_capacity_source_bytes`
when the settings exceed it. The request body has already been charged.
The worker reads rendering text, content type and description during execution.

Implement `AuditEventStorage::read_protected_erasure_membership` using the
offline erasure authority. A successful lookup binds an event UUID to its
original operation, membership, historical collection and exact resource/version
pair. Keep the lookup available after ordinary events expire and update its
index atomically with control recovery and replacement.

Implement `AuditEventStorage::read_archive_movement_membership` for committed
warm archive movements. Store the original publication, execution revision,
resource and version alongside each event. A retry returns the original
membership, including after ordinary event cleanup. Transfer start, verified
readback, catalog publication and hot-source retirement each commit with their
own scoped audit event. For `StorageHistoryCollectionScope::Visible`, resolve
the allowed collection IDs and match the original collection UUID in the same
snapshot as the member. Missing or rebound collections grant no access.
`StorageHistoryCollectionScope::All` supports the unscoped administrator lookup
after collection deletion.

For `list_audit_events`, apply visibility and the requested filters before
counting. With an exact total, stop at 10,001 matching events and return
`api_capacity_candidates`. Count before seeking the page cursor. Without a
total, a page remains available even when more than 10,000 events match.
Apply `StorageAuditEventFilters::event_id_value` before limiting or counting.
The event detail route uses the same visibility checks and snapshot redaction
as a list and reads at most one retained event.
On ordinary resource history lists and object-name history, apply revision and
visibility predicates before counting. Stop on the first visible candidate
above `ApiRequestExactTotal::MAX_MATCHES` when exact totals are requested.
Return the typed capacity rejection. A paginated request without an exact
total may continue over more than 10,000 versions.

Resolve `StorageAuditEventFilters::member_value` against committed protected
membership in that same snapshot. Filter paired UUIDs on the same member,
preserve historical batch encoding, and require direct scope for lifecycle
facts. Reading the event list requires the canonical row to remain retained.
Count at most 10,001 selected IDs even for storage queries without a page limit.
Apply the 64 MiB source allowance to selected rows before fetching or copying
their variable-width fields. Count visible snapshots, metadata, stable identity
evidence, text labels and each use of a resolved principal name. Charge only
directly visible snapshots. Return `api_capacity_source_bytes` if the page
exceeds the allowance. Preserve cursor order and use the same snapshot for
measurements, row contents and enriched names.

For synchronous history reads, obtain the optional page budget from the current
execution scope. Charge selected versions before returning variable-width data,
including as-of lookups, class population, lookahead and repeated authorization
batches. A lookup used to establish the historical class shares the subsequent
object population's allowance. Retain the original visibility outcome for an
expired or mismatched version. Measure and load each version in one snapshot.
For `HistoryStorage::list_history_markers`, charge each selected marker to
that same budget before transferring or copying the projected fields. Include
the historical name and identity evidence. Exclude descriptions, schemas and
object data. A repeated seek or authorization pass consumes the allowance again
even when totals are disabled. This requires no signature or schema change.

**Breaking behavior for exact history reads.** The server's `HistoryReader`
checks a marker before calling `HistoryStorage::get_history_entry`. Charge the
full class or object version, including its metadata, to the same request
budget before copying or transferring it. Apply the resource, history ID and
visibility checks before measuring. A missing or invisible entry still returns
`None`. Adapters can reuse their ordinary history projection and measurement
in one snapshot. No method signature or database migration changes. Clients
receiving HTTP 413 can retrieve markers alone with the timeline route.

When loading a webhook preview for a lifecycle event, verify the sink grant
and the direct collection's stable UUID against the protected movement
membership. Use `StorageEventNotificationInput::for_movement_preview` to build
the allowlisted movement template input. Use
`StorageEventNotificationInput::uses_archive_request_scope` to identify
archive request events, including `lifecycle.archive.integrity_failed`.
These events belong to the read request even when no movement manifest
exists. Resolve the subscription collection’s current stable UUID under the
grant check and pass it to
`StorageEventNotificationInput::for_archive_request_preview`. Test delivery
admission continues to use `StorageEventNotificationInput::try_new` so
privileged audit documents cannot reach the delivery queue.

Recheck clock-dependent review protection while holding the policy commit lock
after verifying the predecessor and fence. Use
`HistoryLifecycleControlChange::validate_commit_at` or equivalent native checks;
preparing a transition does not freeze review or hold expiry. Preserve native
point tombstones (`valid_to == valid_from`) in retained read spans and treat them
as deletion gaps from that point onward. Unknown restore ancestry must remain
unresolved in inspection and preview coverage, matching admission.
Before scanning a class or collection, verify that its stable UUID is known
from current or historical resources or retained lifecycle authority. Return
`StorageErrorKind::NotFound` when all three sources lack the UUID.

**Breaking:** upgrade exact dependencies for all ten SDK crates together.
`OperationalStorage` now requires `HistoryLifecycleStorage`. Complete adapters
must implement scoped policy/hold/review control, atomic canonical audit,
revision/action-bound issued preview/application, opaque history read/publication
owners, mixed-protocol registration fences, and quarantine-only signed recovery.
Preserve configured current and historical authorization, original UUIDs, names,
intervals and read epochs through typed error evidence and restore remapping.
Preserve both archive-budget and lifecycle-gap evidence through adapter errors;
API request rejection reasons keep their existing priority.

**Breaking archive rewrite inventory change in SDK 0.20.** Implement
`HistoryArchiveStorage::history_archive_rewrite_inventory` for operator reads.
Hold one native snapshot from the first target through the last.
Implement `review_history_archive_catalog_window` under the supplied application
fence. Read the current catalog for one logical resource and call
`HistoryArchiveCatalogWindow::review` with the same fence. That operation
checks the half-open validity intervals and rejects more than 1,000 matches.
A missing catalog has generation zero and an empty membership. Return the
original catalog generation when its last descriptor has been withdrawn.
Read retained provider retrievals in the same snapshot for single-version and
batch reviews. Build `HistoryArchiveRetrievalInventory` from the immutable
source identities and attempt UUIDs, and apply it to each version's recorded
locations. Keep these attempts visible after consumer withdrawal and expiry.
Include their membership when validating a reviewed deletion transaction.
For each target, pass every physically retained query input whose captured
authorization names that resource and version to `with_source_captures`.
Include inputs with a full primary row, a verified projection, or authorization
facts alone, even after the read deadline. A reviewed hot-copy deletion must
account for these inputs before it can proceed.
Include retained query pins on every recorded immutable segment with
`with_segment_readers`, even when the query selected a different logical
version or its deadline has passed. Match artifact, attempt, destination and
object version. Keep these observations in the same snapshot as catalog and
displacements. Batch reviews admit up to 1,024 physical reader memberships.
Use `HistoryArchiveRewriteTargets::begin_inventory`, record the observation for
each requested target and finish the scan before returning. A target without a
recorded location still needs a fenced observation. Retain unsettled publication
commitments so an operator can review every blocker. The planner requires
settled observations before it reads any segment. At most 1,000 selected
versions and 1,000 physical frames can enter one batch. Release the snapshot
before reading artifacts.

At archive erasure admission, call the window confirmation’s `check_catalog`
on the entire resource catalog and its deletion fence under the same lock as
the rewrite inventory and decision write. The check re-enumerates the window
and verifies its members, generation and fence. On replay, match the original
selector and fingerprints against the persisted decision. Upgrade recovery
readers before storing this selector in a checkpoint. Preserve the reviewed
backup and replica IDs and kinds on the decision. Recovery requires each declared
ID in the copy ledger. Only the owner of the corresponding physical segment
can supply a filesystem retirement receipt. Independent backup and replica
obligations remain blocked until their own evidence can be authenticated.

**Breaking archive copy history lookup.** Implement `history_archive_copy_history`
under operator database authority. This replaces the unreleased
`history_archive_pinned_copies` method and returns `HistoryArchiveCopyHistory`.
Update any dashboards using the draft operation label to `history_archive_copy_history`.
Observe the exact resource, version and application fence together. Include
retained query captures across principals, and keep their immutable references
when reclaiming them. Record each former catalog location in the same transaction
as the replacement, including copies never captured by a query. Complete adapters
can use `HistoryArchiveCatalog::publication` to derive the next generation and
its displaced locations from the same validated input. A failed publication must
roll back its evidence. A repeat of the same location adds no obligation.

Return each immutable location once and reject conflicting manifests. Lookups
allow up to 1,024 capture references, 1,024 historical references and 1,024
distinct physical locations in total, including the current location. Pass the
resource catalog from the same read snapshot to the observation constructor.
Return its generation even when the selected version has no catalog entry.
For an absent resource catalog, pass an empty catalog for that resource. Read
backup copies from their own inventory. Pass the exact target’s pending
publication commitments to `HistoryArchiveCopyHistory::from_sources` from
the same snapshot. Each commitment is SHA-256 of the original 32-byte request
commitment followed by the 32-byte encoded-intent digest. Include every
unsettled claim regardless of producer liveness or catalog membership. The
owner registry bounds this set to 256. A live claim can overlap a recorded
location after catalog handoff. Recorded history
begins when the relevant migration is installed.

When a worker parks a delayed archive query, pass its locked task's previous
checkpoint to `HistoryArchiveRetrievalSnapshot::provider_wait_audit_event`.
Append the returned event in the transaction that releases execution capacity.
A later poll or worker reopening the same checkpoint preserves the original
wait fact. Older checkpoints retain their original audit coverage.

On a worker's terminal archive failure, use the task's retained logical
identity evidence to call `archive_request_failed_event` and append the returned
fact in the same lease-fenced transaction. Preserve ordinary failure settlement
when legacy evidence cannot resolve the original scope. Keep diagnostic text
in the task event.
Record `archive_request_stopped_event` with actual terminal settlement,
the authoritative stop reason and the immediate actor kind. A pending stop
request may still race the worker. Publish the terminal fact with the same
transaction as the stopped task and its ordinary task event.

**Breaking archive result publication change.** Supply the worker's
`HistoryArchiveReadOutcome` when constructing `HistoryArchiveTaskResultPublication`.
Use that same outcome for the encoded document's coverage. Preserve a confirmed
missing pinned artifact separately from other unavailable reads.
Implement `ArtifactStore::confirm_missing_publication` when the adapter can check
the original destination registration and physical absence together. The default
reports no confirmation.
Append all of `HistoryArchiveResultWindow::publication_events(output.outcome())`
in order in the terminal transaction. A failed commit rolls back the integrity
fact, readiness and result together.

At publication, retain the original request UUID, principal, collection and
verified download window alongside the readiness event. Preserve this work
across task-detail purge, expiry of the source pin and physical cleanup after
the deadline. A bounded maintenance transaction selects a due window, appends
its `HistoryArchiveResultWindow::expired_event` and acknowledges that same
obligation. Replica retries share the event identity and occurrence time. A
physical deletion before the window closes cancels the pending expiry record.

When appending archive request events, resolve the
original collection UUID in the same transaction. Pass its current
compatibility ID and retained identity evidence to
`HistoryArchiveRequestEvent::for_current_collection`. If the collection has
been removed, publish the protected event with no direct collection. Preserve
the original scope on replay. The audit query must compare the captured and
current collection UUIDs before calculating totals or returning rows.

Clients matching `ApiRequestRejection` exhaustively must handle `Candidates`
and `SourceBytes`. Both map to `StorageErrorKind::InputTooLarge` and terminal
HTTP 413. Their wire reasons are `api_capacity_candidates` and
`api_capacity_source_bytes`, respectively. Aggregate adapters must charge
each candidate capture against one cumulative budget, including repeated reads.

**Breaking archive recovery capability.** Complete adapters must implement
`load_history_archive_cleanup` and `settle_history_archive_cleanup` under
offline control authority. Load the original, uniquely pinned claim under the
quarantined application fence and matching runtime isolation. Allow provider I/O
outside the transaction. Revalidate the complete claim and both ownership tokens
under lock before atomically settling the claim, child, parent and capture pin.
Preserve the original capture and check all remaining obligations before exposure.
Upgrade the adapter together with the 0.20 SDK and recovery binary.

The synchronized 0.20 train also includes the mandatory audited
`RuntimeSettingsStorage` capability introduced on the parallel main line. Implement
complete snapshots, atomic revision-checked updates and audit history, preserve
settings during restore, and emit runtime-settings notifications. The
[runtime settings integration contract](#runtime-settings-integration-in-the-019-train)
applies with all ten exact dependencies pinned to `0.20.0`.

**Breaking size-accounting capability:** implement
`HistoryLifecycleStorage::observe_history_size` on every complete adapter.
Capture authority, exhaust the complete retained family, resolve captured
attribution, fold `HistorySizeCensus`, and retain any pressure transition with
canonical audit in one serialized history control transaction. A truncated,
ambiguous or over-budget scan cannot produce a complete gauge. Use the versioned
`HistoryLogicalBytes::measure_json_v1` / `measure_fields_json_v1` format or its
native equivalent, never compressed or physical table bytes. Persist immutable
`HistorySizeTransition` lineage, including terminal capacity reserves, through
checkpoint, merge and recovery. Preserve the original clock, initiating
principal and observation source. Older receipts without a source must replay
their original audit metadata. Keep pressure
progress out of history read revisions because it changes no exclusion or
permission. Return `HistorySizeObservation` for independent protection by the
trusted service before acknowledgement. This capability authorizes no deletion.
Upgrade matching adapters, binaries and grants during the
[Project 3 offline migration](deployment.md#project-3-workload-lifecycle).
Older decoders cannot retain pressure evidence. See the
[accounting contract](history_retention.md#scope-and-original-clocks).

**Breaking size-selection/recovery contract:** initial size-bearing passes use
`HistorySizeCensus::for_family` and `HistoryExpirySizeSelection` to prove complete
accounting and exhaust the unchanged family again before choosing its bounded
oldest eligible prefix. Share the original five-second planning clock and 64-MiB
metadata budget; cap each pass at 100,000 rows. The admission result reports both
passes' source examinations (up to 200,000), and exposes accounting-unavailable
fallback in task progress. Preserve independent age-or-size short-circuiting.
Native intent/audit failures cannot fall back or commit partially.

Preserve `HistoryExpirySizeAuthorization` with every size-dependent member,
including its original episode, observed bytes and reserved logical bytes.
Pending unreceipted copies reserve bytes once per exact source, and selection
stops at the lower target. Ending pressure does not release an independently
protected exclusion or erase its original cleanup cause. Recheck current policies,
holds, native intervals and dependencies before deletion; keep first receipts
through replay. Protect pressure changes even when a pass selects nothing.
Upgrade all adapters and checkpoint/restore readers before retaining these facts;
older decoders cannot preserve their authorization. Keep signed evidence and roll
forward. Production activation and P6 remain gated.

**Breaking expiry-admission capability:** implement
`HistoryLifecycleStorage::admit_history_expiry` using native selection under the
same authority transaction as intent and canonical-audit retention. Require the
original OnlineV1 application scope, current policy/deletion/incarnation fences,
and a fleet with no Legacy producers. Callers provide a stable batch/run request,
not membership; retries inspect the original batch instead of selecting again.
Generic policy commits preserve retained expiry byte-for-byte on both adapters.
Capture endpoint and class/collection ownership at version creation; preserve it
through closure, same-version refresh and restore. Older missing ownership stays
unresolved. Never infer historical ownership from a current row during selection.
For ordinary age pages, measure native rows within the 1000-source-row bound;
all admitted batches retain the 1000-member/16-MiB input bound. Transfer
only bounded identity/authorization metadata. Preserve current/open copies and
retained schema revisions. Keep admitted membership and object authorization facts
through checkpoint capture and recovery; primary admission is not independent
protection or removal permission.

**Breaking return type:** return `HistoryExpiryAdmissionResult` rather than
`Option<HistoryExpiryManifest>`. It carries optional membership, the examined row
count, `oversized_source_rows` and `HistoryExpiryScanProgress`, including when no
batch was admitted.
Construct it through `request.scan_window(native_boundary)`, `observe`, `advance`
and `finish`. Count examined rows before closure, scope, identity, visibility or
dependency filtering. Stop at a byte boundary; defer a row that fits a fresh page,
but use `advance_oversized` after observing an individually oversized row. This
records one explicit outcome and advances once; it does not grant removal or
create a receipt. A row that fits a fresh input/identity budget must remain
deferred, even when the current page has insufficient space. For task pages, commit nonzero
`oversized_source_rows` as a task warning together with its continuation and
accounting so later eligible rows can progress without hiding deferred sources.
PostgreSQL measures only the
bounded prefix and one over-budget row, suppressing its identity metadata before
transfer. Size/resource qualification remains separate from these encoding bounds.

Consumers use `next_page` with a fresh batch identity and current policy fence.
Continue inside the original finite native boundary, then start a new pass after
`PassFinished`. This revisits late commits, old versions closing later and changed
protections; an allocated ID or timestamp is never a committed-data watermark.
New rows cannot extend an existing pass indefinitely. Continuations preserve the
original run, scope, origin, application incarnation and deletion revision;
policy changes remain subject to fresh admission checks. Native positions use
canonical unsigned decimal strings and remain adapter-owned traversal hints.
They are neither immutable membership nor deletion/recovery authority.

**Breaking expiry task contract:** add `TaskKind::HistoryExpiry` to exhaustive
matches and implement `HistoryLifecycleStorage::process_history_expiry_task` and
`HistoryLifecycleStorage::recover_history_expiry_task`.
Read `HistoryExpiryTaskPayload` and the bounded version-1 checkpoint without
reinterpreting unknown actions, versions, task UUIDs or application images.
Require initiation-bound authorization for fresh selection. Admission, required
audit, exclusions, checkpoint and resident accounting must commit atomically;
uncertain retries resolve the original retained manifest before selecting again.
Preserve the separate `StorageTaskExecutionPhase::HistoryAuthority` across task
cancellation and restore. Only an empty finished scan pass may complete without
production activation; an admitted batch remains pending until protected execution succeeds. Production workers use
`TaskWorkerKinds::STANDARD` until activation is qualified. Leave unknown expiry
formats unclaimed even when a worker supports the kind.

The gated expiry task request can carry trusted `HistoryExposureProtection` from
independent authenticated read-back. This proof is not serialized task input.
`process_history_expiry_task` then removes at most one retained exact closed copy,
atomically with its first receipt, audit and checkpoint. Both adapters must
recheck current policy, holds, native identity/interval, dependencies and original
application/task ownership, and wait for positive settlement of all pre-exclusion
publication owners. Receipted members are never reselected; absence cannot prove
a first removal. A completed checkpoint requires independently protected receipts
and finalization checks its exact counts against the ledger. One task processes
one bounded batch or an empty finite scan pass; future tasks start fresh scans.
This internal executor does not enable production registration or task producers.

`recover_history_expiry_task` serializes one retained batch under the original
OnlineV1 control scope. Resume its waiting owner without replacing its checkpoint
or deadline, no faster than once per 30 seconds. Keep cancelled/timed-out tasks
terminal; adopt their remaining obligation, or a purged owner's, into one internal
cleanup task. Its payload v2 binds the original batch/run, origin and application
image and cannot select a new page. Commit the queued payload, admission accounting
and audit together; persist the execution checkpoint only after claim/deadline
admission. `TaskMetadataDetails::HistoryExpiry` has an optional `recovery_batch`;
retain it through terminal payload/checkpoint redaction for indexed owner discovery. An active owner prevents adoption; a busy row must cause retry.
Successful finalization clears the task checkpoint, so recognize completion from
the successful owner and retained receipts. Recovery never grants removal authority
and remains gated with production expiry. Original clocks and receipts survive
every ownership change; a changed application image requires separate recovery
qualification.

Finite H1/H4 qualification runs one warm-up before five fresh measurements per
shape. Each repetition has its own isolated CI runner and PostgreSQL container;
the measured repetitions start only after warm-up succeeds. Every repetition
retains the same workload, 30-minute phase bounds and worker/database resource
caps. Each job keeps its four-hour limit, and aggregation also requires every
complete case to finish within four hours from warm-up start to its final
measured job's completion, including intermediate queue time. This qualifies
finite independent runs, not long-lived database-process or churn robustness.
A shape report cannot qualify the complete profile. Aggregation requires all thirteen
shapes and all six repetitions, identical settings and binary provenance, and
recomputes acceptance, per-repetition database limits and raw RSS evidence before
publishing the 78-run profile. Each reported fixture, worker and replay phase
must finish within its original 30-minute bound. The logical-size shape exercises
65 updates per scope, protected size witnesses and oldest-first ordering through
the actual worker, independent protection and signed restore/replay. It retains
the existing 1000-examined-row profile ceiling, memory and CPU limits; it does not
establish steady-state lag acceptance. The additional `census` shape provisions
400 real child collections through ordinary native history triggers, then
closes 251 versions of each. Its 100,800 filler versions keep the family above
the census row ceiling throughout execution. Combined HTTP/worker replicas must
report unavailable accounting for every original task, select only independent
age membership and preserve the unselected filler versions, active hold and
pressure state through signed full-history restore/replay. The fixture must stay
within one recovery metadata page. Recovery now traverses larger current/open
inventories while holding the original application/history authority locks,
using pages of at most 1,000 identities and 1 MiB. A deferred identity is
validated on the next page; an identity exceeding a whole page still blocks
exposure. Projection repair and all pages share one five-second clock, reduced
to any tighter inherited timeout. Partial traversal, malformed or excluded
ancestry and timeout leave quarantine intact. No page cursor is completion
evidence. The temporary
`ci:history-envelope` label measures just this shape on both profiles; this
focused result cannot qualify the complete profile. The `metadata` shape uses
ordinary export-template triggers to capture 513 closed versions with long
related-object alias paths. Their combined identities exceed 64 MiB while the
family remains below 100,000 rows and each identity below 1 MiB. The final current
version has narrow references, preserving the unchanged recovery exposure bound.
Both combined shapes require the original tasks to report unavailable accounting,
make age-only progress and preserve held filler, pressure and first receipts
through signed full-history restore. A focused `metadata` dispatch measures only
that component. The `policy_count` and `hold_count` cases retain 4,096 policy
revisions or 2,048 live holds (including reserved terminal capacity), respectively,
while normal HTTP/worker expiry and signed replay preserve those facts. These are
separate admissible populations under the shared 4-MiB control budget, not a claim
that every independent maximum fits simultaneously. The `pending_count` case
admits native one-member obligations after taking the pre-expiry backup, then
requires the original worker admissions to fill the journal to 256 pending
intents. The initial claim barrier checks that the held HTTP responses prevent
removal from the newly admitted original scopes; older exclusions may correctly
progress despite those newer reads. Recovery maintenance rotates over at most
16 retained intents per queue poll, including completed intents whose original
task may still need finalization. Real recovery tasks must finish every retained obligation before workers
stop; full restore must preserve the resulting first receipts and release
quarantine. Focused dispatches qualify only their selected component. Aggregation
fetches every job page before accepting complete source and timing provenance.
The `inventory_rows` case retains 1,201 current child collections and their open
versions, exceeding the recovery row-page bound while staying below the metadata
page bound. The `inventory_metadata` case keeps 16 templates' current/open
identities wide through ordinary reference-capture triggers, exceeding 1 MiB in
aggregate while each identity remains below that bound. Each case preserves its
held closed filler, policies, pressure and original receipts through the real
HTTP/worker and signed full-history restore/replay paths. These are finite
qualification cases; broader restore/concurrency and HTTP/QoS gates remain open.
The separate `History census qualification` workflow uses the temporary
`ci:history-census` label for seven native component probes, with one warm-up and
five fresh measured processes per probe on each database resource profile.
Every process receives a fresh clone of the migrated baseline database, so
rolled-back bulk fixtures cannot contaminate later probes with dead tuples.
It tests supported censuses, the inclusive 100,000-row and 64-MiB metadata bounds,
and row, individual-identity and cumulative-metadata overflow. Boundary probes
may report complete accounting or explicit unavailability under the five-second
clock; overflow must never return a complete gauge. Supported probes must finish
completely. Each attempt must terminate within ten seconds, leave no partial
authority after transaction rollback and release its control gates. Raw 20-ms
RSS/high-water traces and enforced 512-MiB/two-CPU limits accompany each report.
The 100,001-row probe retains overlapping deployment/collection size sources, an
active hold and an existing size-selected member before exhausting accounting.
Its initial complete accounting charges the held copy to the specific source
without double charging the deployment source. Exhaustion must preserve original
pressure receipts, pending membership and holds. Size-only admission selects
nothing; age-or-size admission selects independently eligible age members without
size witnesses, pending-copy reselection or held-copy selection. Each admission has its own ten-second liveness
bound. A one-second terminal sampling grace is excluded from operation timings.
These are native component measurements, without the combined HTTP/worker
baseline or maximum-count policy, hold and pending-journal populations. Neither result alone
qualifies the combined maximum-census worker envelope. Remove the investigation
label after recording the tested commit and results.
Restore/replay must preserve
first receipts and release quarantine. [P6 sustained-load qualification](performance/task_retention_measurement.md#29-december-2026-scope-decision)
remains outstanding.

**Breaking recovery capability:**
`HistoryLifecycleStorage::reapply_history_expiry` is a required, trusted recovery
operation. It removes only one retained exact version under current independently
protected authority, application quarantine, and positive runtime/publication
drain. An absent copy is accepted only with its retained first-removal receipt.
Return `true` only for one actual physical deletion, or `false` for an absent
copy with its protected first receipt; reject unproved absence and failed fences.
Reintroduced copies preserve that receipt and its original clock. Recheck policy,
holds, intervals and dependencies; never widen removal to a derived version.
Exposure release must reject incomplete receipts or remaining excluded copies.

**Breaking warm archive admission capability.** Implement
`HistoryLifecycleStorage::submit_history_warm_archive_task`. Validate the
original OnlineV1 publication and application permit, then recheck the exact
closed version, current policy, holds, dependencies and initiator. Serialize
manual and scheduled admission against the same task capacity and active
version. Return the original compatible task on a retry. Its immutable attempt
and initiator must survive coalescing. A worker may claim the task only when its
registered filesystem destination matches the stored assignment.

**Breaking destination-review capability.** Implement
`HistoryArchiveStorage::review_history_archive_destination` on the protected
operator snapshot. Require the supplied application fence, inspect all catalog
encodings with the shared limits and include retained pins, displaced locations,
publication claims, unfinished movement assignments, retained policies and
provider attempts without requiring an attached consumer.
The offline status service also checks the authenticated deletion repository.
The result provides evidence for reconciling a draining destination.

**Breaking warm archive retirement capability.** Implement
`HistoryArchiveStorage::review_warm_archive_retirement` and
`retire_warm_archive_source`. Return the settled publication only to the
leased task after readers admitted through its handoff have drained. Bind the
filesystem readback to the original publication. Recheck the current authority
and catalog, then commit the exact removal, its receipt and historical read
authorization together.

Implement `discover_history_warm_archive_tasks` to advance one finite scan
per destination across worker restarts. Limit the native page before filtering,
restart after the captured upper position, and recheck eligibility on admission.
Discovery returns scheduled observations carrying their original governing policy.

Pass the task's storage-authoritative execution deadline to
`HistoryArchiveCaptureRequest::authorize_movement`. Retain it with the
publication. If recovery finds a matching task that has never started, settle
the file and defer checkpoint attachment until the next real claim. Match
the complete stored assignment, stable task UUID and local task ID, charge the
checkpoint and preserve the earlier execution cutoff in the claim transaction.

Before retiring a verified source, load the settled handoff and use
`retained_artifact()` to obtain its immutable reference and ownership intent
digest. Run `FilesystemArtifactStore::verify_retained_publication` outside the
database transaction. Pass that receipt to `HistoryArchiveRetiredSource::from_primary`
along with the locked source, handoff, current catalog and policy selection.
For task-backed publications, the receipt must also answer the filesystem
challenge committed by the original publisher. An older task handoff without
that commitment retains its hot source.
Preserve the earlier of the original and current policy recheck times.

**Breaking shared admission capability:** implement
`HistoryLifecycleStorage::submit_history_expiry_task` atomically under the history
control and task-capacity locks. Preserve one active task per exact stable
family/scope across both triggers and cleanup adoption. Coalescing returns the
original owner without charging admission again or refreshing its clocks. Retain
`TaskMetadataDetails::HistoryExpiry::admission_scope` through payload redaction;
legacy requests derive the same key from their payload. A busy owner requires
retry. Resolve retained cleanup before creating fresh work. Periodic origins may
carry their immutable retained `policy` reference; preserve it and the original
initiator through task/principal deletion. Validate its retained expiry binding,
and recheck actual member eligibility at execution. Manual services must recheck
configured administrator authority even when returning an existing task.
Update Rust constructors and exhaustive field patterns: `HistoryExpiryOrigin::Scheduled`
gains `policy`, and `TaskMetadataDetails::HistoryExpiry` gains `admission_scope`.
Use `None` for legacy origins/metadata; new periodic requests should use
`HistoryExpiryTaskSubmission::periodic` with their retained policy record.

Complete the [Project 3 offline upgrade](deployment.md#project-3-workload-lifecycle)
before starting matching binaries. The policy includes history expiry as
the eighth kind and `archive_query` as the ninth kind. Supply a capacity and
a scheduling weight for each of the nine kinds when updating policy.
Retained history expiry tasks, accounting and receipts prevent downgrade.
Preserve independent recovery evidence and roll forward. Upgrade complete
adapters and refresh runtime grants. Production registration, manual and
periodic admission, physical removal and scheduling stay gated.

**Breaking error contract:** `ArtifactError` no longer implements `Clone`, `Eq`
or `PartialEq`. Move errors rather than copying protected causes. Its neutral
`Source` retains an owned `Error + Send + Sync` with redacted display/debug;
`AbortFailed` retains the productive and abort failures separately. Standard
`Error::source` exposes the primary branch only. Inspect the explicit abort
accessor for cleanup diagnostics, never as productive authorization causality.
The application bridge must validate its own original-scope cause before any
API/task projection. Do not traverse arbitrary source chains, stringify causes
for classification, or serialize raw error evidence.

**Breaking task-artifact cleanup contract:** implement
`TaskArtifactStore::abort_task(&TaskArtifactCleanup)` as an exact nonproductive
operation. Match the original immutable attempt, task ID and claim token, wait
for outstanding writes, and reject unknown, published or foreign attempts.
Cancellation, lease loss and old application fences must still permit this abort;
never use it to authorize reads, writes or publication. Physical reservations
remain until bounded cleanup confirms removal.

Publication admission retains its original runtime isolation domain after
unregistration. Missing `renderer_isolation` remains the legacy parent-only
encoding. Trusted startup may attest `inherited_lock_v1` only after fixing the
renderer supervisor's inherited shared lock before any template execution.
Preserve that original attestation in publication ownership; compare the nonce,
device and inode as lock identity, independently of coverage. Recovery's current
descriptor must never promote an older owner. Reject unknown protocol values.

**Breaking isolation descriptor upgrade:** stop older producers and descriptor
readers, upgrade the producers/readers and matching renderer binary, then start
the new versions. Configured startup records the new proof automatically. Older
readers may reject the additional field; preserve unresolved parent-only owners
and roll forward.
No new migration version is required. Both adapters may retire originally
protected HTTP/export owners after actual exclusive process isolation and native
application fencing. Parent-only HTTP/export owners and external publication
claims stay charged; process death does not reconcile a provider outcome.

Apply the [Project 3 migration](deployment.md#project-3-workload-lifecycle),
refresh runtime grants and retain independent format-3 recovery material.
Once retained expiry exists, preserve its original authority and roll forward.

The migration installs the combined history publication/producer entry.
Both adapters accept registered OnlineV1
owners; Legacy archive owners remain valid only before retained expiry. Archive
capture refuses resources with retained collection-expiry membership, including
archive fallback. This compatibility change is not deployment activation:
production stays Legacy and PostgreSQL generic expiry admission stays disabled
pending physical replay, protected executor and transport retirement/resource
evidence. No hot-source retirement is enabled by this bump.

## Upgrading from 0.18 to 0.19

Capture persistence exhaustion must carry the bounded, request-bound
`HistoryArchiveBudgetEvidence` obtained from a prepared capture's
`staging_budget_error()`. Preserve it through adapter error conversions with
`history_archive_budget_evidence()` and `StorageError::history_archive_capacity`.
It is not configured authorization or a query pin: authorize its historical
facts and recheck the original owner, fence, generation, principal and deadline
before projecting a budget outcome. Bare `InputTooLarge` remains an error.
The proof contains no payload, has redacted debug output and no serialization.

**Breaking:** update exact dependencies for all ten SDK crates together.
`QueryStorage` now requires `HistoryArchiveStorage`. Every complete adapter and
downstream compile fixture must implement persisted catalog reads/publication,
bounded hot-input capture, immutable query pins, principal-bound capture access,
and cumulative read-work reservation. There is no optional unsupported adapter.
The first query service supports collection history only; unsupported families,
formats and dependency shapes report typed incomplete coverage.

Implement the original application/deletion permit and registered Legacy owner
checks at every catalog, capture, execution and result-access entry. Preserve
captured identities, intervals, generation, owner and deadline. Never refresh an
old permit after external work. Catalog replacement must not rebind existing
pins. Keep capture/catalog allocations and cumulative physical work bounded.

The shared capture constructor defaults to a full-row snapshot. The collection
read service opts into `HistoryArchiveCaptureRequest::for_retained_read`. An
adapter must supply its actual observed primary and preserve the resulting
capture across reload and read reservation. Use `resolve_retained_row` with the
verified segment frame to return a pinned archive row. A verified pin has
historical authorization facts and a SHA-256 commitment, so `hot()` returns
`None` for that representation. Upgrade readers of persisted query pins before
admitting compact pins. Publication continues to use full-row snapshots.

For large collection descriptions, `retained_primary_descriptor` identifies
the one supported entry for which a native projection is valid. The adapter
can return a normal full row or pass a single snapshot's description digest,
escaped UTF-8 byte count and projected row to `observe_primary_description`.
The projected row has an empty description. The returned input preserves the
bounded historical authorization facts for incomplete coverage, and only an
observed match can create a verified read pin. Full captures and publication
must still read the original row. Upgrade exhaustive matches on
`HistoryArchiveInput` for `ObservedPrimary` and `CorruptPrimary`.

The [Project 3 migration](deployment.md#project-3-workload-lifecycle) installs
the archive read and lifecycle gates together. Refresh runtime function grants
and preserve the original owner checks. Never bypass runtime gates to activate
expiry. Catalogs and pins survive logical restore. Old application fences
invalidate access. Rollback refuses retained catalogs and pins.

Public archive tasks/API routes and primary-copy retirement remain disabled.
Broader families, durable task activation and full #514 performance qualification
remain open. See [collection archive reads](history_archive_reads.md).

## Lifecycle delivery settings

Preserve the optional `lifecycle_delivery` object with the rest of the
`events` document in the existing runtime settings transaction. Its revision
is the group's revision. `StorageEventsPolicy::lifecycle_delivery` returns
`None` for legacy or cleared settings. Preserve that absence across reloads.
Upgrade all readers before using the [new field](runtime_settings.md#lifecycle-delivery-limits).

`StorageLifecycleDeliveryLimits::remaining_deliveries` takes the deployment
and scope counts of all retained rows, including terminal rows. It applies
both row ceilings and both byte ceilings using whole 8 KiB reservations.
`remaining_gap_slots` counts subscription slots separately, including retained
tombstones. The calculations grant no reservation. Future admission must read
usage and the current policy and persist each decision in one transaction.
Lifecycle delivery stays disabled.

SDK 0.20 adds `LifecycleDeliverySlot::continuity()` and
`with_continuity(...)` without changing trait signatures or the stored slot
format. The existing PostgreSQL and memory implementations of
`EventFanoutStorage::lifecycle_delivery_slot` project this evidence on reads.
Other adapters should read the slot and compare the current application
incarnation with its original value in one snapshot. Preserve that original
value across logical restores and supported physical recovery. PostgreSQL
installs it in the [Project 3 migration](deployment.md#project-3-workload-lifecycle).

Newly constructed or hydrated slots default to
`LifecycleDeliveryContinuity::Unassessed`. This supplies no assurance of
complete history. After an incarnation change, return
`LifecycleDeliveryContinuity::RecoveryGap` even for slots reserved after the
change. Report earlier coverage as unknown with reason `recovery_gap`.
An empty slot, acknowledgement or ordinary audit purge cannot resolve that
uncertainty. Compute the assessment independently of gap visibility, counts,
review receipts and source generations.

## Runtime settings integration in the 0.19 train

Keep all ten SDK dependencies on exactly `0.19.0` together. This is a breaking
supported Rust crate change: `OperationalStorage` now requires
`RuntimeSettingsStorage`. Implement `load_runtime_settings`,
`update_runtime_settings`, and `list_runtime_settings_changes`; an adapter cannot
substitute empty or unsupported implementations.

Return complete snapshots for all supported settings groups. Persist each assignment
with its revision, and commit a changed assignment and exactly one audit record
atomically. Reject stale revisions with the current revision; an unchanged
assignment must not advance the revision or append an audit record. History is
bounded and newest-first. Keep runtime settings and their audit history across
logical restores, and exclude both from portable backups.

Replace `QueryUsageStorage::query_observation_control`,
`QueryUsageStorage::set_query_observation_control`, and
`StorageQueryObservationControl` with the runtime-settings capability and typed
values. Replace `StorageNotification::QueryObservationControl` with
`StorageNotification::RuntimeSettings`; notification providers must support the
new topic. Diagnostics use `StorageCapability::RuntimeSettings` and the new
operation names.

The PostgreSQL adapter requires migration
`2026-11-06-000001_runtime_settings`, which imports the existing query-observation
override as an audited revision. Upgrade all API and worker replicas together
before accepting runtime-setting changes. Run the shared runtime-settings and
restore conformance tests, plus adapter-native atomicity, stale-revision, audit,
and notification coverage. The SDK retains its Rust 1.88 minimum version.

## Upgrading from 0.17 to 0.18

This is a breaking coordinated release of all ten storage SDK crates.
`WorkflowStorage` now requires `ApiRequestAdmissionStorage`, so every complete
adapter must implement authoritative policy read/compare-and-replace,
`admit_api_request`, and `settle_api_request`. Update exact dependencies together.

Reserve deployment and stable-principal occupancy atomically. Snapshot the
committed revision and finite policy in `StorageApiRequestPermit`; its validated
owner UUID is distinct from a task identity and cannot come from HTTP payloads.
Preserve the inherited permit through synchronous, asynchronous and spawned
execution scopes. Check the exact owner and application incarnation at every
productive persistence boundary. A nested call cannot refresh an older producer
by substituting a newer permit.

Settlement must fence new work and await already-issued work before freeing
occupancy. Expiry or a disconnected caller alone is insufficient. This partial
slice does not automatically reconcile crashed owners: lost owners remain
charged until demonstrated fenced recovery, potentially exhausting capacity.
Follow the stop/isolate-and-settle operator procedure in the request admission
guide before restarting producers. Cleanup is
idempotent and must not remove a replacement owner. Policy reductions drain
existing owners under their original allowances. Preserve authoritative policy
and cumulative physical-attempt charges across logical restore, fence older
application incarnations, and never resolve old ownership using reused integers.

Preserve `StorageError::api_request_rejection()` through adapter conversions.
Read this accessor **before** consuming an error with `into_parts()`: that existing
four-element tuple is unchanged and does not carry request admission reasons.
`ApiRequestClass` and `ApiRequestRejection` are closed SDK vocabularies; consumers
must review their semantics when advancing to this train. HTTP consumers should
still accept unknown future reason strings using status and retryability.

This train delivers the partial occupancy/fencing slice of #521. It does not
establish H5 candidate/source-byte or hard-heap acceptance. Run shared request
concurrency, retirement, policy-draining and deadline contracts, plus native
transaction/disconnect/restore tests. See the
[request admission contract](api_request_admission.md) for coverage and remaining
resource gates; keep those gates open when integrating this slice.

## Supported Crate Graph

The 0.19 train adds mandatory persisted history catalog and query capture. See
the [0.18 to 0.19 upgrade](#upgrading-from-018-to-019) before updating adapters.

The statically linked storage adapter SDK consists of these crates:

| Crate | Supported purpose | Supported features |
| --- | --- | --- |
| `hubuum-budget` | Immutable byte policies, cumulative accounting, and bounded writers | Default only |
| `hubuum-computed-fields` | Validated computed-field definitions and deterministic evaluation | Default only |
| `hubuum-schema-diagnostics` | Generic bounded diagnostics for `jsonschema` errors | Default; `openapi` |
| `hubuum-domain` | Validated identifiers, revisions, JSON Patch, and domain values | Default; `openapi` |
| `hubuum-events-core` | Event catalog, envelopes, filters, and mutation provenance | Default; `schema` |
| `hubuum-regex` | Bounded portable regex language, compiler interface, and conformance cases | Default only |
| `hubuum-query` | Bounded, backend-neutral query parsing and values | Default only |
| `hubuum-task-core` | Task identity, idempotency, validated execution limits and cooperative stop contexts | Default only |
| `hubuum-storage-core` | Complete capability traits, DTOs, errors, transactions, and aggregate | Default; `openapi` |
| `hubuum-storage-conformance` | Reusable behavioral certification for complete adapters | Default only |

The diagnostic crate is independently usable and has no Hubuum dependencies.
It is currently a publishable prerequisite in this train; actual standalone
publication and a separate release cadence require a later review.

Their publication graph is closed:

```text
hubuum-storage-conformance
        |          |
        |          +-- hubuum-domain
        v
hubuum-storage-core
    |       |       |       |       |
    |       |       |       |       +-- hubuum-task-core
    |       |       |       +---------- hubuum-query
    |       |       +------------------ hubuum-events-core
    |       +-------------------------- hubuum-domain
    +---------------------------------- hubuum-computed-fields

hubuum-storage-core --> hubuum-budget
hubuum-storage-conformance --> hubuum-events-core
hubuum-storage-conformance --> hubuum-query
hubuum-domain --> hubuum-schema-diagnostics
hubuum-query --> hubuum-regex
```

Every in-graph dependency uses an exact version requirement. The ten packages
share one version and are released together. The root application and
`hubuum-storage-postgres` are not part of the supported SDK. PostgreSQL remains
the in-repository reference implementation, while an external adapter depends
only on the graph above.

The SDK is a Rust source compatibility contract for static Cargo composition.
It is not a dynamic plugin ABI, wire protocol, runtime capability handshake, or
server embedding API.

## Versioning and Aggregate Evolution

The SDK remains `experimental-public` during the `0.x` series:

- a patch release is source compatible with its minor line;
- a minor release may make a documented breaking change;
- all ten crates still advance together, even when only one crate changes; and
- adapter manifests use an exact requirement for `hubuum-storage-core` and the
  matching `hubuum-storage-conformance` release.

At `1.0.0`, ordinary Semantic Versioning applies: compatible additions use a
minor release, fixes use a patch release, and incompatible changes use a major
release.

`StorageBackend` is the mandatory aggregate. Adding a required supertrait or
trait method, removing or changing a method, changing a carrier or result, or
changing a closed semantic vocabulary is incompatible for adapter authors. It
therefore requires a coordinated minor release before `1.0.0` and a major
release afterward. The project will not hide a required capability behind an
unsupported default. A versioned parallel aggregate is introduced only if a
future migration genuinely requires two application contract generations to
coexist; it is not the routine evolution mechanism.

`cargo-semver-checks` runs against the latest crates.io release for every SDK
crate. Its result supplements the policy above: a change that is behaviorally
breaking still requires the coordinated incompatible release even if a source
API checker cannot detect it.

## Shared task acknowledgements

This unreleased change breaks the `TaskQueueStorage` contract. Ship it with
the next coordinated incompatible SDK minor release. The application
storage handle, PostgreSQL, memory and the external adapter compile fixture
use the two new required operations.

- Return a UTC instant from the same clock used for task finishes in
  `task_review_cutoff`. The application uses it as an exclusive upper bound.
  A result still unpublished at that boundary must receive a finish time at
  or after the cutoff. PostgreSQL orders publication with a transaction-scoped
  advisory lock. Memory samples the clock under the state lock.
- Project `StorageTaskControl::acknowledged_at` on every read. Apply
  `StorageTaskSearch::acknowledged` before counting, seeking or limiting.
  Preserve the nullable timestamp in terminal task history across restores.
- Implement `acknowledge_tasks` for the authorized `StorageTaskReview` values
  obtained through `StorageTask::review_target`. Recheck the ID, captured task
  UUID, detail visibility, submitter, kind and finish time atomically. Return
  `Conflict` for a missing, restricted or changed target. Keep the first acknowledgement, preserve lifecycle timestamps and
  emit no task events.
- Run `verify_task_acknowledgement` with a fresh terminal result. PostgreSQL
  requires migration `2026-12-16-000001_task_acknowledgements`.

## Independent object collections

The unreleased ownership correction changes adapter behavior. The Rust
signatures for `StorageResolvedObject::try_new` and the lifecycle traits
stay the same. Adapters that enforce collection equality must migrate before
adoption. Coordinate this change with the next incompatible SDK minor release.

Validate the object selector and class ID, and independently check that
both collections exist. Preserve the object collection when moving its
class and during import updates, backup validation and restore. Filter
object visibility using its own collection. Class deletion cascades to
every instance. Deleting an object collection removes its objects even
when the defining class survives elsewhere. PostgreSQL and memory exercise
these rules in the shared lifecycle suite. Use
`verify_independent_object_owner` to check the post-transfer state.

## MSRV and Features

The minimum supported Rust version is Rust 1.88 for the entire release train.
Every documented feature combination must build and be usable on that version.
Raising the MSRV requires an incompatible coordinated release and migration
notice during `0.x`; after `1.0.0`, it follows the project's documented major
release policy unless a future policy explicitly establishes an MSRV window.

The SDK has four additive optional features.

- `hubuum-schema-diagnostics/openapi` adds Utoipa schemas for diagnostics.
- `hubuum-domain/openapi` adds Utoipa schema implementations and enables
  `hubuum-schema-diagnostics/openapi`.
- `hubuum-storage-core/openapi` adds task policy and accounting schemas and enables
  `hubuum-domain/openapi`.
- `hubuum-events-core/schema` adds Utoipa schema implementations and enables
  `hubuum-domain/openapi`.

Default behavior must not change when any feature is disabled. Removing or
renaming a feature, making it mandatory, or changing a feature so it removes
an API is incompatible. New additive features are compatible when existing
feature combinations keep their behavior.

## Enum Evolution

Public SDK enums have an explicit closed or extensible policy.

`hubuum-storage-core::StorageCapability` is extensible and carries
`#[non_exhaustive]`. Downstream diagnostics must include a wildcard match arm;
new capability labels are compatible additions.

Every other public SDK enum is a closed semantic vocabulary. Adding, removing,
renaming, or reinterpreting a variant is an incompatible change. The audited
closed set is:

- `hubuum-computed-fields`: `DefinitionError`, `FieldErrorCode`, `Operation`, and
  `ResultType`;
- `hubuum-domain`: `EventDeliveryStatus`, `IdentityReference`, `JsonPatchErrorKind`,
  `JsonSchemaErrorKind`, `MaintenanceState`, `PrincipalKind`,
  `ResourceRevisionError`, and `StorageJsonValidationError`;
- `hubuum-schema-diagnostics`: `SchemaActualValue`, `SchemaDiagnosticInspection`,
  `SchemaDiagnosticOmission`, and `SchemaExpectedValue`;
- `hubuum-events-core`: `Action`, `ActorKind`, `EntityType`,
  `EventCatalogError`, `EventFilterError`, and `EventSinkSecretError`;
- `hubuum-regex`: `ExpressionKind` and `Assertion`;
- `hubuum-query`: `ComputedFieldScope`, `ComputedQueryValueType`,
  `CursorCodecError`, `CursorValue`, `DataType`, `Operator`,
  `QueryError`, `QueryScalarType`, `RelatedClassField`,
  `RelatedFilterTarget`, `RelatedObjectField`, `SearchOperator`,
  `StructuredQueryExpression`, and `StructuredQueryField`;
- `hubuum-task-core`: `IdempotencyKeyError`, `TaskControlError`, and `TaskStopReason`; and
- `hubuum-storage-core`: all public enums except `StorageCapability`, including
  authorization permissions, errors, lifecycle selectors, query dimensions,
  task and restore states, import policies, mutation outcomes, notifications,
  and execution call sites.

Error enums are deliberately closed because their classifications are part of
the portable contract. A new failure category requires adapter and caller
review rather than being silently absorbed by a wildcard. Private adapter
enums and application HTTP enums are outside this SDK policy.

## Deprecation and Removal

A supported item is normally deprecated for at least one coordinated minor
release before removal. Removal occurs only in an incompatible release and the
changelog gives the replacement and migration action. A required aggregate
method is not deprecated until its replacement can express the complete
semantics and the conformance suite covers the migration.

An urgent security or soundness problem may require immediate removal or
restriction. That release must contain an explicit security note, affected
versions, and the safest available migration.

## Release Process

SDK releases are distinct from server `vX.Y.Z` releases. Maintainers:

1. choose one version for all ten packages and update every exact in-graph
   dependency plus `Cargo.lock`;
2. record supported additions, changes, deprecations, and every breaking
   migration in `CHANGELOG.md`;
3. update the crate policy documents, storage contract, method registry,
   semantic evidence, and conformance behavior together;
4. run the Rust API policy, package, rustdoc, SemVer, formatting, lint, and full
   repository suites;
5. publish in dependency order, waiting for crates.io index visibility between
   layers: `hubuum-budget`, `hubuum-schema-diagnostics`, `hubuum-computed-fields`, `hubuum-regex`,
   and `hubuum-task-core` first; `hubuum-domain` and `hubuum-query` second;
   `hubuum-events-core` third; `hubuum-storage-core` fourth; and
   `hubuum-storage-conformance` last; and
6. create an annotated `storage-sdk-vX.Y.Z` tag and release notes only after all
   ten immutable crate versions are visible.

The local publication checks are:

```bash
python3 scripts/check-rust-api-policy.py
python3 tests/python/run.py unit policies.test_rust_api
cargo package --locked \
  --package hubuum-computed-fields \
  --package hubuum-budget \
  --package hubuum-schema-diagnostics \
  --package hubuum-domain \
  --package hubuum-events-core \
  --package hubuum-query \
  --package hubuum-regex \
  --package hubuum-task-core \
  --package hubuum-storage-core \
  --package hubuum-storage-conformance
```

CI builds rustdoc with warnings denied and all features enabled. It runs
`cargo-semver-checks` once a registry baseline exists. Publication itself is a
maintainer-controlled operation because crates.io versions cannot be replaced.

## Adapter Upgrade Process

### Deletion authority foundation: 0.9 to 0.10

Update all ten supported SDK crates together to 0.10.0. The complete operational
family now requires `DeletionControlStorage`. Implement privileged, bounded
capture and atomic exact-predecessor transitions for `DeletionControlState`.
Keep its records outside logical application replacement. Retained decisions
must prevent restored exposure until restriction reapplication is implemented;
the initial adapters conservatively reject replacement whenever intents exist.
See [deletion recovery](deletion_recovery.md) for the independent repository
contract and the remaining activation gates. This is a breaking Rust SDK change;
it does not enable a deletion endpoint or promise permanent-erasure completion.

Adapter authors should upgrade `hubuum-storage-core` and
`hubuum-storage-conformance` to the same exact SDK version, update every direct
SDK dependency to that version, and then:

1. compile the complete `StorageBackend` aggregate;
2. run the unchanged storage conformance suite and the `hubuum-regex` corpus
   through the adapter's native compiler and execution path;
3. run backend-native transaction, consistency, migration, failure, and
   connection-loss tests; and
4. review the SDK changelog for behavior changes that compile-time checks do
   not express.

An adapter version supports exactly the SDK version it declares. Applications
select adapters statically and do not negotiate compatibility at runtime.

### Catalog and relation query checks

The named accessors and the `verify_related_object_limits` conformance
check are additive. Existing trait signatures and cursor framing are unchanged.
Adapters should check the following behavior when upgrading.

- Resolve `QueryOptions::cursor_values` against the effective order, including
  the ascending ID tie-breaker when ID was omitted. Count the visible,
  filtered set before seeking. Both public tokens and typed continuations
  must advance past the same row.
- Read `ids()`, `visibility()` and `max_results()` directly from
  `StorageRelationIdsQuery`. Apply the limit before materializing results.
- Use the named accessors on `StorageBidirectionalRelatedObjectsQuery`.
  Its compatibility tuple omits `capture_limit()`, just as the relation
  ID tuple omits `max_results()`. Enforce the traversal budget before
  deduplication, rank per root, then enforce the combined hydration limit.
  Reject overflow with `InvalidInput` so callers never receive a partial graph.
- Charge the 16 MiB `StorageGraphCapture` before retaining each row, including
  repeated objects. Charge both endpoints for includes and the descendant
  for hydration. Discard the capture on failure. Serialization failures
  report `Internal` and budget exhaustion reports `InvalidInput`.

## Data, Errors, Runtime, and Security

Crate-specific policy documents under `docs/rust_api/` define supported
entrypoints, error and panic behavior, runtime and cancellation expectations,
serialization guarantees, and secret-redaction requirements. The
[storage contract](storage_boundary/contract.md),
[query semantics](storage_boundary/query-semantics.md), and
[testing contract](storage_boundary/testing.md) are normative for adapter
behavior.

## Upgrading from 0.1 to 0.2

Update all seven SDK dependencies together. Relation query constructors now
require `TraversalBudget`; adapters must enforce its depth and generated-work
limits before final sorting and pagination. Implement the claimed import methods
with atomic domain changes and item receipts, and reject an expired or replaced
claim at commit.

The [generated inventory](generated/project_inventory.md) records current package
versions and minimum Rust versions. The server's configuration and deployment
upgrade actions are in the [runtime hardening guide](runtime_hardening.md).

## Upgrading from 0.2 to 0.3

Update all SDK dependencies to exactly 0.3.0 together. Implement every required
method of the new `SchemaEvolutionStorage` capability in the workflow
family. Carry `SchemaReference`, compiled policy proof, authorized collection,
object resource revision, and task lease through the operation boundary. Publish
schema/evidence changes and their audit/outbox records atomically.

The required `get_schema_work_report` method returns a separate complete report
projection; `get_schema_work` remains a bounded cursor checkpoint.
`StorageSchemaWork::record_impact` now returns an optional typed finding. Append
that finding atomically with the batch checkpoint, without loading or rewriting
prior findings. Assemble reports with `StorageSchemaWorkReport::builder`, feeding
findings in object-ID order from the checkpoint's consistent snapshot, and call
`finish` to verify completeness. Preserve findings through cancellation and lease
recovery, and discard them with their work during retention or restore replacement.

Handle the closed `schema_validation` task kind, `class_schema` and
`object_validation` event entities, and optional `StorageImportSchemaActivation`
in class imports. Map the three new logical schema state sections and schema
history section for backup format 6, validate them before restore replacement,
and recreate revalidation work without restoring active leases or impact proofs.

`BackupSnapshotStorage::capture_backup_replay` requires a validated
`StorageBackupBudget` in addition to the history selection. Pass deployment
limits through unchanged and enforce both logical bytes and enumerated-row work
before retaining snapshot rows. `StorageBackupCaptureProgress` supplies checked
accounting and content-free diagnostics. Every selectable adapter must abort on
budget exhaustion with `StorageErrorKind::InputTooLarge`, while preserving a
consistent snapshot and the full restore contract. Do not implement a fallback
that captures an unbounded document and checks its size afterward.
Use `verify_backup_budget_rejected` from `hubuum-storage-conformance` with
fixtures exceeding each limit, and retain native probes proving early database
or iterator termination and bounded retained state.

The materialized `capture_backup_snapshot`, `stage_restore`, `get_restore_job`,
and `apply_restore` methods have been removed. Implement `capture_backup_replay`,
`stage_restore_artifact`, `get_restore_artifact`, and `apply_restore_replay`
directly; these are mandatory and have no materializing fallback. Replace
`StorageRestoreStageCreate`, `StorageRestoreJob`, `StorageRestoreDocument`, and
`StorageRestoreApply` with `StorageRestoreStageArtifact`,
`StorageRestoreArtifactJob`, and `StorageRestoreReplayApply` as appropriate.
Use `StorageRestoreArtifact::from_reader` for exact-byte staging and
`StorageRestoreReplayApply::at_restore_boundary` to prepare baseline history.
Replay I/O failures must abort the same transaction as ordinary write failures.
Provide writable temporary storage through `TMPDIR`; see
[backup spool storage](deployment.md#backup-spool-storage).

Run the portable conformance suite and native transaction, lease, concurrency,
and query-budget tests. The shared implementation scenarios and exact method
inventory are in `docs/storage_boundary/semantic-coverage.toml`; behavioral
requirements and client migration are in [class schema evolution](schema_evolution.md).

Schema work reporting also applies through generic task APIs. Adapters must honor
`StorageTaskListQuery::excluded_kind()` before totals and pagination; task initiator
attribution does not grant access to class-wide counts. Task failure must atomically
persist the schema checkpoint's terminal `failed` status and release its active-work
slot. Schema provenance timestamps use UTC microsecond precision across adapters.

## Cancellation contract migration

The next incompatible SDK release adds five required `TaskExecutionStorage`
operations: `request_task_cancellation`, `admit_task_execution`,
`poll_task_execution`, `acknowledge_task_stop`, and `begin_remote_dispatch`.
Adapters must preserve private-fielded `StorageTaskControl` across projections
and logical backups, pin the original deadline at first admission, and honor
`StorageExecutionScope::with_task_execution` for actual work and cleanup.

Requests persist independently of acknowledgement. Queue withdrawal and terminal
bookkeeping are atomic. Active work keeps its live lease through cleanup, and
all terminal writes arbitrate cancellation against completion under that lease.
Strict imports fence the effect/receipt commit against the stop decision;
remote dispatch persists conservative evidence before attempting HTTP. Export
and backup artifacts are published only with their successful terminal state.
`TaskCancelled` and `TaskDeadlineExceeded` are distinct storage errors and must
not be converted into per-item import failures. Update exhaustive error/action
matches for these variants and `Action::CancelRequested`.

The shared application contract tests exercise every registered adapter. Keep
adapter-native coverage for SQL cancellation, receipt commit races, database
locking, replica recovery and connection cleanup alongside those shared tests.

## Fresh credential approvals

The next server revision requires `TokenStorage::create_credential_approval` and
`get_credential_approval`, plus `StorageRestoreConfirmation` on
`RestoreStorage::start_restore_draining`. Identity write requests may carry a
`StorageCredentialClaim`; task and restore requests carry `StorageCredentialUse`
to preserve the claim with its event attribution. Internal login/bootstrap
issuance remains explicit and does not attach a claim.

Adapters must consume attached claims atomically with the protected write, reject
expired/replayed/mismatched claims with `ReauthenticationRequired`, recheck the
originating unscoped human token, and retain consumed approval metadata. A failed
mutation or event append must roll back consumption. Emit the
`CredentialApproval` entity's `Created` and `Succeeded` events through normal
fanout. Matching idempotent task retrieval performs no new write or consumption.

Restores preserve local approval records outside logical backup state, invalidate
unused approvals, and attach consumed restore approval evidence to completion
provenance. PostgreSQL and memory conformance tests cover single use, concurrency,
rollback, expiry, origin revocation, and request binding. See the
[wire protocol and deployment guide](credential_approvals.md).

## Upgrading from 0.3 to 0.4

Update all ten SDK dependencies to exactly 0.4.0 together. Subscription
requests, projections and lookups now carry `EventSubscriptionScope`, which
preserves either a collection ID or system scope. Use `scope().collection_id()`
when an optional collection is required. `TaskKind` is shared through
`hubuum-domain`; subscription filters add `task_kinds`.

Regex queries use the bounded portable language in `hubuum-regex`. Implement
its `Compiler` trait and support every accepted normalized expression through
native execution. `ParsedQueryParam` constructors now return validated regex
operands; `from_parts` is fallible and fields are private. Replace struct
literals with constructors and field access with accessors. Use `with_field`
for aliases and related-field remapping that preserves the operand format.
Consume `regex_pattern()` instead of interpreting the raw value in a native
dialect. Revalidate saved patterns against the
[portable contract](querying.md#regular-expressions).

Implement `load_event_notification`, `enqueue_event_notification_test` and
`finish_event_delivery` on complete adapters. Preserve test purpose and deferral
reason, validate event scope and sink identity before preview/test, and audit
actual test requests. Atomically fence sink admission by the current unexpired
claim. Persist per-sink spacing and provider cooldown across workers. Deferrals
must leave attempts unchanged, clear claims, and honor their next attempt time;
permanent errors terminate delivery. Claim batches must allow other sinks to
make progress. Logical backups preserve delivery policy, system subscriptions
and terminal test deliveries; transient admission state resets on restore.

The built-in PostgreSQL and memory backends share application contract tests in
`src/tests/storage_contract/webhook_notifications.rs`; retain adapter-specific
locking and lease-loss tests when implementing these guarantees.

## Upgrading from 0.4 to 0.5

Update all ten SDK dependencies to exactly `0.5.0` together. This is a breaking
Rust source release; HTTP resource representations and database schemas retain
their existing formats.

Class-relation creation and import inputs now carry `TemplateAlias` and
`ObjectRelationLimit` from `hubuum-domain`. Construct aliases with
`TemplateAlias::new` at input boundaries, or `from_canonical` when reading
persisted canonical values. Construct limits with `ObjectRelationLimit::new`.
Keep these values typed through command preparation and persistence. Use
`StorageClassRelation::with_relation_details` to retain existing proofs;
raw database rows may use the fallible `try_with_*` constructors.
`StorageClassRelation::into_parts` now returns `StorageClassRelationParts` with
named accessors instead of a positional tuple.

`SessionPolicy::deadlines` returns `SessionDeadlines`, which guarantees
`issued < access <= refresh <= absolute`. `StorageSessionIssued::new` takes
this value after its three identifiers. Use `SessionLifetimes::try_new` and
`deadlines` for rotation with persisted policy and the fixed family deadline.
Retain the adapter's transaction, replay detection, and concurrency fencing.

Restore upload validation uses `StorageBackupReplayBuilder::finish_for_restore`
to obtain a validated replay. The older materialized validation constructors and
normalization helpers are removed; apply destination schema limits to the replay. Shared resource checks and legacy normalization
now live in storage-core; application artifact metadata and manifest checks
remain the caller's responsibility. Adapters still enforce cross-row and
transactional restore invariants.

## Upgrading from 0.5 to 0.6

Update all ten SDK dependencies to exactly `0.6.0` together. This is a breaking
supported Rust crate change: the closed task-kind vocabulary adds
`SchemaProfiling`, and `TaskMetadataDetails` and `StorageTaskCompletionPayload`
add matching variants. `StorageSchemaProfileArtifact` carries a bounded report
and expiry timestamp.

Implement both new `TaskExecutionStorage` methods: `get_schema_profile_output`
and `purge_expired_schema_profile_outputs`. Publish the artifact atomically with
successful task completion under the existing lease and cancellation fence.
Retain output expiry metadata after cleanup, and include profiling in task
capacity, discovery, cancellation, recovery, and output-state filtering. Profiling
reports are transient and need not enter backup snapshots; restore must clear
local reports. Run the complete adapter conformance and task-control suites.

The PostgreSQL adapter requires migration
`2026-10-25-000002_schema_profiling`. Drain old workers before submitting the new
task kind. The server uses `json-schema-profiler` 0.0.2; the SDK does not depend
on it and retains its Rust 1.88 minimum version.

## Upgrading from 0.6 to 0.7

Upgrade all ten SDK crates together. `QueryStorage` now requires
`LogicalIdentityStorage`; every selectable adapter must implement the complete
contract. Resolve `StorageIdentityTarget` to `StorageIdentityEvidence` inside a
consistent backend view, preserving typed resource, principal, task and version
identities across projections and backup replay. Assign new identities at writes,
keep historical versions immutable on interval closure, and capture reference
identities before integer IDs can be reused. Return `NotFound` for absent targets.

`HistoryStorage::resolve_history_principal_names` now accepts
`Vec<PrincipalIdentity>` and returns names keyed by that identity. Preserve the
identity evidence in history and task-event projections. Resolve actor and
initiator names only from captured, known UUIDs. Unresolved legacy attribution
must remain unnamed even if a current principal has the same integer ID.

`StorageRestoreReplayApply::at_restore_boundary` takes a
`StorageRestoreIdentityContext` obtained from the confirmed artifact job. It
prepares a `StorageIdentityReplay` before entering the adapter's fenced restore
transaction. Preserve that proof until replay. Format 11 requires identity
metadata; formats 6–10 undergo a quarantined upgrade with a stable per-stage
cohort. Restore existing identities, mint fresh versions only for synthesized
history baselines, and keep retained control-plane requester evidence across
application replacement. The context does not replace the adapter's transaction,
maintenance ownership, or execution fences.

Use `verify_collection_version_identity` with an isolated collection, its read
capabilities and mutation capability. `BackupRestoreFixture::restore` now returns
the confirmed `StorageRestoreIdentityContext`, allowing conformance checks to
verify synthesized baseline identities against the actual restore stage. See the full
[identity coverage and acceptance matrix](logical_identity.md) for retained
relationships, schema dependencies, task outcomes, migration and restore tests.

## Upgrading from 0.7 to 0.8

This is a breaking coordinated SDK release. Advance all ten SDK dependencies
and implement the required `TaskCapacityStorage` capability in every complete
adapter. Policy initialization is atomic and first-writer-wins; later startup
configuration cannot replace a committed revision. Explicit policy updates use
`TaskPolicyRevision` as a compare-and-replace token.

`StorageTaskCreateRequestBuilder::try_build()` no longer accepts a caller-chosen
active-task limit. Remove that argument and initialize the shared
`TaskAdmissionPolicy` instead. Enforce outstanding work, execution occupancy and
resident bytes transactionally against the committed policy. Keep cumulative
work owned by immutable task identities outside logical application restore.
Follow the [task accounting contract](task_admission.md) for restoration,
internal repair admission and administrative diagnostics.

Preserve `StorageError::task_capacity_rejection()` when translating adapter
errors. `into_parts()` now returns the optional structured capacity reason as
its fourth element; update error destructuring and preserve that reason across
adapter boundaries. Only application code translates the bounded rejection
into HTTP.

## Upgrading from 0.8 to 0.9

Update all ten SDK dependencies together. `StorageBackend` now requires
`artifacts::TaskArtifactStore`: implement immutable staged chunks, independent
read-back verification, task-incarnation ownership, atomic reference publication,
resident-byte admission, and idempotent cleanup. The memory and PostgreSQL
adapters implement the complete contract. The standalone `ArtifactStore` trait
remains usable without task execution or an archive provider.
Local producers must stop within `LOCAL_SPOOL_CLEANUP_GRACE` after ownership
loss. Keep their reservation through that interval after fencing an abandoned
attempt; a cleanup call returning zero can still have deferred physical work.

Task artifact stores can report an idle cleanup pass explicitly through
`TaskArtifactStore::cleanup_batch`. Report `Progress` when discarding an empty
attempt or starting a spool grace period. Existing adapters keep their block
count API and are polled on the next worker tick until they implement idle
detection.

Export and backup completion can carry `VerifiedArtifact` rather than complete
values. Preserve the proof through the completion transaction and fence the
claim, cancellation, output retention and attempt state before publishing it.
`StorageBackupOutput::document()` is optional; use its artifact reference for new
outputs. Continue supporting the inline variants for retained legacy outputs.

Backups use format 12 and include `history.export_artifacts` as bounded manifest
and block frames. Restore these into fresh physical identities, independently
verify destination bytes, and remap output references. Retain prior cleanup
obligations and shared capacity policy across restore. Format 11 identities remain
native; formats 6–10 still require the quarantined legacy identity upgrade.

## Upgrading from 0.10 to 0.11

This is a breaking coordinated SDK release. Upgrade all ten SDK dependencies
and handle `MaintenanceState::RecoveryQuarantine` in exhaustive matches. It
restricts exposure independently of restore draining; restore status endpoints
must not bypass this restriction. Return this state from maintenance and readiness
checks while any deletion intent remains, including completed intents. Block
new task/event claims and retention work under the same restriction.

`DeletionControlStorage::read_deletion_control()` provides minimal authority
without physical backup coordinates. Its default implementation uses capture;
adapters with privileged capture must override it with a read-only runtime
capability. `DeletionControlState::recover_from()` constructs an exact-predecessor
transition that preserves newer local decisions and rejects conflicting histories.
Adapters must accept validated recovery transitions that advance several revisions
under the same exact-predecessor transaction, rather than requiring an increment
of exactly one.
Only trusted services holding authenticated latest evidence may use it for recovery.
See the [recovery procedure](deletion_recovery.md) for the offline boundary.

## Upgrading from 0.11 to 0.12

This is a breaking coordinated SDK release. Upgrade all ten SDK crates and
implement the four new `DeletionControlStorage` operations: `register_runtime`,
`unregister_runtime`, `prepare_hot_object_history_deletion`, and
`cleanup_hot_object_history`.

Runtime registration is atomic against deletion authority and bounded to 1,024
owners. Return the non-cloneable `RuntimeRegistration` capability only after
commit; remove a registration only with its matching ownership token. Dropping a
token, heartbeat age, process failure, and logical restore must not remove a
registration. Keep ownership tokens out of logs and public reports.

Prepare and cleanup lock authority before other rows, compare the exact expected
state, and require every protected registration to be absent in that same
transaction. A racing startup must either register first and block cleanup or
observe the retained intent and refuse startup. Preserve registrations outside
application replacement independently of ordinary restore coordinator heartbeats.

The managed-copy request names one resource/version UUID pair and one explicitly
bound hot object-history copy. Reject open, unresolved, mismatched or ambiguous
history. Delete the exact copy and record its outcome atomically. A retained
`Removed` outcome still requires checking physical presence on retry: an older
application restore can reintroduce that row. Never authorize cleanup from reused
integers or infer a binding for an existing opaque obligation.

Pin history retention authority through the transaction that admits, removes,
or reapplies a closed object-history copy. Check its deployment, collection, and
class holds against the row's captured scope at storage time. A matching hold
or unresolved ownership needed to evaluate an active hold must leave the row
and deletion receipts intact and return a conflict.

`DeletionCheckpointIdentity` validates a content address; it is not evidence of
independent publication or durability. Only the trusted administrator service
holding the authenticated repository session may invoke managed cleanup. Final
completion requires independent publication and readback covering the adapter's
receipt. Keep application exposure quarantined afterward.

Control format 2 adds explicit copy bindings and receipts. Continue decoding and
encoding format 1 byte-for-byte: checkpoint authentication depends on its original
canonical representation. Unknown legacy copies remain unexecutable and retain
their original outcomes. See [managed cleanup](deletion_recovery.md#offline-managed-copy-cleanup).

## Upgrading from 0.12 to 0.13

Upgrade all ten SDK crates together. Every complete adapter now implements
application-incarnation fencing, runtime-owner binding, exact drain
acknowledgements, transactional decision reapplication, and exposure release.
`ExecutionStorage` exposes the current scope and synchronous scope execution for
streaming response polling; nested scopes preserve the outer application permit.
`StorageTaskLease` carries the captured application fence. Adapters persist and
verify the task claim's original fence before productive transitions, even when
another caller supplies a freshly admitted execution scope.

Logical replacement preserves authority and runtime registrations, rotates the
application incarnation, and quarantines retained obligations until independently
protected reapplication completes. A checkpoint's optional reapplication receipt
never imports local release permission. An explicitly unbound adapter remains
available for privileged administration and focused tests; production composition
binds every capability port and provider to its registered owner and rejects
missing, different-owner, stale, or revoked permits.

See [deletion recovery](deletion_recovery.md) for the coordinated offline upgrade,
process-isolation contract, checkpoint ordering, and conservative failure states.

## Upgrading from 0.13 to 0.14

Upgrade all ten SDK crates together to `0.14.0` for the required protected audit
contract and expanded lifecycle event vocabulary.

`DeletionControlStorage::observe_deletion_checkpoint` commits an independently
verified checkpoint observation, its required canonical event and minimum protected
evidence atomically. Use the adapter's recording clock. Audited intent and copy
removal capabilities must preserve original event UUIDs, exact membership and
recording times; failure to persist required audit rolls back their state changes.
Format 3 retains this minimum evidence without erased payloads. Ordinary event
expiry must not remove it. Lifecycle audit is initially system-only and cannot
enter notification subscription, preview or delivery paths.

Completion evidence may advance an already recorded physical reapplication receipt
only through `ApplicationControlState::with_completed_audit`, which rejects changed
decisions, bindings or copy outcomes. Protect the updated receipt and audit facts
before release; do not redo physical cleanup or infer a new drain acknowledgement
from an audit-only revision. Missing required completion audit blocks exposure.

## Upgrading from 0.14 to 0.15

Update all ten exact-version SDK dependencies to `=0.15.0` together.
`TaskExecutionStorage::claim_next_task` now accepts `StorageTaskClaimRequest`,
which carries a stable per-slot `TaskWorkerId`, supported `TaskWorkerKinds`,
and the validated lease duration. Generate the identity once per worker loop,
not once per poll. Preserve the complete policy's required `scheduling` field
and provide `TaskSchedulingSnapshot` when constructing capacity diagnostics.

Adapters must persist weighted rotation, principal service history and promotion
spacing atomically with claims, maintain worker availability with backend time,
and fence/reset worker leases during restore while preserving service history.
Execution caps and small-pool reservation fallback are part of the complete
contract; see [shared scheduling](task_scheduling.md). Rerun conformance and
production-adapter transaction/concurrency tests before deployment.

## Upgrading from 0.15 to 0.16

Upgrade all ten SDK crates together to 0.16.0. This is a breaking adapter change.
Implement the complete `TaskRetentionStorage` contract, protected submission
lookup and activation, and the typed `StorageTaskSubmissionOutcome` creation
result. Preserve stable principal/task identities, original request fingerprints,
terminal-anchored windows and exact admission tickets across adapter boundaries.

Preserve `StorageErrorKind::IdempotencyConflict` across adapter error conversion
for changed protected request fingerprints and task kinds. The application maps
it to HTTP 409 with a bounded reason; do not collapse it into a generic conflict
whose meaning a consumer would have to recover from prose.

`TaskRetentionPolicyChange` compares a `TaskRetentionPolicyRevision`, independently
of the task-control revision. Under the adapter's control lock, reject a competing
policy revision and apply the replacement to the latest authority state, preserving
concurrent receipt changes. Receipt settlement alone must not invalidate the edit.

Receipt retirement uses `ReceiptExpirySelection::MAX_RECEIPTS` (1,000 bounded
metadata references), independently of the 64-task physical purge manifest.
Both the selector and `ReceiptExpiryBatch` enforce this limit. Preserve exact
terminal-anchor protection and the published expiry floor for the whole batch.

Construct `TaskHoldChange` from the captured `TaskControlState` and desired hold.
It retains the prior decision for that hold ID, not a global task revision.
Compare that exact record under the control lock before applying to fresh state;
receipt activity and other holds cannot invalidate it. Conflicting decisions for
the same hold still fail, and release still advances the protected purge fence.
Generic `commit_task_control` must reject hold changes in every adapter.

Export and backup artifact `into_parts` now accepts an adapter-owned readiness
clock and returns a fallible result. `StorageOutputAvailability` preserves either
an existing fixed deadline or a validated post-ready lifetime. Resolve it inside
atomic completion and update physical artifact ownership to the same resulting
deadline. Restore keeps its recorded deadline and must not start a new lifetime.

Checkpoint capture now combines independent deletion and task authority through
`ControlCheckpointCapture`. Exposure release takes `ApplicationExposureProof`;
protected task authority requires an exact current-incarnation task reapplication
proof. Retain historical reconciliation proofs during ordinary task revision
changes, but require exact current revisions at exposure-release CAS.

Implement both task-detail and expired-output purge scopes, aggregate row/byte
budgets, child-write fencing, output/hold/dependency blockers, terminal expiry
protection and recovery of retained decisions. Preserve audit provenance after
parent deletion and grandfather legacy detail-retention anchors. No empty or
unsupported fallback satisfies these required methods. Run the shared protected
admission verifier and adapter-native transaction, locking, migration, recovery
and bounded-purge tests. See [task retention](task_retention.md) for operational
activation and client-visible retry behavior.

Published task-owned artifact chunks, manifests and reservations are part of the
bounded purge contract. Their verification proof fences ordinary physical
cleanup, including while already marked deleting. Abandoned unpublished staging
retains lease-fenced cleanup with current holds pinned, preserving retry capacity.
Recheck holds and immutable task ownership even when its catalog row is
absent, preserve producer grace, and acknowledge completion only after all
physical obligations in the selected scope have been retired.

## Upgrading from 0.16 to 0.17

Advance all ten SDK dependencies together. Every complete adapter implements
`TaskExecutionStorage::wait_task` and `resume_task`; there is no unsupported
default. Handle the new closed variants `StorageTaskStatus::Waiting`,
`StorageTaskCancellationChange::CancelledWaiting`, and `Action::Waiting`.
`StorageTaskResumeOutcome` distinguishes newly queued work, stopped work, and an
unchanged notification. Nonterminal operational counts now include a fourth
`waiting` argument after `running` in `StorageOperationalTaskActiveCounts::try_new`.

Carry `StorageTaskCheckpoint` intact through task projections and claims. Its
validated format/version/object representation is bounded to 64 KiB. Persist a
fresh opaque `StorageTaskWaitToken` atomically with the checkpoint and removal
of the execution lease. Accept waiting only for uncommitted export/backup work
with a pinned deadline. Preserve request bytes, original deadline, start time,
progress, outstanding admission, and cumulative charges. Account for checkpoint
bytes as resident input and charge them with the request on a subsequent claim.

Compare a resume token atomically with the current waiting task. The winner
queues the same logical task and consumes the token; ordinary queue claiming
grants the next execution lease. Missing, stale, or repeated notifications
return `Unchanged` without mutation or an event. Settle stop/deadline evidence
before maintenance blocks an otherwise valid resume. Cancellation, principal
disablement, and bounded deadline recovery must finalize waiting work without
an execution lease, clear the checkpoint, and release its resident bytes.

Waiting is nonterminal but not active execution. It must not be treated as an
expired execution lease. Retain waiting tasks during ordinary draining; logical
backups still export terminal tasks only, so restore must not recreate a wait
token or allow it to target a reused integer ID. Preserve earlier cumulative
charges through restore reconciliation as required by 0.8.

This release provides a dormant foundation. Current built-in producers do not
enter waiting, and existing executors reject checkpointed work before ordinary
execution. Provider obligations, bounded polling, shared physical retrieval
accounting, and activation remain subsequent work under #516. See the complete
[waiting and downgrade contract](task_admission.md#durable-waiting-foundation)
and run `hubuum_storage_conformance::verify_task_wait_resume` against isolated,
admitted export and backup fixtures for each adapter. The shared `task_waiting`
scenarios add cancellation, deadlines, concurrency, private projections, and
capacity evidence; backend-native tests retain transactional accounting and
rollback coverage.

## History lifecycle policy capability (unreleased)

SDK 0.20 adapters implement `HistoryArchiveStorage::reserve_history_archive_retrieval`.
Commit the physical attempt, its byte reservation and the consumer attachment
atomically under the original capture and execution fence. Only the first caller
receives dispatch authority. Repeating a committed call returns the retained ID.
A changed ticket for the same version or a changed binding at the same capture
ordinal must fail. Preserve the physical obligation across task removal and
logical application replacement. The PostgreSQL migration keeps these records
in the protected control schema. Apply migrations and reconcile runtime grants
before deploying matching workers.

`HistoryArchiveStorage::withdraw_history_archive_retrieval` detaches all block
subscriptions for the principal's capture. Fence later attachments to that
capture, including a late worker admission after withdrawal. Retrying withdrawal
succeeds. Reclaiming an expired capture also releases its consumer slots.
Preserve each physical attempt and its byte charge even after the last consumer
leaves. A later eligible capture can join the outstanding attempt.

`HistoryArchiveStorage::claim_history_archive_retrieval_poll` leases one due
physical attempt for the supplied immutable destination to a currently admitted
archive worker, including after the
submitting session or the last consumer has gone. Order by due time and attempt
UUID, skip leased work, and check the current application and deletion fence.
Each claim has a fresh private nonce, a two-minute lease and a lifetime budget
of 672 claims per attempt. An abandoned lease consumes one claim.

`HistoryArchiveStorage::record_history_archive_retrieval_observation` rechecks
the same worker, fence, nonce, unexpired lease and complete stored binding.
Persist the adapter's observation time and the provider's actual temporary-copy
deadline. Schedule the next check at that deadline for readable temporary copies,
or fifteen minutes after an archived, restoring or unavailable response. A
directly readable, missing or corrupt block ends polling. Exhausting the poll
budget retains the physical obligation for reconciliation. Every consumer read
still requires its own authorization and manifest verification.

Implement `confirm_history_archive_dispatch` with the original producer,
application fence and complete block binding. Fence earlier polls once on
confirmation. Require a later positive version observation and zero attached
consumers before releasing charged attempts and bytes. Count released work
cumulatively. Preserve a confirmed temporary deadline through rearchival so
an attached reader can still distinguish an expired copy.

Use `HistoryArchiveStorage::lookup_history_archive_submission` before planning a
fresh query. Select the current receipt namespace under the execution fence.
With receipt protection disabled, compare the submitting principal, key and
original query digest. With protection enabled, validate the signing key and use
the protected receipt. The candidate UUID allows the service to check the
original task and collection permissions before acknowledging a replay or
reporting a changed request.

Implement `HistoryArchiveStorage::review_history_archive_task` using the same
bounded source selection as admission. Return the historical collection ID,
version and name without loading its description, allocating a pin or reserving
task capacity. Construct the review with the original archive execution permit.
In `HistoryArchiveStorage::admit_history_archive_task`, call
`HistoryArchiveTaskAdmission::into_parts(permit)` before resolving the key.
Fresh capture compares the authorized version and attributes to the row selected
inside the admission transaction. Roll back on a mismatch.
Hash the original collection and point with `canonical_json_sha256` before
admission. The admission constructor verifies the digest against the submitted
payload. Receipt backfill recovers the typed query from an intact, matching
payload. Missing, altered or unsupported payloads remain unverifiable.
Resolve the keyed task submission before preparing a fresh capture. Compare
the task's recorded submitter and collection UUIDs to the capture request,
then store the source pin under the same task UUID in the same transaction.
Ordinary task creation must reject this kind. A duplicate returns the original
receipt or task even if the catalog generation has since advanced. A staging
capacity rejection rolls back the new task, receipt and key. Commit bounded
reclamation of up to 16 expired, unclaimed captures so retries can make
progress. Preserve shared physical retrieval reservations.

**Breaking for storage adapter implementations.** Handle
`HistoryArchiveRetrievalAccess::PrepareTask` after the service checks current
and captured authority. Require the original active task lease. When its source
can be prepared, commit the collection-scoped preparation event with a marker
that survives event retention until the capture expires. Preserve the marker on
retry and return waiting or unavailable observations without advancing the phase.

The optional retrieval plan covers every block of one immutable publication.
For a new task, bind the plan to the saved capture and reserve its blocks in
the task admission transaction. Roll back the task, key, pin and new
reservations together if any block conflicts or exceeds capacity. Return the
task outcome and only newly created physical dispatch grants in
`HistoryArchiveTaskOutcome`. A second subscriber can join existing attempts.
A replay of the same task returns zero grants.

`HistoryArchiveStorage::history_archive_task_result` looks up a published result
by stable task and submitting principal under a registered archive reader.
Check the physical owner, the task's stable target and principal, visibility,
deletion state and the publication expiry before returning the protected
reference and its retained review scope. The download service reproduces the
historical permissions and rechecks the binding after byte verification.

`HistoryArchiveStorage::resume_history_archive_retrieval` accepts a capture UUID
and the original principal under a newly admitted reader. Require an active
subscription, a retained withdrawal, or a live task binding. All three require
the original application and history fences and an available source. For a task
pin, match the stable task UUID, task row ID, submitting principal and collection.
Recheck receipt activation, task and output visibility, and cancellation inside
the same storage operation before returning the capture. Use
`HistoryArchiveRetrievalSnapshot::from_task` with the task collection. The
capture may lack a historical row for a complete empty or unavailable selection.
An unenrolled task enters `Preparing` and can attempt the pinned source directly.
The service rechecks task access plus the submitting and current token scopes.
Only verified reads can deliver results.

Aggregate the consumer's attached blocks and preserve
the earliest temporary deadline. The owner can inspect a withdrawn subscription
until the capture is reclaimed. Foreign captures return the same absent outcome
as unknown IDs. Serialize the `Withdraw` access mode with reads and enrollment.
Return `Withdrawn` on success and on an authorized retry. Retain shared physical
work and release only this capture's consumer slots. Reserve each resumed read
against the original 64-MiB cumulative budget. A stored readiness observation grants no access to a payload. The
application checks current and historical authorization and verifies the pinned
segment before returning a row.

`HistoryLifecycleStorage` is a required operational capability. Complete adapters
must implement `admit_history_archive_execution`, `admit_history_publication`, `settle_history_publication`,
`admit_history_producer`, `settle_history_producer`, `register_history_runtime`,
`capture_history_lifecycle`, `scan_history_lifecycle`,
`commit_history_lifecycle` and `recover_history_lifecycle`. Capture returns the
adapter clock with application incarnation and history/deletion revision fences.
Scanning covers all nine history families using captured UUID ownership and
original closure/deletion/schema-event anchors, without reading payloads. Missing
captured identity or ownership remains unresolved; never infer it from a current
integer owner. Enforce the 1000-row/1-MiB source limits and explicit bounded
coverage, including when a limit happens to coincide with the final row.

Commit compares the exact predecessor and fences, preserves immutable policy and
hold prefixes, validates retained preview identity/principal/proposal/deadline,
and appends required canonical audit in the same transaction. Keep space for a
terminal transition of every created hold. Recovery only adds compatible retained
authority while quarantined, clears transient previews, and replays original audit
identities and clocks. Logical restore preserves control authority and rotates
the application incarnation. Composite checkpoint capture must include history
authority in the same consistent snapshot as deletion and task authority.

Use `HistoryLifecycleControl::apply` before committing a policy. For supplied
reviews, this checks the issuer, proposal and lifetime before revision
conflicts. Even after a successful policy update, an unknown or other
principal's reference yields `InaccessiblePreview`. Consumers that previously
handled only `StalePreview` on replay should handle the [specific review
outcomes](lifecycle_task_policy_contract.md#server-issued-review-and-application).
No Rust signature or persisted format changed for this correction.

Earlier 0.20 development adapters must also implement the
[hot expiry run audit](history_retention.md#tracing-a-hot-expiry-run).
Use `HistoryExpiryRunTransition::applies_to` before loading original identity
evidence, then `event` with the authoritative transition time. Pass the newly
queued or claimed task for admission or start. For settlement pass the locked
task with its original payload and checkpoint before redaction. Commit any
returned event in the same transaction as the task mutation. Roll back the
whole transition on a conflict or append failure, including a batch of lease
recoveries. Upgrade writers together. No backfill or schema change is needed.

This required capability is an incompatible SDK change. Advance all ten exact
SDK dependencies together to 0.20. Existing
adapters must implement the complete contract before upgrading. Physical expiry
and its runtime safety boundary remain separate activation gates; see
[history retention](history_retention.md).

History-aware producer registration declares `OnlineV1`; existing registration
remains `Legacy`. Implement ownership/isolation/capacity/exposure checks and
serialize registration with online intent admission. Admission refuses a mixed
fleet, and retained expiry refuses subsequent legacy startup. A registration or
API-owner row is not a shutdown proof; retain uncertain registrations until
positive producer stop/isolation. Upgrade every API/backup/publication producer
before enabling expiry, and roll forward after retained expiry is published.
Production must not advertise the new protocol until all read/publication fences
are implemented. These are incompatible SDK and deployment requirements.

An admitted expiry batch may reuse its original independently authenticated
membership proof while removing exact copies. Each native transaction still
checks current policy, holds, dependencies, application and lease ownership.
The adapter's last-copy result calls `request_receipt_protection()` to request
fresh protection, avoiding a service-side task-progress read for every copy.
This transient request is not serialized into the checkpoint and never proves
completion: completion must independently protect and validate every retained
receipt. Fresh or restarted execution always protects the retained batch on entry,
so loss of the transient request cannot bypass protection.
The service keeps the adapter's admitted checkpoint across successful removal
steps and does not repeat selection or publish a checkpoint for each copy.
Repository contention may wait only under the original execution context; lock
acquisition still authenticates read-back and authentication failures remain
terminal. Durable waiting remains available when protected progress cannot proceed.

Retained receipt vectors remain canonically ordered by resource and version UUID.
Use ordered lookups for original receipts and `pending_member()` to select the
next unreceipted copy in the original manifest traversal order. Manifest member
order itself is not UUID order. Decoding, recovery coverage and audit deltas must
still reject foreign, duplicate, reordered or contradictory original receipts.

Journal serialization borrows retained facts and preserves the existing JSON
array encoding. An outcome or cancellation update carries forward the private
journal's validated order and unique membership only after proving exact
manifest equality and monotonic receipt coverage. It still checks the complete
encoded byte bound and completion reserve. Raw decoding and new admission must
validate all identities and membership; an update cannot retarget or erase them.

Native outcome validation may compare the complete returned control document
against the canonical encoding of already validated expected control. Do not
reduce that comparison to a revision or receipt count. Adapters may decode
encoded database JSON directly into validated control and serialize validated
predecessors once, without constructing an intermediate untyped JSON tree.
A physical replay with a
verified first receipt must leave the complete control document unchanged and
emit no new removal audit; the exact native deletion and all eligibility checks
still run in the same transaction. The recovery service may retain the original
independent proof across these unchanged replay outcomes without recapturing the
composite checkpoint per copy. New first receipts still require fresh capture
and independent publication before the next copy; final exposure release still
checks complete protected authority and remaining excluded copies.

Finite `task_output` control scopes retain their original full history epoch
and an adapter-captured `HistoryReadRevision`. The read revision counts policy,
hold, intent and cancellation decisions, excluding physical-removal receipts
under an already installed exclusion. Only an owner with no assigned producer
may remain productive across receipt-only progress, with unchanged application,
read revision, publication generation and original scope bindings. Preserve the
exact registered owner and full epoch; never refresh an inherited context or its
task deadline. Owners constructed without the read proof remain strictly fenced
by the full revision. Response, backup, export and archive owners, and any owner
that has ever assigned a producer, also keep full-revision fencing. A control
owner whose full epoch changed cannot subsequently admit a producer. Native
adapters must retain and compare the captured proof atomically, rather than
recompute and substitute a current epoch for the original owner. Deploy matching
adapters during the [Project 3 offline upgrade](deployment.md#project-3-workload-lifecycle).

### Unreleased producer slot contract

Admit the single-assignment producer slot before issuing external work. Its
private context inherits the original publication epoch. A dropped, failed or
timed-out completion retains both the child charge and parent obligation.
`settle_history_producer` accepts only the exact positive completion capability;
retrying it cannot decrement twice. Parent retirement requires a settled child.
A retired child tombstone prevents reuse until parent retirement ends its retry
lifetime. Neither settlement operation reacquires an API owner or current epoch.

The `archive_read` publication class permits a registered Legacy reader only
under the original pre-expiry snapshot; OnlineV1 readers retain their original
publication and producer scopes. Registration alone does not qualify all
production I/O and transport publication. The 256 global/64 per-runtime publication limits and one
child per publication bound metadata cardinality; H4, aggregate bytes, task/FD
limits, retained-orphan accounting and liveness remain separate evidence gates.

Complete adapters implement `checkpoint_verified_history_archive` after the
producer has read back its sealed output. Atomically check original ownership,
pinned capture, deadline, and current catalog generation. Persist the first
manifest digest and accept an identical retry under the same checks. Load
this optional digest alongside the immutable destination in isolated recovery.
Pass the target version’s `HistoryArchiveCopyHistory` to
`HistoryArchiveCleanupClaim::from_retained` while holding the original recovery
gate. Read it again at settlement. Any observed reference to the claimed physical
identity blocks discard, including a reference with a different manifest digest.
PostgreSQL uses a fresh statement snapshot after the resource lock. A runtime
configured for repeatable read or serializable isolation rejects this write.
Apply the migration and reconcile runtime function grants before deployment.
Reconcile all checkpointed claims before rolling back the migration.

Implement `handoff_history_archive` to append a single verified descriptor and
stamp the original claim with the resulting generation atomically. Require the
same live owner, original capture and exact primary row on each call. A warm
movement producer must still hold the original task lease on re-entry, including
before it reopens a claimed capture. Check cancellation and the original
deadline again under the catalog lock even for an identical retry. After a
lost response, the recorded generation and member must both match. Preserve
the primary row, capture pin and producer reservation. Exclude committed
handoffs from interrupted-publication cleanup.

The in-memory adapter now enforces the existing lease requirement on replay,
matching PostgreSQL. The filesystem worker can resume from the committed task
checkpoint under a new lease. A stopped producer must leave an unsettled claim
for isolated recovery. This lease check uses the existing SDK signatures.

Implement `complete_history_archive_handoff` for a live producer. Its evidence
binds the joined producer to the driver’s full readback of the original
published file. The live claim includes the filesystem issuer’s commitment to a
publication-specific response. Verify its SHA-256 digest against that commitment
at the settlement boundary before releasing any owner. Existing claims without
this field remain eligible for offline reconciliation. Under the original
authority, verify the committed generation
and its exact member in the locked current catalog. Atomically store the
completion receipt, release parent and child, unpin the capture and release
the reservation. A retry may confirm a completed receipt with the same
ownership and intent after the transient owners have gone.

Complete adapters must implement `load_history_archive_handoff` and
`settle_history_archive_handoff`. Keep a durable handoff record after offline
reconciliation. Read and settle under the original process isolation and the
current quarantined application fence. Accept the issuer's published readback
for the exact intended identity, verified digest and current catalog member.
Store the original publication and capture attribution, commitments and catalog
generation when releasing the transient reservation. A lost response replays
the original record. Preserve the primary version and the published archive.

The archive execution admission returns a coupled affine parent/producer owner
and private, non-serializable execution permit only after both slots commit.
Adapters must preserve original effective application, API, task/deadline, budget,
provenance and revision bindings. The restrictive storage-callback marker is
sticky across scope layering and captured child tasks; async inheritance happens
when work starts polling. Archive admission/entry and history settlement must
reject a callback descendant before acquiring another connection or state lock.
This contract does not establish production transport integration or authorize
physical expiry before its separate proof gates pass.

The PostgreSQL adapter requires migration
`2026-11-06-000001_runtime_settings`, which imports the existing query-observation
override as an audited revision. Upgrade all API and worker replicas together
before accepting runtime-setting changes. Run the shared runtime-settings and
restore conformance tests, plus adapter-native atomicity, stale-revision, audit,
and notification coverage. The SDK retains its Rust 1.88 minimum version.

### Retired archive reads across control recovery

**Breaking behavior for Project 3 adapters using earlier 0.20 builds.**
A new runtime may read an already retired version after signed control
recovery on the same application data. It must still reject the original
reader and any authorization from a replaced dataset. The application calls
the same capture and task review operations. The PostgreSQL and memory
adapters now use the additive
`HistoryArchiveSourceReceipt::bind_dataset` method before observation.
An unbound receipt remains restricted to its original application incarnation.

Generate a protected nonzero dataset UUID when creating the application
data. Preserve it during control recovery. Rotate it in the transaction
that replaces application data, even if a logical backup contains the same
collection and version identities. Record that UUID with each immutable
removal, independently of its original execution identity. Preserve both
during subsequent recovery. Never assign it to older removals by inference.

In one protected read, check the original handoff incarnation against the
removal, join the removal's dataset to the active dataset, and validate the
current execution permit. Pass both dataset UUIDs and that permit to
`bind_dataset`. The read projection includes `original_image` from the
original handoff. The new reader still needs current and historical
authorization and an exact descriptor match. A missing or mismatched
binding cannot provide complete coverage. Recreate earlier disposable
project databases as described in the [upgrade guide](deployment.md#project-3-workload-lifecycle).

## Upgrading from 0.7 to 0.11

Hubuum v0.0.24 uses SDK `0.7.0`. Pin all ten crates to exactly `0.11.0`
together and implement all four sets of contract changes below. The headings
identify when each capability entered the SDK. You can build the adapter
directly against the final version. PostgreSQL deployments apply one
[offline authentication migration](security_candidates.md#upgrade-and-recovery).

### Upgrading from 0.7 to 0.8

The closed runtime
configuration vocabulary adds browser provider kinds and a validated remote
authorization connection. Runtime snapshots also include all operational policy
groups described in the [runtime settings guide](runtime_settings.md).

Implement the complete candidate, provider-binding, expiry-cleanup and offline
recovery methods in `RuntimeSettingsStorage`. Candidates are short-lived,
credential-owned verification state, separate from the authoritative settings.
Use their typed verification revision to reject concurrent stale check updates.
Activation consumes the exact candidate and fresh approval, rechecks local
recovery grants, updates the expected settings revision and audit, records
immutable provider bindings, and revokes affected external credentials atomically.
A failed transaction must preserve both approval and receipt authority.

Use `StorageLogin::try_new` for local login evidence and `StorageLogin::external`
with the authenticated configuration revision for external evidence. Fence that
revision against configuration activation before issuing tokens or sessions.
Preserve runtime settings, audit and provider bindings across logical restore;
discard candidates and unused approvals. Offline recovery atomically selects
local-only authentication and local authorization, revokes external credentials,
and records recovery evidence without calling remote policy.

Run the shared API/storage contracts and adapter-native activation race,
transaction rollback, recovery restart and login fencing tests. PostgreSQL
requires the coordinated offline migration documented in
[security candidates](security_candidates.md#upgrade-and-recovery).

### Upgrading from 0.8 to 0.9

Implement six required `AuthenticationStorage` operations: interaction
creation, browser binding, transition, atomic completion, issued-session cleanup,
and bounded retention. It also adds `SessionRevocation::Session` and the
`ConfigurationChanged` interaction rejection.

Implement the complete [interaction contract](authentication_interactions.md),
including committed rejection outcomes, actor/configuration fences and atomic
issuance with consumption. Session cleanup targets the exact family even after
its initial access token is gone. Recovery and logical restore must discard
interaction authority. Do not provide unsupported default implementations.

`StorageInteractionRecord::to_document` and `from_document` are trusted adapter
persistence interfaces. Their documents include private correlation and subject
evidence; never deserialize them from HTTP requests or expose them in responses.
Only generated secret hashes enter storage. Run the shared interaction scenarios
and native concurrency, rollback, restart and recovery tests for each adapter.

### Upgrading from 0.9 to 0.10

The closed
`StorageInteractionAction` enum adds `AuthenticateExternal`, carrying a
non-deserializable verified login or fresh approval proof. Implement it in
`advance_auth_interaction`; treating it as an unsupported action is not a complete
adapter implementation. `StorageInteractionAuthentication::login` now accepts
only local/LDAP password evidence. Browser adapters use the new proof path.

`StorageInteractionIssuance::Session` also carries `audit_subject`. For browser
logins, resolve administrator status through the application's configured
authorization backend after synchronization, using the authenticated subject in
`StorageInteractionView`. Supply that snapshot at completion and call
`StorageInteractionLogin::session_login` after restoring the login evidence.
Reject missing or mismatched browser snapshots; only administrator status may
differ from the authenticated identity/profile. Local/LDAP completion supplies
`None` and retains the authorization snapshot captured during password login.

Hold the authentication revision, claimed interaction and immutable provider
binding fences. Call `prepare` before identity writes, serialize absent-row
provisioning by stable scope/subject, and check admission inside that transaction.
Carry `StorageAdmittedExternalIdentity` through reconciliation and create the
resulting durable login evidence from that same proof. Persist the observed
upstream verification time, not the callback commit or session rotation time.
Reject older observations and callbacks that predate a definitive rejection.

Reconcile only the owning provider's membership sources. Preserve independent
manual and other-provider sources, including in backup/restore. Local-only
membership evidence preserves grants; an authoritative empty provider set removes
only the owning provider's grants. Names and emails never link principals.

Fresh approval requires the same existing actor, original token, exact operation,
provider/revision and persisted interaction start. Complete through the existing
atomic approval path and repeat authorization at the final mutation. OAuth without
verified authentication-time capability remains unsupported.

### Upgrading from 0.10 to 0.11

Update
`refresh_principal` to accept the bound client and return `RefreshPrincipal`.
Permit upstream renewal only for `Active` after checking the client, session
revocation and idle, absolute and credential expiry. Return `Replay` for a
consumed credential presented by its bound client so atomic rotation performs
family revocation. Preserve one-way pinning of legacy LDAP provider bindings
and use the shared interaction document reader for pending login evidence.

`ExternalIdentityStorage` owns lookup of immutable external
identities and the complete retained upstream credential lifecycle. Implement
`find_external_identity`, `claim_upstream_credential`, `finish_upstream_renewal`,
`fail_upstream_renewal`, `upstream_logout_credentials` and
`upstream_approval_session` on every backend.

Implement `claim_ldap_refresh` and `finish_ldap_refresh` on every backend as
well. Grant one bounded lookup per principal after checking the provider
revision and observed identity state. Release the transaction before the
directory lookup. Commit its result only if the claim still belongs to the
caller and both the revision and observed state still match. A late lookup
must preserve the outcome of a newer login or rejection.

Persist encrypted `StorageRetainedAuthentication` with an authenticated login,
then transfer it atomically to the issued session as `StorageUpstreamSession`.
Handle `LoginWithCredential`, `PrepareProtocol`, `ClaimProtocol`, `Fail` and the
new protocol-claim outcome. Browser protocol state must be single-use and subject
to the existing cookie, revision, expiry and authentication-lease fences.

A bound browser can retry a pending provider start. Preserve the first encrypted
redirect with its callback state and return it to that browser on inspect or
prepare. Consume both together when the callback is claimed.

Pass the last successful verification observed by the caller to
`claim_upstream_credential`. Compare it with the stored timestamp under the
principal lock. Return `VerificationChanged` without leasing a credential when
they differ so the caller can reload the principal's authority.

Claiming an upstream credential grants one 30-second lease. Remove an OIDC
refresh token before network I/O. Keep the OAuth bearer recoverable during
read-only profile checks. Commit a `StorageUpstreamRenewal` only against that lease, the
same live session/principal/provider revision and immutable external identity.
Membership reconciliation and replacement credentials must commit atomically.
Resolve fresh OIDC proofs with `upstream_approval_session` into a private-fielded
`StorageUpstreamApproval` before encrypting the new grant against the original
login binding. Handle `ApprovalWithCredential` in the fenced external
authentication transaction: recheck the eligible session and provider revision,
reconcile the verified identity, then call `StorageUpstreamSession::reauthenticated`
and save the replacement atomically. Its cleared lease must fence both successful
and rejected late renewals of the old grant. Do not issue a new ordinary session
or operation approval at this stage. Keep the original login binding for
ciphertext. The user decides separately whether to approve the protected operation.
Never retry an ambiguous refresh with a consumed token. Reject stale failures
that arrive after a newer successful login. Preserve a bounded last-success
snapshot on temporary failure; definitive rejection invalidates external
authority and sessions. For `RejectMembership`, check the live interaction
claim and immutable identity under the current revision before invalidating the
subject. Candidate previews never invalidate authority. When authentication
settings change, advance the effective revision only for unchanged enabled
providers, clear superseded leases and keep the original login binding for
decryption. An in-flight OIDC grant from the previous revision stays consumed.
An unchanged OAuth provider can immediately claim the retained bearer at the
new revision. Return `AuthenticationRequired` when a session or claim fence
rejects renewal. Failed renewal finalizes local state. Dropping the uninstalled
credential preserves shared upstream sessions across scopes and later logins.
On `UnavailableBeforeSubmission`, restore the claimed grant with bounded backoff.
If a newer login verified the same principal while the original session still
owns its lease, restore an unsubmitted grant and preserve the newer sync timestamps.
Handle `StorageUpstreamFailure::Interrupted` for a locally interrupted OAuth read
or an OIDC exchange stopped before submission. Fence the claim as usual, release
its lease, make the same grant immediately eligible, and preserve both principal
sync timestamps. Adapters can use `defer_credential_retry` and `sync_failure`
to apply these rules.
Return the issued family's retained grant from `revoke_auth_interaction_session`
in the local revocation transaction so the server can revoke it after commit.
For `revoke_auth_sessions`, `revoke_token` and `revoke_all_principal_tokens`,
return the local count and the grants in `StorageTokenRevocations`. Return the
captured grant from `revoke_token_by_hash` in the committed audit outcome.
Retire a `CredentialExpired` grant without recording a principal sync failure.
Report deferred retries separately from missing credentials. Serialize
grant selection with issuance and renewal. On candidate activation, return
each removed provider's grants paired with its previous trusted definition in
`StorageSecurityCandidateActivationOutcome`. Dispatch after commit. For renewal,
honor a live claim first, then prefer a ready grant over a deferred retry.
Logout, affected provider changes, deletion, security recovery and logical
restore destroy retained credentials. Portable backups
exclude both interaction protocol state and upstream credentials.

OIDC definitions add `retain_refresh_tokens`, defaulting to `false`. This setting
does not enable an incomplete backend or relax the mandatory lifecycle contract.
See the [Keycloak upgrade procedure](authentication/keycloak.md#upgrade-and-recovery)
and PostgreSQL regression tests for transaction, concurrency and rollback cases.
