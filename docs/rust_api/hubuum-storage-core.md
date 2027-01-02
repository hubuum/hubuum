# `hubuum-storage-core` Rust API Policy

Status: experimental public API in the storage SDK `0.20` release train.

## Purpose and Callers

`hubuum-storage-core` is the complete backend-neutral storage extension
contract. It exposes capability traits, private-field DTOs, the bounded
`StorageError` taxonomy, and the aggregate `StorageBackend` compile-time check.
Backend crates may live outside this workspace and depend on the supported SDK
graph without linking the server.
Hubuum uses static Cargo composition; this is not a dynamic plugin ABI and has
no runtime contract version handshake.

The normative semantics of that Rust surface are documented in the
[storage contract](../storage_boundary/contract.md). The Rust declarations,
semantic coverage inventory, and contract documentation must change together.

SDK 0.20 requires `HistoryArchiveStorage::validate_history_archive_timeline`
for one [collection timeline decision](../storage_boundary/contract.md#collection-timeline-access).
`HistoryArchiveTimelineCheck` borrows a bounded set of independent captures
and their shared catalog and permit. Implement
`stage_history_archive_timeline` and `load_history_archive_timeline` for
single-assignment checkpoints. Only a validated, restored set of sources can
create a check under a new runtime. See the
[adapter upgrade](../storage_adapter_sdk.md#upgrading-from-019-to-020).

`HistoryArchiveStorage::capture_history_archive_timeline_batch` accepts
a bounded `HistoryArchiveTimelineBatch` and returns
`HistoryArchiveTimelineAdmissions`. Adapters can inherit the ordered
point implementation. The caller checks both saved pins and a refusal
before reporting exhausted capacity.
Use `HistoryArchiveRefusalCheck` with `validate_history_archive_refusal`
to recheck authority before disclosing a point or timeline refusal. An
adapter inheriting the default returns unavailable in this case.

SDK 0.20 adds `HistoryArchiveReadGroup` to select shared accounting for
retained collection reads. Adapters must implement
`HistoryArchiveStorage::validate_history_archive_path` for a single
snapshot of all prepared readers. See the
[adapter upgrade](../storage_adapter_sdk.md#upgrading-from-019-to-020)
for the required checks, atomic debits and compatibility with independent pins.

`HistoryArchiveCapture::can_read_retained` also admits a verified grouped
frame with unresolved version dependencies. Preserve its incomplete
coverage until the service verifies the complete group. This affects
the history archive service and adapters using the 0.20 development SDK.

SDK 0.20 adds `LifecycleDeliverySlot::invalidate_recovered_review` for
physical recovery. Adapters must invalidate prior reviews and their replay
receipts in the application incarnation transaction. See the
[adapter upgrade](../storage_adapter_sdk.md#upgrading-from-019-to-020).

SDK 0.20 uses `StorageTaskReadTarget` for output and child reads. Follow the
[task adapter upgrade](../storage_adapter_sdk.md#upgrading-from-019-to-020)
to retain any expected identity through reads and cancellation.

SDK 0.20 requires `HistoryArchiveStorage::load_history_archive_handoff` and
`HistoryArchiveStorage::settle_history_archive_handoff` for offline recovery.
Complete adapters retain the handoff record when they release transient
ownership after verified readback of the catalogued physical copy.

SDK 0.20 adds `HistoryArchiveStorage::handoff_history_archive`. Implement the
catalog append and claim receipt as one transaction. Retry requires the
original verified file and the receipt for that generation. See the
[storage adapter guide](../storage_adapter_sdk.md#unreleased-producer-slot-contract).

SDK 0.19 adds required `HistoryArchiveStorage` to `QueryStorage`. Implement
persisted collection-history catalogs, bounded captures and immutable pins under
original registered Legacy owners. See the
[0.18 to 0.19 upgrade](../storage_adapter_sdk.md#upgrading-from-018-to-019).

SDK 0.18 added required `ApiRequestAdmissionStorage` to `WorkflowStorage`.
Implement atomic shared policy/admission, private-field request permits,
productive-boundary fencing and settlement before upgrading. Preserve structured
`ApiRequestRejection` through adapter errors and inherit admitted owners through
`StorageExecutionScope`. See the
[0.17 to 0.18 upgrade](../storage_adapter_sdk.md#upgrading-from-017-to-018).

The 0.9 train adds mandatory `artifacts::TaskArtifactStore`, including
`ArtifactStore`, to the complete backend. Verified task completion carries a
private-field proof, and output records carry either inline legacy content or a
trusted artifact reference. Backup format 12 adds portable `ExportArtifacts`
frames. Implement publication, cleanup accounting and replay before upgrading;
see [verified artifacts](../artifact_staging.md).

The crate also exposes the mandatory `TransactionStorage` unit of work.
Applications compose safe lifecycle semantics through the crate-owned
operation types returned by `StorageTransaction`; native connections and query
interfaces remain private to each adapter.

`HistoryStorage::list_object_history_by_name` is a mandatory SDK addition.
Adapters consume `StorageObjectHistoryNameQuery`, match exact retained class/name
coordinates across object identities, and apply visibility before counting and
paging. Live identities require both current and historical collection access;
a class change does not make an identity deleted. Truly missing identities are included only when the application's deleted-history gate
sets `include_deleted`. External adapters must implement this method before
upgrading; a default empty result is not a compatible implementation. Existing
adapters must check live existence by object ID independently of its current class.

`HistoryStorage::list_class_objects_as_of` is a mandatory SDK addition.
Adapters must implement the complete historical-population contract using
`StorageClassObjectsAsOfQuery`, including current and historical authorization,
effective-version selection, bounded pagination and optional exact counts.
Update external adapters before upgrading; returning an empty fallback would
misrepresent retained history.

`HistoryStorage::get_computed_field_history` is a mandatory SDK addition.
Implement it before upgrading: return the complete shared set selected by
`StorageComputedFieldHistoryQuery`, including an observed empty set, or `None`
when its interval is unavailable. `StorageHistoricalComputedFields` proves the
class and selected instant. Retain definition IDs/revisions, enablement and
versioned evaluation semantics, never personal definitions or actor metadata.
The complete backup contract adds `ComputedFieldHistory`; restore must preserve
retained intervals and establish missing current sets at the restore boundary.
Run the shared historical-computation and restore conformance tests.

`HistoryStorage::list_relation_history` is a mandatory SDK addition. Implement
`StorageRelationHistoryQuery` for both class and object endpoints, changes and
half-open as-of selection, bounded history-ID pages, and optional candidate
totals. Return `StorageRelationHistoryEntry` with endpoint context from the same
instant; preserve missing history instead of filling it from live state. The
application authorizes candidates before exposing rows, totals and cursors.
External adapters must implement this method before upgrading.

Login issuance requires `StorageLogin` evidence carried by
`StorageTokenCreate::for_login`. Adapters must recheck it atomically against the
current user while fencing credential changes. Authentication retains the original
`StorageUser` snapshot through issuance; `StorageSyncedHuman` converts losslessly
into that snapshot without discarding its validated identity or timestamps. External refresh bookkeeping uses
`record_external_sync_failure` with `StorageExternalSyncFailure`; rejection must
invalidate cached authority, pending login evidence, and active tokens. See the
[transaction contract](../storage_boundary/transactions-and-events.md).

Ordinary resource mutations require `EventContext` and return
`StorageMutationOutcome`. A committed outcome includes a non-empty set of
non-sensitive `StorageAuditReceipt` values for the durable events written atomically
with the state change; a genuine no-op returns `Unchanged`. Imports and
restores use explicit `ImportStorage` and `RestoreStorage` capabilities and do
not weaken ordinary mutation signatures.

Backup capture and restore use mandatory replay capabilities:
`capture_backup_replay`, `stage_restore_artifact`, `get_restore_artifact`, and
`apply_restore_replay`. The former materialized methods and their staging/apply
DTOs have been removed; there are no compatibility defaults. External adapters
must implement these methods directly as part of the 0.5 SDK migration.

`StorageBackupReplay` and `StorageRestoreArtifact` own private immutable temporary
files with independent, fallible readers. `StorageRestoreReplayApply::at_restore_boundary`
prepares complete temporal baselines before destructive application. Adapters
persist those exact rows, including when `source_includes_history` is false,
and preserve fencing, rollback, provenance, and artifact identity checks.
PostgreSQL implements bounded capture, durable chunked staging, and row replay.
The memory adapter implements the same lifecycle contract and materializes rows
only when constructing its in-memory state; it does not offer a bounded-memory
storage backend.

Endpoint-set relation queries expose an optional `max_results()` bound.
Adapters must apply that bound before materializing rows, after endpoint
selection and visibility; zero requests no rows. `new` and `into_parts` retain
their signatures, so read the bound before consuming the query. External
adapters must implement the added bound before serving delegated traversal.

The next incompatible SDK minor adds shared terminal task review to
`TaskQueueStorage`. Implement the [review operations and search predicate](../storage_adapter_sdk.md#shared-task-acknowledgements)
before upgrading.

Task queries now optionally carry `StorageTaskSearch` through `searching` and
`search`. The constructor and `into_parts` signatures remain compatible, but
external adapters must read and apply the search before consuming the query.
This is a behavioral contract change for adapters: ignoring the new predicates
produces incorrect task rows and counts. `TaskTimeRange` validates
half-open timestamp intervals; lifecycle sets and terminal restrictions are
validated before storage access. No database migration is required for these
lifecycle predicates.

Application composition supplies `StorageObserver`, keeping metrics exporters
and global registries out of adapter-neutral contracts.

The root `hubuum` crate remains an internal application composition crate.
HTTP clients should use Hubuum's versioned API instead of this storage API.

## Compatibility

The crate follows the lockstep versioning, exact dependency, MSRV, deprecation,
aggregate evolution, and adapter upgrade rules in the
[Storage Adapter SDK Compatibility policy](../storage_adapter_sdk.md). The
release-train MSRV is Rust 1.88.

There are no feature flags. DTOs are in-memory Rust contracts, not durable or
wire formats unless their documentation explicitly says otherwise. Backend
implementations are expected to implement every supertrait of `StorageBackend`;
focused test doubles may implement only the traits under test.

Lifecycle operations, record metadata, principal projections, and revision
preconditions use `hubuum-domain` IDs and `ResourceRevision`. Revision targets
are a closed semantic enum rather than adapter-formatted owner keys. Query
methods accept validated `hubuum-query` values, and errors use storage-domain
classifications rather than HTTP status or database-driver names. Native table,
row, connection, query, and ETag representations are adapter or application
concerns.

Use the named accessors on `StorageRelationIdsQuery` and
`StorageBidirectionalRelatedObjectsQuery` to retain the complete request.
Their compatibility tuples omit the result limit and combined capture limit
respectively. The [adapter query checks](../storage_adapter_sdk.md#catalog-and-relation-query-checks)
describe when to apply each limit.

Computed-field create and import operations accept validated
`hubuum-computed-fields::Definition` values. Adapters flatten a definition only
at their persistence boundary and reconstruct it fallibly when reading stored
rows; they must not expose an unvalidated parallel definition representation.

Task execution uses distinct active and terminal update types. Claims validate
active status, lease presence, and task identity; completion construction
validates the documented task-kind/artifact matrix before an adapter receives
the request. Adapters must still compare the declared completion kind with the
claimed persisted task.

## Errors, Runtime, and Cancellation

Backend-specific errors must be classified into `StorageError` before returning
through a storage trait. Applications translate `StorageError` into their own
transport errors. Caller input must return an error rather than panic.

Async methods require a Send-capable executor but do not prescribe Tokio or an
I/O driver. Dropping a returned future requests cancellation; a backend must
document and test any operation that can continue or commit after cancellation.
Multi-step writes that promise atomicity must use the backend's transaction
mechanism. A `TransactionStorage` implementation commits when its callback
returns `Ok` and rolls back when it returns `Err`. Transaction-scoped mutations
inherit one required event context, and adapters must commit or roll back state
and audit side effects together.

## Security and Observability

Private fields and validating constructors preserve boundary invariants.
Implementations must enforce visibility and permission inputs rather than treat
them as hints. Debug implementations must remain bounded and redact identifiers,
credentials, payloads, filters, and tokens where documented. Application
composition wraps logical entrypoints with `StorageObserver`. Adapters may
accept separate application-supplied native observers for implementation-level
telemetry; both observer layers must use bounded capability and operation
labels.

## Ownership and Verification

Hubuum maintainers own the crate. The PostgreSQL adapter is the
reference implementation, and shared compatibility tests exercise every
statically registered backend. The
experimental public `hubuum-storage-conformance` harness certifies durable
receipts, no-op behavior, rollback, outbox-to-sink delivery, telemetry, exact
revision conflicts, retention retry identity, delivery recovery, restore
coordination rollback, and lease-loss finalization, while each backend owns
native query, transaction, migration, connection-loss, and failure tests.
External-crate integration tests implement every complete-backend trait,
compile every required method, exercise every transaction port, and
name public construction paths for all current adapter-returned values. CI also
packages the crate, builds rustdoc with warnings denied, and compares it with
the latest crates.io release when a baseline exists.

Task discovery adds a storage SDK obligation: preserve the private-fielded,
versioned `StorageTaskMetadata` on creation, completion, redaction and backup
round trips. Validate persisted JSON once with `from_persisted`. Preserve unknown
historical facts and update output summaries in the fenced finalization
transaction. Artifact purge must not erase them.

Apply `TaskDiscoverySearch` predicates before counting and pagination, using its
single captured evaluation timestamp. Project `StorageTaskDiscoveryState` from
retained schema-work kind/status and artifact existence in bounded queries;
never assemble schema reports during task polling. The PostgreSQL adapter
requires migration `2026-09-18-000001_task_discovery`.

Task authorization enrichment uses `AuthorizationDataStorage::load_authorization_resources`
with a deduplicated `StorageAuthorizationResourcesQuery`. Adapters return lightweight
`StorageAuthorizationResource` facts for all seven reference kinds, omit missing
resources and relation endpoints, and bound queries by resource kind rather than
page size. Preserve names and both relation endpoints for delegated policy checks;
do not load template contents or remote transport/credential settings. Permission
decisions remain with the configured authorization backend.

`authorize_local_collection_batch` returns one decision per input, in input order,
using only the requested principals and collections. Preserve the single-check
semantics: all requested permissions must occur in one group grant for that
collection. Do not combine partial grants from different groups. Local permission
batches use this operation for both endpoints of relations, including non-admin
callers, without per-resource database calls.

## History Navigation

`HistoryStorage::list_history_markers` consumes a validated
`StorageHistoryNavigationQuery` and projects metadata without object JSON or
class schemas. `StorageHistoryResource` binds the resource kind and identity;
objects also carry their class identity. `StorageHistoryWindow` validates the
half-open timestamp window. `StorageHistorySelection` distinguishes exact entry
lookup, timestamp seeks, and strict entry-position seeks without conflating them.

Adapters must use full-precision UTC `(valid_from, history_id)` ordering in the
requested direction, apply historical collection visibility and selection before
counts/pagination, and honor opaque or internal continuation cursors. A count is
optional and independent of the cursor; when requested it shares the page's read
snapshot. Return `InvalidInput` for malformed cursors. Metadata reads must not
hydrate snapshot JSON or compute diffs.

`get_history_entry` consumes `StorageHistoryEntryQuery`, constraining the history
ID by table, resource ID, and the object's historical class. It returns the typed
class/object entry, including tombstones, or `None`. Application callers authorize
historical attributes through metadata before loading the full entry. Do not infer an expiry
reason from a missing row or from the oldest retained timestamp.

Adding these two required methods is a breaking pre-1.0 SDK change. Adapter
implementations must add both methods and run the shared history-navigation
conformance coverage. Existing full-row history and as-of methods are unchanged.

## Schema profiling task outputs

The 0.6 SDK adds `StorageSchemaProfileArtifact` and the matching task completion
variant. Every adapter implements `get_schema_profile_output` and
`purge_expired_schema_profile_outputs`, fences publication with terminal task
completion, and retains expiry metadata after removal. See the
[0.6 upgrade guide](../storage_adapter_sdk.md#upgrading-from-05-to-06).

## Shared task admission

`TaskCapacityStorage` is a required workflow capability in SDK 0.8. Its
private-field policy types validate capacity units and require one entry for
every task kind. The optional `openapi` feature adds schemas without changing
the default storage contract or depending on application HTTP code.

Adapters return one consistent policy/usage snapshot and preserve policy and
cumulative work outside logical restore. Admission requests carry no local
quota override. See the [SDK upgrade notes](../storage_adapter_sdk.md#upgrading-from-07-to-08)
and [restore ownership table](../task_admission.md#ownership-and-restore-reconciliation).

## History lifecycle policy capability (unreleased)

`HistoryLifecycleStorage` is a required operational capability. Complete adapters
must recheck clock-dependent policy review protection under their commit lock;
`HistoryLifecycleControlChange::validate_commit_at` performs that check after
the exact predecessor and fence have been verified. Preparation cannot extend a
review lifetime or freeze a hold's expiry. Native deletion points retain
`valid_to == valid_from` in `HistoryExpiryReadSpan` and protect the subsequent
deletion gap. Unknown restore ancestry cannot produce an eligible scan candidate.

Complete adapters must implement `register_history_runtime`, `capture_history_lifecycle`,
`scan_history_lifecycle`, `observe_history_size`, `admit_history_expiry`,
`commit_history_lifecycle` and `recover_history_lifecycle`. Capture returns the
adapter clock with application incarnation and history/deletion revision fences.
The unreleased 0.20 archive contract requires `history_archive_copy_history`,
`review_history_archive_catalog_window` and `history_archive_rewrite_inventory`.
For a window, use the original application fence and the current catalog in
one snapshot to return bounded logical members and the selection fingerprint.
For a rewrite, observe every selected
version under one native snapshot. Return the completed bounded inventory
before the planner opens a segment. A pending publication blocks admission.
Upgrade complete adapters to return the fenced set of immutable locations from
current and reclaimed captures and prior catalog generations for one resource/version
pair under operator database authority. Pass the resource catalog from the same
snapshot to both copy-history constructors. The observation exposes its generation,
the active location and the bounded union of physical references. Publish catalog replacements using
`HistoryArchiveCatalogUpdate` and retain its displaced references atomically.

The unreleased 0.20 archive contract also requires `load_history_archive_cleanup`
and `settle_history_archive_cleanup`. Upgrade every complete adapter to compare
the provider receipt with the original claim and atomically retire its ownership
under the same quarantined application fence. Pass the copy history for the exact
version and recovery fence to `HistoryArchiveCleanupClaim::from_retained` when
loading and rechecking the claim. Preserve the capture after unpinning.

The unreleased 0.20 contract also requires `reapply_history_expiry`, a trusted
quarantined exact-copy recovery operation taking `HistoryExpiryReapplication`.
External adapters must implement positive drain, current protection, preserved
first receipts, and fail-closed exposure checks; this is a breaking trait addition.

The breaking `observe_history_size` addition requires complete bounded accounting
and pressure transition/audit retention under one control transaction. Finish
`HistorySizeCensus` only after source exhaustion; preserve unresolved attribution
and budget failures as unavailable rather than a partial total. The compact
JSON v1 measure normalizes decimal numbers before compression. Preserve the
append-only `HistorySizeTransition` journal and its terminal capacity reserves
through independent checkpoints and restore. `HistorySizeObservation` requires
service-side independent publication/readback before acknowledgement. It grants
no physical expiry permission. [P6 qualification](../performance/task_retention_measurement.md#29-december-2026-scope-decision)
remains outstanding.

Size-bearing admission uses `HistorySizeCensus::for_family`, positive exhaustion
and `HistoryExpirySizeSelection` for a second unchanged family pass. Preserve the
original five-second planning clock, cumulative 64-MiB metadata bound, 100,000
rows per pass and bounded oldest metadata heap. `HistoryExpiryAdmissionResult`
reports both passes' examinations (up to 200,000) and an explicit
`accounting_unavailable` diagnostic for independent age fallback. Ordinary age
pages retain their 1000-source-row bound. Commit pressure transitions, exact
membership, required audit and task continuation atomically. Never fall back
after an audit or native intent-commit failure.
Adapters with one-transition native CAS use
`HistoryLifecycleControlChange::split_first_size_transition` inside that same
outer transaction; preserve every planned operation UUID and successor revision.

Preserve each member's `HistoryExpirySizeAuthorization` through checkpoint and
restore. It binds the original pressure episode and complete observation minus
reserved logical bytes. Pending exact copies reserve bytes only once per source.
Once independently protected, size membership remains a cleanup obligation after
pressure clears; recheck current policies, holds, native intervals and dependencies
without replacing that original selection cause. Missing witnesses cannot become
new deletion permission. Matching 0.20 adapters and recovery readers are required
before retaining these facts; preserve signed evidence and roll forward.

The unreleased 0.20 contract requires `submit_history_warm_archive_task` and
`discover_history_warm_archive_tasks` on complete adapters. Return at most
one native page of policy-selected observations per destination and persist
progress across polls. Accept `HistoryWarmArchiveSubmission` under the original
history publication, enforce current exact-version eligibility, and coalesce
both initiators in one capacity transaction. Claims advertise the filesystem
destination configured on the worker. Pass the task's persisted execution
deadline to `HistoryArchiveCaptureRequest::authorize_movement` when capturing
a warm version. Implement `review_warm_archive_retirement` to return
`HistoryArchiveSettledPublication` for its leased assignment.
`retire_warm_archive_source` consumes evidence from a verified
`HistoryWarmArchiveReadback` and commits the physical removal and receipt together.

The unreleased 0.20 contract also requires `submit_history_expiry_task`,
`process_history_expiry_task` and `recover_history_expiry_task`. Shared admission
accepts trusted `HistoryExpiryTaskSubmission`, coalesces exact stable scopes
atomically, and resolves retained cleanup before creating fresh scans. Preserve
the durable discovery scope and optional immutable scheduled policy root through
ownership changes. Coalescing consumes no additional admission capacity and
never replaces the original initiation or clocks. See the
[shared admission contract](../storage_boundary/transactions-and-events.md#shared-history-task-admission).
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

This required capability is an incompatible SDK change. Advance all ten exact
SDK dependencies together to the next coordinated minor selected from the actual
integration tip; the release number is not reserved by this draft. Existing
adapters must implement the complete contract before upgrading. Physical expiry
and its runtime safety boundary remain separate activation gates; see
[history retention](../history_retention.md).

History-aware producer registration declares `OnlineV1`; existing registration
remains `Legacy`. Implement ownership/isolation/capacity/exposure checks and
serialize registration with online intent admission. Admission refuses a mixed
fleet, and retained expiry refuses subsequent legacy startup. A registration or
API-owner row is not a shutdown proof; retain uncertain registrations until
positive producer stop/isolation. Upgrade every API/backup/publication producer
before enabling expiry, and roll forward after retained expiry is published.
Production must not advertise the new protocol until all read/publication fences
are implemented. These are incompatible SDK and deployment requirements.

## Audited runtime settings

The combined 0.20 SDK replaces legacy query-observation control with the mandatory
`RuntimeSettingsStorage` capability in `OperationalStorage`. Complete typed
snapshots, revision-checked writes with atomic audit records, bounded history,
restore preservation, and runtime-settings notifications are part of the adapter
contract. See the [runtime settings integration guide](../storage_adapter_sdk.md#runtime-settings-integration-in-the-019-train).

`StoragePaginationPolicy::try_with_maximum` validates a shared default and
maximum together. `try_new` retains the default-only form, whose maximum is
inherited from deployment configuration. Adapters must round-trip both forms,
including audit history; older documents remain valid. Upgrade every reader
before persisting policies with a maximum.

The runtime policy extension adds eleven `StorageRuntimeSettingsGroup` and
`StorageRuntimeSettingsValue` variants. This is a breaking pre-1.0 exhaustive-enum
change: adapters and consumers must handle every variant and persist complete
15-group snapshots. Policy deserialization validates private-fielded types;
`schema()` exposes their document constraints for discovery. Network/path types
are shared across configuration and persistence; `TrustedProxies::nets()` and
`ClientAllowlist::Nets` intentionally retain the existing `ipnet::IpNet`
integration surface. Upgrade every reader before introducing new group rows.

`StorageEventsPolicy::lifecycle_delivery` returns optional validated
`StorageLifecycleDeliveryLimits` under the existing events revision.
Documents without limits keep their original shape. Upgrade readers before
writing limits, including readers of historical revisions. See the
[adapter contract](../storage_adapter_sdk.md#lifecycle-delivery-settings)
for the retained-row, byte and gap-slot calculations.

SDK 0.20 adds `LifecycleDeliveryContinuity` and the
`LifecycleDeliverySlot::continuity` and `with_continuity` methods.
A recovered slot can carry an exact omission count while earlier notification
history remains unknown. See the [adapter guidance](../storage_adapter_sdk.md#lifecycle-delivery-settings)
for the required snapshot and compatibility rules.

## Reviewed hot-copy deletion

For a new reviewed `HotObjectHistoryDeletion`, use
`requires_inventory` on the locked authority. Read the bounded archive
inventory under the same transaction and serialize changes to all its sources
until the decision commits. Pass the observation to
`record_hot_object_history_intent_with_inventory`. Retries bind the same intent,
copy, target and original fingerprint. Independent checkpoint recovery preserves
the confirmed observation. Earlier unreviewed decisions retain their wire format.

The 0.8 SDK adds mandatory candidate verification/activation, expiry cleanup,
immutable provider binding and offline recovery operations to
`RuntimeSettingsStorage`. External `StorageLogin` evidence requires a pinned
configuration revision. See the [0.8 adapter migration guide](../storage_adapter_sdk.md#upgrading-from-07-to-08)
for transactional guarantees and new closed configuration variants.

## Durable authentication interactions

SDK 0.9 adds mandatory interaction aggregates and purpose-specific atomic
completion. All adapters must implement the six new `AuthenticationStorage`
methods and exact-family `SessionRevocation::Session`. See the
[0.9 migration guide](../storage_adapter_sdk.md#upgrading-from-08-to-09) and
[interaction contract](../authentication_interactions.md).

SDK 0.10 adds proof-carrying external interaction authentication. Both login and
fresh approval evidence must remain attached to the stable identity until the
adapter commits admission, membership reconciliation and interaction progress
atomically. The new closed action variant is a breaking adapter change; see the
[0.10 migration guide](../storage_adapter_sdk.md#upgrading-from-09-to-010).
