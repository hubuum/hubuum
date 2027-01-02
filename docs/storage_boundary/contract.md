# Storage Contract

This document is the normative application-to-storage contract for Hubuum. It
defines what a selectable backend must provide, what application callers may
assume, and which obligations are verified structurally or behaviorally.

The exact Rust surface is `StorageBackend` in
`crates/hubuum-storage-core/src/backend.rs`. The
[semantic capability group map](capability-families.md) maps every required
trait, and
`semantic-coverage.toml` inventories every method, effect, tracked input
variant, and evidence scenario. `method-contracts.toml` exhaustively specifies
every page, candidate, batch, and complete-collection method. Those
machine-checked sources and this semantic contract must change together.

## Scope

The contract applies to every backend in `StorageBackendKind::ALL`. Focused
models and test doubles may implement narrow capability traits, but they are
not selectable backends and must not claim the guarantees in this document.

The contract is a statically linked Rust interface, not a dynamic plugin ABI.
An external adapter can implement the capability traits from
`hubuum-storage-core`, but Hubuum must still add it explicitly to exhaustive
dispatch and the sealed application certification registry before operators
can select it.

## Contract Layers

The complete guarantee has three layers:

| Layer | Mechanism | What it proves |
| --- | --- | --- |
| Structural | `StorageBackend` supertraits, private-field DTOs, `StorageError`, and architecture guards | Every required operation exists and native or application types do not cross the boundary. |
| Semantic | This document, capability documentation, and the semantic coverage inventory | The observable behavior required from those operations. |
| Certification | Shared compatibility tests, `hubuum-storage-conformance`, and backend-native tests | A registered implementation exhibits the portable semantics and its native consistency and failure guarantees. |

Rust trait bounds alone cannot prove that a method wrote an audit event, used
one commit boundary, delivered an event, or emitted telemetry. Certification
exists to test those obligations, and the sealed registry prevents structural
conformance alone from making a backend selectable.

## Boundary and Ownership

Values crossing the boundary are owned by backend-neutral crates. A storage
API must not expose:

- Actix request, response, extractor, or application-state types;
- `ApiError` or public HTTP status decisions;
- Diesel traits, rows, schema modules, queries, connections, or errors;
- a native pool, client, transaction, cursor, or database type identifier;
- global configuration, metrics registries, or exporters; or
- unredacted credentials, payloads, filters, URLs, or claim tokens in
  diagnostics.

The application owns use-case orchestration, public validation, authorization
policy selection, HTTP projection, and `StorageError` to `ApiError` conversion.
The contract owns operation-shaped traits, validated requests, observable
results, and bounded error classifications. Each adapter owns persistence
layout, native transactions, locking, queries, migrations, driver errors, and
conversion into contract values.

Errors move in one direction:

```text
adapter error -> StorageError -> application or API error
```

## Complete Backend Contract

SDK 0.18 adds required `ApiRequestAdmissionStorage` to `WorkflowStorage`.
Adapters atomically reserve deployment and stable-principal request occupancy,
preserve the admitted owner in productive execution scopes, and fence/settle
issued work before releasing capacity. Restore preserves shared policy and
cumulative charges while invalidating obsolete application incarnations. This
partial #521 slice does not establish H5 source-work or hard-heap acceptance;
see [request admission](../api_request_admission.md) for the remaining gates.

`StorageBackend` is indivisible for application selection. Its traits are
organized into documented semantic capability groups covering:

- resource lifecycle and atomic transaction composition;
- identity, authentication, groups, principals, and authorization facts;
- catalog, computed, aggregate, relation, history, inventory, and search
  reads;
- tasks, imports, exports, backups, restores, and remote targets;
- audit reads, subscriptions, fan-out, delivery, and retention; and
- readiness, metrics snapshots, execution context, and other operational
  state.

A missing method is a compile error. Dummy success, empty-result, and generic
unsupported implementations do not satisfy the semantic contract. Truly
optional behavior is composed outside the aggregate. In particular,
`WorkerNotificationProvider` may be attached for low-latency wake-ups because
durable polling remains the correctness path. `RuntimeSettingsStorage` is
mandatory: notifications only wake replicas, which reload authoritative
settings and also reconcile by polling. `QueryUsageStorage` declaration
management is mandatory, while `QueryUsageAnalysisProvider` is optional and
read-only. A backend without that provider reports analysis as unavailable;
query behavior never depends on declarations, observations, or native preparation.
See [query usage](../query_usage.md) for vocabulary and bounded observations.

## Six-Part Audited Storage Contract

The following six semantic guarantees are mandatory and are tested together
for every registered backend. The behavioral certification gate that follows
controls whether an implementation may be selected by the application.

### 1. Attribution Is Mandatory

Every ordinary audited mutation requires an `EventContext`. The context names
the immediate actor and carries request, correlation, task, and initiator
provenance where applicable. It is not optional.

Code without a user actor must choose explicit system or worker attribution.
Compatibility helpers whose historical names contain `without_events` do not
disable auditing; they use system attribution. There is no ordinary
event-suppression escape hatch.

### 2. The Result Proves the Audit Write

An ordinary audited mutation returns `StorageMutationOutcome<T>`:

- `Committed { value, audits }` means state changed and the non-empty `audits`
  set identifies every durable event written for that atomic change.
- `Unchanged(value)` means the requested operation was a semantic no-op. It
  carries no receipt, writes no lifecycle event, and must not advance revision
  or modification time merely to manufacture a change.

`StorageAuditReceipt` contains the stable event sequence, event UUID, entity type,
action, and before and after revisions. It deliberately omits snapshots,
metadata, actor details, and other permission-scoped audit content. Authorized
callers retrieve those through `AuditEventStorage`.

Returning a receipt is not permission to synthesize evidence after commit. It
must be derived from the event persisted by the same atomic operation.

### Portable audit documents

Every adapter constructs the permission-scoped body of a new event with
`AuditDocument` from `hubuum-events-core`, reexported by
`hubuum-storage-core`. The document owns the summary, optional `before` and
`after` object snapshots, metadata object, and schema version. Adapters add
entity coordinates and provenance through `NewEvent`, but must not assemble
those document fields in a native event row.

`AuditDocument::try_new` and `AuditDocumentBuilder::try_build` reject non-object
snapshots or metadata. Schema selection is also backend-neutral: documents
without a numeric resource revision use version 1, while a snapshot containing
a positive integer `revision` uses revision-aware version 2. An adapter cannot
select or advance that version independently. A new document schema requires a
new construction rule and matching conformance expectations before any native
serialization changes.

Entity snapshots are made from boundary projections when a canonical helper
exists. Collection lifecycle events, for example, use
`StorageCollection::audit_snapshot`; a native collection row is first
validated into `StorageCollection` and never defines its own public audit
shape. Persistence rows and backend serialization remain adapter-private.

### 3. State and Durable Side Effects Are Atomic

The state mutation and canonical audit append share one backend-native commit
boundary. On failure or rollback, neither may remain visible. Transactional
notifications may become visible only after the same commit.

`TransactionStorage::with_transaction` accepts one required `EventContext` and
passes it to every transaction-scoped lifecycle mutation. A callback returning
`Err`, a native operation failure, or a failed commit rolls back the complete
unit of work, including its audit events.

The external sink call is intentionally not part of the domain transaction.
After commit, `EventFanoutStorage` atomically claims the canonical event,
matches subscriptions, creates durable delivery rows, and releases the claim.
Delivery workers then use opaque claims and acknowledgements. Before transport,
`EventDeliveryWorkerStorage::begin_event_delivery` must verify the token,
in-flight status, and unexpired lease using the adapter's authoritative clock.
It returns `None` for lost ownership or a scheduled rate deferral, and a
`StorageEventDeliveryLease` for an admitted send;
it must never renew an expired claim. Construct that lease with a monotonic timer
started before acquiring storage resources and the remaining duration observed
in storage, so query and dispatch delays cannot extend permission to send.
Workers reserve the difference between lock and transport timeouts for
acknowledgment and fence all result writes with the original claim. Delivery is at
least once, may be unordered across events, and consumers deduplicate by event
UUID. Worker notification is a latency optimization; durable polling remains
the correctness path.

Manual retry requires a failed or dead delivery and current destination
authority. Return `NotFound` for non-retryable states and `PermissionDenied`
for unavailable destinations. Preserve the existing row on denial. Check
again at dispatch. Neither test nor regular delivery can send a lifecycle
audit document.

Read the delivery slot and its continuity assessment from one storage
snapshot. Compare the application incarnation with the initial incarnation
of the delivery ledger. Preserve the latter across logical replacement
and physical recovery. Report `RecoveryGap` on a mismatch even after
re-reservation or acknowledgement. Otherwise report `Unassessed`.
Never infer a complete notification history from an absent slot.

When evaluating lifecycle delivery capacity for active slots,
`EventFanoutStorage::process_event_fanout_batch` must reject an invalid audit
contract version, projection or original scope before checking eligibility.
Only a name and action
pair allowed by the [sink catalog](../lifecycle_audit_contract.md#catalog-and-versioning)
can reserve lifecycle delivery capacity or advance a gap. Process other
valid audit records without either effect. Keep audit retention and
source generation changes independent of sink eligibility.

`EventFanoutStorage::change_lifecycle_delivery` records gap acknowledgements
and their canonical audit event in one transaction. Verify the current
subscription, collection and principal identities, the configuration and gap
revisions, and the scoped retention generation. An exact retained replay has
no effect. Later omissions reopen the gap. The acknowledgement event itself
does not consume capacity or produce an omission. Source purge invalidates
outstanding reviews in the affected scope.

Logical restore invalidates retained delivery slots, acknowledgements and
reservations together with the old event stream. New reservations for the
same subscription UUID receive fresh gap IDs and source generations.
Notification coverage before that restore is unknown.

Physical recovery preserves retained gaps, reservations, expiry deadlines,
subscription tombstones and the canonical audit. In the same transaction
that rotates the application incarnation, rotate every slot's source
generation and clear its acknowledgement receipt. Reject prior reviews,
including exact replays. A visible gap can be reviewed again using its
current generation. Recovery alone proves no notification coverage.

Sink admission is atomic across workers and subscriptions. Configured spacing
and provider cooldowns defer work by clearing its claim and setting its next
attempt time; they consume no failure attempts. A hot sink must not monopolize
a claim batch. Permanent failures terminate the current delivery. System
subscriptions require an event with no direct or related collection. Test
requests validate sink and scope, append a real request audit, and queue a
separate delivery purpose; tests never replace normal fan-out uniqueness.

### 4. Observation Is Application-Owned and Mandatory

The application supplies two complementary observers in production:

- `StorageObserver` receives bounded logical operation observations at the
  opaque storage handle; and
- an adapter-native observer, currently `PostgresObserver`, reports pool,
  transaction, query, failure, and other implementation-level signals.

Adapters and wrappers do not choose a global metrics registry or exporter.
Production construction requires injected observers. Explicit unobserved or
no-op constructors exist only for tests, benchmarks, and deliberate one-shot
maintenance tools.

Capability, operation, backend, result, and other metric dimensions are static
and bounded. IDs, names, queries, URLs, credentials, payloads, and error text
must never become metric labels. Failed and rolled-back operations must still
produce failure observation.

### 5. Portable Error Classification Is Consistent

Adapters must classify equivalent failures identically because the application
uses the kind for HTTP status and retry behavior. This matrix is normative:

| Condition | `StorageErrorKind` | Application behavior |
| --- | --- | --- |
| Pool exhaustion or timeout, connection establishment failure, temporarily unreachable storage service, or an explicit maintenance outage | `Unavailable` | Service unavailable; retry may succeed without changing the request. |
| Query execution, transaction, driver, protocol, serialization, or persisted-value corruption after storage was reached | `Backend` | Backend failure; do not assume that an unchanged retry is safe. |
| Adapter or Hubuum invariant violation unrelated to native persistence execution | `Internal` | Internal failure; operator or code correction is required. |
| Configured authorization provider cannot answer safely | `AuthorizationUnavailable` | Permission service unavailable; never downgrade to a denial or local-policy fallback. |
| Malformed caller input, oversized input, authentication, permission, rate, or semantic validation failure | The matching specific input or policy kind | Preserve the specific client-facing outcome; do not collapse it into a backend failure. |
| Missing state, conflicting state, or a failed precondition | `NotFound`, `Conflict`, `RevisionConflict`, or `PreconditionFailed` | Preserve the expected domain outcome and any required current revision. |

Native error text remains adapter-private. In particular, a pool checkout
failure is `Unavailable`, while a failed query on an acquired connection is
`Backend`. Corrupt persisted values are also `Backend`. Shared DTO validators
return an unclassified `StorageValidationError`; applications map caller values
to request errors, while adapters map rejected native projections to `Backend`.

### 6. Revision Conflicts Preserve the Current Revision

Optimistic-concurrency failures use `StorageErrorKind::RevisionConflict` and
must carry the positive current `ResourceRevision`. Adapters must not discard,
guess, or stringify this value while translating native errors. The
application projects the same value to its API error so a caller can refresh
or retry against an authoritative revision.

## Selection Requires Behavioral Certification

`hubuum-storage-conformance` supplies the reusable `BackendAuditFixture` and
`verify_backend_audit_contract` runner. For each `StorageBackendKind::ALL`
entry, it verifies:

1. a committed receipt matches the durable event and its exact canonical
   `AuditDocument`;
2. a no-op returns no receipt and appends no event;
3. an injected failure persists neither state nor event;
4. the committed event creates durable fan-out and reaches a recording sink;
   and
5. logical, native-backend, and failure telemetry are observed; and
6. a stale precondition returns the exact current revision without persisting
   the attempted mutation.

The root compatibility registry additionally exercises every semantic
capability group plus service, readiness, and authenticated HTTP behavior. Backend-native
tests remain mandatory for isolation, lock behavior, cancellation, connection
loss, claims, leases, recovery, migrations, and database-specific failure
mechanics.

Only after these checks pass may the application implement its sealed
`CertifiedStorageBackend` marker for the adapter. The marker records a reviewed
certification decision; it is not a substitute for running the tests.

## Maintenance Writes

Imports and restores implement the explicit `ImportStorage` and
`RestoreStorage` capabilities. These workflows preserve or reconstruct durable
state and history, so pretending each imported row is an ordinary user mutation
would be incorrect.

Maintenance is not a general unaudited write API. It exposes only the typed
import and restore state machines, including their validation, provenance,
coordination, durable results, and rollback requirements. Ordinary request,
service, worker, and fixture writes must use audited mutation APIs. Adding a
new maintenance operation requires an explicit contract and review of how its
history is preserved or recorded.

## Backup and Restore Closure

`BackupSnapshotStorage` captures all logical sections from one consistent view.
`StorageBackupSnapshot::try_new` validates section completeness, authoritative
revisions, collection authorization coverage, live/open-history agreement, and
event revision consistency. A history-inclusive capture must fail on missing
or contradictory temporal state; capture must never manufacture history.

`StorageRestoreReplayApply::at_restore_boundary` prepares the complete logical replacement.
With retained history, it preserves the supplied snapshots. Without history,
it establishes one current system-attributed snapshot for each live temporal
resource, retaining its ID, revision, data, and resource timestamps. Temporal
validity starts at the supplied restore boundary, represented at microsecond
precision. Its `create` operation marks entry into the new retained timeline.
Source task audit and terminal delivery provenance is replayed when included in the
backup. Protected task receipt and retention authority remains independent of the
application snapshot; restore cannot replace it with older matching/deletion state.

`RestoreStorage::apply_restore_replay` must persist these prepared rows atomically with
the state replacement, derived-state reset/rebuild scheduling, success event,
and terminal receipt. Adapters map logical rows to their native representation;
they do not reconstruct the history policy. Failure must expose none of the
replacement state or provenance. A successful restore must permit another
history-inclusive backup and restore, including after normal mutations.

The mandatory replay capabilities preserve this contract. A `StorageBackupReplay`
is a private validated spool, and `StorageRestoreReplayApply` prepares baselines
before the transaction. `stage_restore_artifact` atomically persists exact bytes
and metadata; `get_restore_artifact` must verify length and digest and distinguish
an erased terminal stage from a missing active artifact. PostgreSQL uses durable
bounded chunks and validates contiguous ordinals on recovery. Every adapter
implements the replay methods directly, with no materializing fallback.
Common diagnostics wrap every adapter. The memory backend materializes rows only
for its own in-memory replacement state and retains the same atomicity contract.

Every selectable backend must pass the shared
`hubuum-storage-conformance::verify_backup_restore_contract` runner, exercised
by `tests/restore_contract/mod.rs` with both history modes and later mutations.

## Event Retention and External Archives

Retention separates durable database coordination from external archival:

1. `claim_event_retention_batch` durably records one immutable batch ID and
   its exact event documents without deleting them;
2. `EventArchiveSink::archive` runs outside the database transaction and must be
   idempotent for that batch ID; and
3. `complete_event_retention_batch` deletes exactly the claimed events and
   records completion atomically.

The core `execute_event_retention_batch` helper owns this sequence. Adapters
implement only claim and completion and cannot replace the archive-before-purge
ordering.

For lifecycle sources, verify the retained audit scope and rotate the source
generation of every matching slot, including tombstones. Use the original
collection UUID or system scope even for audit-only events. The purge, token
changes and completion receipt must all commit or all roll back. On failure
the original claim remains available for retry. A successful logical restore
discards pending claims and completion receipts with the replaced event
stream. Reused numeric IDs cannot authorize a purge in the restored stream.

An archive failure leaves the claim and events intact. Retrying must return the
same batch ID and documents. Completion is idempotent, but it is valid only
after the caller has durably archived that batch (or deliberately selected a
discard archive). A count mismatch, malformed claimed document, concurrent
maintenance state, or unavailable coordinator is an error; it must never be
reported as a successful empty purge.

## Transactions, Concurrency, and Cancellation

The application may compose existing safe resource primitives through the
opaque `StorageTransaction`. It never receives the native transaction or
connection. Hidden state machines, lock protocols, and consistency rules stay
behind one operation-shaped backend method.

The adapter owns isolation, locking, uniqueness, optimistic revision checks,
claim validation, and serialization when its native transaction cannot safely
run operations concurrently. Snapshot reads must provide the consistency,
visibility, filtering, counting, and paging semantics documented by their
capability rather than combining unrelated observations.

Dropping a future requests cancellation. A backend must not report a successful
commit after its callback returned an error. If native work can continue after
cancellation, the adapter must preserve the externally visible atomicity
contract and document and test that behavior.

## Authorization

Storage supplies neutral facts and enforces local permission queries. The
application selects and evaluates the configured authorization policy. Storage
operations therefore accept neutral visibility, token scope, pre-authorized
identifiers, or narrow bounded authorization callbacks. An adapter must not
import a concrete external policy engine or silently replace it with local
authorization.

Visibility is applied before filtering, counting, paging, aggregation, and
audit projection wherever the owning capability requires it. Authorization
inputs are enforced constraints, not hints.

## Migrations and Schema Ownership

Migrations belong to the adapter that owns the schema. PostgreSQL migrations
live in `crates/hubuum-storage-postgres/migrations`; neither
`hubuum-storage-core` nor the root application owns them.

Diesel supports crate-local migrations. The PostgreSQL adapter embeds them with
`embed_migrations!("migrations")`, resolved relative to that crate, while test
and deployment tooling passes the same directory explicitly with
`--migration-dir`. The adapter build script tracks the directory so embedded
migration inputs rebuild correctly.

Schema changes must preserve the repository's adjacent-release compatibility
policy and update generated schema, migration checks, change classification,
container inputs, and native migration tests as required.

## Packaging and Public API

`hubuum-storage-core` is the experimental public extension surface. It, its
backend-neutral dependencies, and `hubuum-storage-conformance` form the
exact-version [storage adapter SDK](../storage_adapter_sdk.md). They must remain
usable by an out-of-tree adapter without root or adapter-private access.

An external crate can consume the types, implement the traits, and use the
published conformance harness. Method-specific query and collection behavior
is normative and exhaustive. Neutral audit-document construction and
validation by a second complete adapter remain follow-up work. See
[storage query semantics](query-semantics.md) and the
[method contract registry](method-contracts.toml).

`hubuum-storage-postgres` and the root `hubuum` crate are workspace-internal.
The conformance crate is a public development dependency and must not enter
production binaries. PostgreSQL schema, migrations, native clients, and
telemetry types remain in the PostgreSQL adapter rather than leaking into
`hubuum-storage-core`.

## Performance Contract

Relation endpoint-set reads must enforce any supplied
`StorageRelationIdsQuery::max_results()` in their native query before
materializing rows. Apply the bound after endpoint and visibility selection,
with ascending relation IDs; zero produces an empty result. An absent bound
preserves complete results. Typed endpoint IDs do not inherit public
integer-filter list limits. The shared adapter scenarios cover these bounds
for both class and object relation reads.

The semantic guarantees do not prescribe SQL, but they must not conceal
unbounded queries, repeated pool checkout, or accidental per-row work.
Query-budget tests protect representative database shapes. Benchmarks measure
the read boundary, audited mutation dispatch, and construction and consumption
of committed mutation outcomes separately from database round trips.

Returning an audit receipt does not require a follow-up audit read. An adapter
should derive it from the event write in the atomic mutation. Transactional
composition reuses one native connection and unit of work rather than opening
nested transactions for each constituent operation.

## Change Rule

Any storage-boundary change must update, as applicable:

1. the owning trait and DTOs;
2. the `StorageBackend` aggregate and exhaustive application dispatch;
3. every selectable adapter;
4. `semantic-coverage.toml`, `method-contracts.toml`, and shared conformance or
   compatibility scenarios;
5. backend-native consistency and failure tests;
6. this contract and the affected capability or maintainer guide; and
7. changelog, OpenAPI, migrations, CI classification, and container inputs
   when their external contracts are affected.

If these artifacts disagree, the implementation is not complete.

## Grouped archive reads

An independent capture owns its 64 MiB cumulative read allowance. A
retained collection capture can explicitly start a group or join one
at admission. A group shares 64 MiB across every member, execution and
retry. The adapter persists the original root capture UUID and rejects
attempts to attach to another member. A root counts itself once. Each
member also records its own contribution for inspection.

Check the [transaction rules](transactions-and-events.md#history-archive-catalog-and-captured-query-control)
on both original and replacement readers. A successful reservation
survives a lost response, withdrawal and member reclamation. Exhaustion
returns `InputTooLarge` before provider I/O. The service reports
`BudgetLimited` with no row. Missing or stale authority fails closed.
Membership conveys no authorization and makes no completeness claim.

For [version dependencies](../history_archive_reads.md#checking-version-dependencies),
only a grouped, verified collection source can prepare a frame with
nonempty dependencies. Keep its capture at `DependencyIncomplete`.
`can_read_retained(now)` checks whether the frame can be read. The caller
still needs authority, a reservation, verified frame contents and all
required versions before releasing the result. Reject attempts to mark
the individual capture complete. Independent captures and public tasks
keep their existing incomplete outcome.

For [collection path access](../history_archive_reads.md#checking-a-collection-path-before-access),
`HistoryArchiveStorage::validate_history_archive_path` checks one prepared
path or version group in a single snapshot after policy evaluation. Verify the
principal's numeric and stable identities, exact groups, current collection
names and identities, and the parentless root boundary. When the check
includes a local admin query, require membership or a read grant on every
selection, including inherited grants. Preserve the external backend's
decision when local policy is absent.

Check every execution owner, immutable capture, source, group and reader.
All readers must share the same API request binding, including its absence.
A direct reader must still own its original execution and have no
subscription. An enrolled reader must retain its original read horizon.
Reject withdrawal or expiry anywhere. A concurrent debit alone does not
invalidate a path. Return one decision without charging or fetching data.

## Collection timeline access

`capture_history_archive_timeline_batch` accepts at most three retained
collection selections. Budget each at the maximum capture size of 5 MiB
before dispatch, then charge actual encoded input for the next batch.
Only an exact selection has a known interval end. Stop planning at the first
as-of selection and use its observed end to continue the window. Keep a
complete empty point distinct from coverage of an entire interval.

Return the ordered committed pins. On a capacity refusal, return the
committed prefix and separate authorization evidence for the refused point.
Evaluate the live name, all names in the prefix and the refused name in
one policy request. Validate both sets of evidence against those same
principal, group and collection facts before disclosing a limit.
A refusal never yields a page or a cursor. Other failures abort the
window. Batches may observe different primary snapshots, so the final
decision below still checks every pin.

`validate_history_archive_refusal` verifies current authority after policy
evaluation for the live name and any historical name of the refused point.
Compare the exact principal, groups, applicable grants, collection identity,
live name, availability and catalog generation in one snapshot under the
original execution. Check the original deadline again at disclosure. This
also applies to a point read and to a refusal without a saved prefix.

`HistoryArchiveStorage::validate_history_archive_timeline` returns one
decision for a [collection window](../lifecycle_archive_contract.md#internal-collection-timelines).
The caller checks token scope and asks the configured policy provider about
the live name and every captured historical name, including filtered rows.
The adapter then verifies the same principal ID, stable identity, group set,
collection ID, stable identity and current name in one snapshot. With local
policy, require current administrator membership or a current read grant.
With external policy, preserve the provider's decision for those exact facts.

The check borrows the complete catalog and 1 to 1,000 distinct direct
captures under one execution. The encoded inputs together fit 64 MiB.
Verify every pin, even a point that left an interval uncovered. A changed
catalog or capture, including a new reservation, returns `Conflict`.
Missing or changed identity, membership, or name, a pending expiry, or a
missing, enrolled, withdrawn or expired pin returns `NotFound`. A revoked
local read grant returns `PermissionDenied`. Refuse stale execution or
deletion authority. Recheck the earliest cutoff with the adapter clock.
The check returns no payloads, consumes no read allowance and makes no
claim about coverage. See the [snapshot rules](transactions-and-events.md#history-archive-catalog-and-captured-query-control).

`stage_history_archive_timeline` performs the same check under the original
execution and saves a private result once. Enroll all ordered pins, including
omitted rows, or leave every pin and capacity counter unchanged. Charge
32 bytes per member, the bounded header on member zero and each selected
archived row to its source capture. Reuse hot input. Apply the per-capture
and aggregate staging limits before committing. Recheck any durable task
lease at commit, even if the worker has yet to observe cancellation.
Reclaim each charge with its capture. Withdrawing or losing one member
invalidates the whole result.

`load_history_archive_timeline` requires the original principal and a live
reader in the same application, deletion and history epoch. An unknown
request or another principal yields no snapshot. Check the complete ordinal
sequence and restore via `HistoryArchiveTimelineFragments::restore` with the
current catalog. Reject changes to the request, original bindings, input,
debits, selection or result. Preserve the earliest source expiry. This read
grants no access to the caller. Before disclosure, apply current policy and
validate the exact enrolled set via `HistoryArchiveTimelineSources::check`.
A new reader can neither issue work on the original permit nor replace a pin.

## Task identity

With a known UUID, compare the authorized task generation and numeric ID in
the same snapshot as the output or child rows and total. A missing or different
UUID returns `StorageTaskOutputLookup::Missing` for export and backup output,
including expiry checks, or `NotFound` for task events and import results.
Recheck `StorageTaskCancellationRequest::identity()` when present while holding
the task write lock. On mismatch return `NotFound` before mutation, event
creation or an idempotent success. Keep checking kind and owner. Acknowledgement
already checks the entire review target under lock.

## Task lifecycle search

`StorageTaskListQuery::searching` attaches a validated `StorageTaskSearch`.
Adapters must read `search()` before consuming the query with `into_parts()`;
the latter keeps its existing signature. Apply every search predicate before
counts, sorting, limits, and cursors, alongside submitter and excluded-kind
restrictions. The PostgreSQL adapter uses the same predicates for rows and
counts within its existing read snapshot.

Kinds and statuses are OR sets; different predicates combine with AND.
`TaskTimeRange` uses inclusive lower and exclusive upper bounds, excludes null
timestamps when bounded, and rejects reversed or empty intervals. Terminal
selection includes all four terminal states, including partial success and
cancellation. Trace identifiers are normalized to lowercase. Absent trace links
and terminal reasons do not match their corresponding predicates.

Task discovery adds a storage SDK obligation: preserve the private-fielded,
versioned `StorageTaskMetadata` on creation, completion, redaction and backup
round trips. Validate persisted JSON once with `from_persisted`. Preserve unknown
historical facts and update output summaries in the fenced finalization
transaction. Artifact purge must not erase them.

Include archive queries in output state filters.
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

## Protected task receipts and retention

`TaskRetentionStorage` is mandatory for every complete backend. Its canonical
authority uses stable identities, validated private-field records and a revision
separate from deployment-wide deletion fences. Task creation returns a typed
submission outcome; keyed work cannot be claimed until the exact admission
generation is independently protected and atomically activated. Recognized
duplicates never repeat capacity or approval consumption.

Adapters implement both task-detail and expired-output scopes, immutable bounded
manifest selection, physical row/byte accounting, child-write fencing, holds,
available-output and dependency blockers, and exact completion recording. They
preserve captured audit identities and prospective policy/deadline anchors in
logical backups. A snapshot acquired before a purge intent may finish; later
scoped reads observe its restrictions.

Recovery preserves still-applicable receipts and full-lineage purge decisions,
settles old nonterminal tasks conservatively, and requires composite exact
reapplication before exposure release. See [task retention](../task_retention.md)
for deadlines, bounds, activation, independent checkpoint semantics and errors.

## External interaction authentication

`AuthenticateExternal` carries either verified external login evidence or fresh
OIDC approval evidence. The adapter checks the complete interaction binding,
claim lease, purpose, immutable provider UUID/scope/kind/namespace and current
configuration revision before identity writes. PostgreSQL acquires the identity
serialization lock before the actor/principal lock on both paths. Cancellation,
expired claims, callback replay or mismatched proof authority cannot provision or
reconcile a principal. Recheck the claim after synchronization; expiry during
lock waits or writes must roll back every identity and membership change.

Resolve principals by immutable scope and subject, never by profile name/email.
Admission is checked under the identity lock, including for existing allowlisted
identities. Fresh approvals require the resolved principal to be the existing
actor and never provision. Concurrent absent-row provisioning is serialized;
unique constraints remain authoritative. Identity changes, provider-owned group
sources, audit records and interaction progress share one transaction.

An upstream observation cannot overwrite a newer successful observation or undo
a later definitive rejection. A rejection invalidates pending login evidence,
sessions and tokens. A later interactive sign-in can establish new evidence but
cannot revive old bearer credentials or operation approvals.

Membership reconciliation removes only sources owned by the selected provider
scope. Independent manual/other-provider grants survive, including grants restored
from backup. Authoritative empty sets remove owning sources; local-only evidence
preserves sources. Provider groups are namespaced and confer no implicit local
administrator privilege.

Browser session completion requires an audit subject resolved through the
application's selected authorization policy after synchronization. Bind it to the
stored authenticated principal, scope, provider and profile; only administrator
status may differ. Missing or mismatched snapshots cannot issue a session. This
event snapshot does not grant authority or replace request-time authorization.
Local/LDAP completion retains its existing password-authentication snapshot.

Fresh approval includes signed authentication time and the exact persisted
interaction start. The existing atomic completion path rechecks the original
actor/token and operation and consumes the interaction once. OAuth without fresh
authentication capability cannot substitute password or ordinary login evidence.
