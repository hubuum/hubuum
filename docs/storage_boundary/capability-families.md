# Storage Semantic Capability Groups

This document maps the complete storage contract. It is the quickest way to
answer three questions:

1. Which trait owns an operation?
2. Which other capabilities supply its inputs or consume its results?
3. Which semantics must every selectable backend preserve?

For normative guarantees, see the [storage contract](contract.md). For
implementation steps, see the [backend author guide](backend-author-guide.md).
For source locations, see the [maintainer guide](maintainer-guide.md).

## How Groups, Family Bounds, and Traits Relate

An **operation trait** is the Rust interface that makes an observed logical
storage operation available. Its canonical capability key removes the
`Storage` suffix and converts the remaining singular trait stem to snake case:
`CollectionStorage` is `collection`, and `TaskQueueStorage` is `task_queue`.
These same keys are used by `StorageCapability` and logical storage metrics.
`ExecutionStorage` is the deliberate exception: its methods establish the
scope inherited by observed operations and therefore do not emit their own
logical storage observation or capability label.

A **semantic capability group** is a documentation grouping for related traits
and semantics. Group keys such as `domain_lifecycle` and `catalog_queries` are
not operation-trait keys or metric labels. `hubuum_storage_core::capabilities`
exposes broader discovery modules for resources, identity, queries, workflows,
events, and operational capabilities;
the detailed groups below are not a one-to-one module map. Neither form
represents separately versioned or negotiable runtime features.

Each discovery module reexports one method-free family bound with the matching
singular name: `ResourceStorage`, `IdentityStorage`, `QueryStorage`,
`WorkflowStorage`, `EventStorage`, or `OperationalStorage`. These bounds are
convenient views over the operation traits, not additional implementation
interfaces. Computed-field lifecycle belongs to `WorkflowStorage`; computed
object projection belongs to `QueryStorage`.

Persistence ports use the suffix `Storage`: for example,
`CollectionStorage`, `CatalogStorage`, `EventRetentionStorage`, and
`ExecutionStorage`. Collaborators that are not backend capabilities use role
names such as `EventArchiveSink`, `StorageObserver`, `StorageTransaction`, and
`ObjectAggregateAuthorizer`. Backend names come from the application registry
rather than a second adapter identity trait.

`StorageBackend` aggregates every required trait. An adapter implements that
aggregate explicitly when it is ready to be selectable. Rust checks all
supertrait requirements at compile time, and the composition registry controls
which complete implementations administrators can select.

```text
StorageBackend
|
|-- foundation
|   |-- domain lifecycle
|   |-- audited transaction composition
|   `-- identity and authorization data
|
|-- read models
|   |-- catalog queries
|   |-- computed object queries
|   |-- object aggregates
|   |-- relation queries
|   |-- temporal history
|   |-- inventory queries
|   `-- unified search
|
|-- workflows
|   |-- remote targets
|   |-- computed-field lifecycle
|   |-- task queue
|   |-- task capacity
|   |-- synchronous request admission
|   |-- task execution
|   |-- backup snapshots
|   |-- restores
|   |-- imports
|   |-- export queries
|   `-- export-template lifecycle
|
`-- event and operational control
    |-- event administration
    |-- runtime settings
    `-- operational state and execution
```

The tree groups responsibilities; it is not a runtime call graph. The important
runtime relationships are shown next.

## Runtime Relationships

```text
identity + authorization
          |
          v
visibility for catalog, computed reads, aggregates,
relations, history, unified search, exports, and events

lifecycle and workflow mutations
          |
          v
atomic audit events -> fan-out -> delivery -> retention

safe lifecycle primitives -> TransactionStorage -> one atomic unit of work

task queue -> task execution
     |            |
     `------------+--> imports, exports, backups, remote calls,
                        restores, and computed-field rebuilds

ExecutionStorage wraps calls from requests and workers
          |
          v
call-site attribution, mutation provenance, revision preconditions
```

These relationships do not permit one capability to reach through another and
recover its backend. The application composes use cases; the backend implements
the atomic operations each use case requires.

## Foundation Groups

### `domain_lifecycle`

Required traits:

- `TransactionStorage`;
- `CollectionStorage`, `ClassStorage`, and `ObjectStorage`; and
- `ClassRelationStorage` and `ObjectRelationStorage`.

This group owns collection, class, object, and relation resolution and
mutation. Implementations own locking, hierarchy maintenance, JSON validation
coordination, relation cardinality, cascades, initial grants, revisions, and
atomic lifecycle events.

`TransactionStorage` composes safe lifecycle primitives without exposing a
native transaction. Its `StorageTransaction` accessors return crate-owned
operation types for collections, classes, class relations, objects, and object
relations. Transaction-scoped mutations inherit one required `EventContext`,
so state and audit events commit or roll back together.

The resource traits also include validation and bulk lookup. Every ordinary
mutation requires audit context and returns an explicit mutation outcome.
Imports and restores implement their explicit `ImportStorage` and
`RestoreStorage` capabilities; fixture compatibility helpers use system attribution. See
[transactions and side effects](transactions-and-events.md).

These are operation-shaped capabilities, not table repositories. A backend
decides how each operation is implemented and never exposes rows, connections,
or a query builder.

### `query_usage`

Required trait: `QueryUsageStorage`.

Owns bounded class-scoped query intent and audited, revision-checked declaration
creation, replacement, and deletion. Both adapters preserve declarations across
backup and restore, reassess them against the active schema, and remove them with
their class or collection. Declarations do not change query semantics or promise
a particular physical index.

Query observation enablement is a runtime setting owned by
`RuntimeSettingsStorage`.

### `identity_and_authorization_data`

Required traits:

- `AuthenticationStorage`;
- `LocalIdentityCredentialStorage`, `IdentityScopeStorage`, `GroupMembershipStorage`,
  `ServiceAccountStorage`, `ExternalIdentityStorage`, `UserStorage`, and
  `TokenStorage`;
- `AuthorizationDataStorage` and `CollectionAuthorizationQueryStorage`; and
- `GroupStorage` and `PrincipalStorage`.

This group owns authentication projections, identity scopes, humans, service
accounts, tokens, groups, memberships, local grants, authorization facts, and
the candidate or snapshot data required by external policy engines.

Resource ownership follows the trait name: `GroupStorage` owns group listing
and lifecycle, `TokenStorage` owns retained-token listing and lifecycle, and
`GroupMembershipStorage` owns only principal/group membership facts. This
keeps point, list, and mutation methods for one resource on the same trait.

The application still owns token-policy interpretation, administrator policy,
external policy evaluation, public authorization resources, and conversion to
`ApiError`. Storage owns consistent facts and atomic local-grant mutations.

| Surface | Responsibility | Representative operations |
| --- | --- | --- |
| `AuthorizationDataStorage` facts | Principal membership, resource facts, bounded policy-engine candidate pages, and explicitly bounded complete inputs | `get_authorization_principal`, `list_authorization_objects`, `load_authorization_collection_candidates` |
| `AuthorizationDataStorage` decisions | Built-in local-policy checks over one or more collections | `authorize_local_collection`, `list_local_authorized_collections` |
| `AuthorizationDataStorage` grants | Revisioned local-grant reads, mutations, and policy snapshots | `get_local_collection_permission_set`, `apply_local_collection_grant`, `get_authorization_policy_snapshot` |
| `CollectionAuthorizationQueryStorage` | Legacy and administration projections for direct, inherited, effective, visible, and paged permissions | `list_visible_collections`, `list_effective_principal_collection_permissions`, `list_groups_with_collection_permission` |

The two authorization traits therefore differ by consumer and responsibility,
not by whether both mention collections. Policy evaluation and local-grant
persistence use `AuthorizationDataStorage`; collection-oriented legacy and
administration reads use `CollectionAuthorizationQueryStorage`.

Authorization results feed almost every permission-scoped read group. Those
read contracts accept backend-neutral visibility descriptors or already
authorized identifiers; they do not import a concrete permission backend.

## Read-Model Groups

### `catalog_queries`

Required trait: `CatalogStorage`.

Owns permission-aware, filterable, cursor-paged collection, class, and object
lists with optional exact totals. The application owns public cursor encoding
and external-policy post-authorization. Delegated collection lists traverse
bounded storage pages, authorize before public paging, retain only one response
page plus look-ahead, and scan all pages only when an exact total is requested.

### `computed_object_queries`

Required trait: `ComputedObjectStorage`.

Owns computed filtering, sorting, exact counts, cursor snapshots, and computed
value enrichment. It consumes definitions and materialized values managed by
the computed-fields group.

### `object_aggregates`

Required trait: `ObjectAggregateStorage`.

Owns permission-scoped grouping, computed values, numeric measures, exact group
counts, and stable cursors. With an external policy engine, the backend retains
bounded candidate paging and accumulation while an application-owned
`ObjectAggregateAuthorizer` returns decisions over neutral candidates.

### `relation_queries`

Required trait: `RelationQueryStorage`.

Owns relation lists and counts, endpoint-set queries, bounded frontier reads,
related-class and related-object graphs, and multi-root expansion for exports.
It must preserve documented direction, path, exclusion, limit, and
alternative-path semantics. `StorageRelationIdsQuery::max_results()` is an
optional bound on rows materialized by class touching/between and object
between queries. Apply it in the native read after endpoint selection and
visibility, preserving ascending relation IDs; zero returns no rows and
`None` retains complete results. ID sets are typed inputs and must not be
restricted by public integer-filter list limits.

### `logical_identity`

Required trait: `LogicalIdentityStorage` in `QueryStorage`.

Resolve a typed resource, principal, task, historical entry or schema revision
inside the selected backend. Return private-field `StorageIdentityEvidence` with
its immutable subject identity and captured dependencies. An unresolved legacy
reference remains unresolved; current integer matches cannot establish identity.
Missing targets return `NotFound`. The common observer records this operation
under the `logical_identity` capability.

### `temporal_history`

Required traits: `HistoryStorage` and `HistoryArchiveStorage`.

`HistoryArchiveStorage` owns the bounded persisted collection archive catalog,
original-selection generation pins, captured hot input, and cumulative read-work
reservations. It requires an original registered Legacy runtime and application
permit. Source copies remain required; public archive tasks and API activation
are disabled. See [archive read limits](../history_archive_reads.md).

Owns revision-filtered pages and point-in-time reads for collections, classes,
objects, export templates, and remote targets. Visibility applies before
filtering, counting, and paging. Provenance-name resolution is batched by captured principal UUID. A missing or
unresolved UUID cannot fall back to a current integer ID.

`list_object_history_by_name` matches the stored class ID and exact historical
name across identities. `StorageObjectHistoryNameQuery` validates query fields
and normalizes the default descending history-ID order and missing tie-breaker;
its collection scope applies to both the historical snapshot and the current
object, even when it has moved to another class. Only `include_deleted` admits
identities absent from the live object store, without requiring a live replacement. Historical names never
select whole lifetimes. Apply revision filters, stable history-ID tie-breakers,
cursors, and optional totals before returning a bounded page. The application
additionally checks current and historical resource attributes and scoped tokens
in bounded authorization batches. PostgreSQL uses the class/name/history-ID index;
memory retains only the requested page's candidate keys and full snapshots.

`list_class_objects_as_of` consumes a validated, bounded
`StorageClassObjectsAsOfQuery`. Select at most one effective non-deletion version
per object using the historical class and half-open validity interval, including
full timestamp precision. Apply revision filters to that version only. Current
live identity and historical collection visibility both apply; a class change
must still authorize the actual current object. Missing live identities require
`include_deleted`. Count and pagination must share a read snapshot. Ordering,
integer cursor values and optional totals follow object history, and adapters
must bound retained result state before cloning full snapshots. Retained rows
provide no evidence of complete historical coverage.

`list_relation_history` consumes `StorageRelationHistoryQuery`, selecting direct
class or object edges as changes or at an instant. Order by unique history ID,
apply half-open non-deletion validity for as-of queries, and return bounded pages
with optional candidate totals. Hydrate only lightweight endpoint context from
the same instant in a bounded batch; missing retained context stays absent.
`StorageRelationHistoryEntry` proves endpoint identity and effective validity.
Application authorization checks current and historical edges and endpoints
before exposing rows, totals or cursors, including deleted-history restrictions.
PostgreSQL retains native index-seek and constant-query-count regression coverage.

`get_computed_field_history` selects one complete shared definition set by class
and instant. Its proof wrapper preserves the half-open interval and exact
revision identities; absence is distinct from a known empty set. The bounded
catalog contains at most 32 fields and never personal definitions or actor data.
Current and historical object/class authorization belongs to the application.
Adapters record shared changes atomically, preserve history through deletion
and backup/restore, and do not repair live computation state during reads.

### `inventory_queries`

Required trait: `InventoryStorage`.

Owns one consistent administrative snapshot of collection, class, object, and
per-class object counts. Callers must not assemble the snapshot from separately
timed reads.

### `unified_search`

Required trait: `UnifiedSearchStorage`.

Owns ranked collection, class, and object search with stable per-kind cursors
and token visibility pushdown. Each operation returns a validated bounded
candidate page whose rows carry adapter-owned ranking cursors. Delegated policy
evaluation can therefore authorize successive pages without reconstructing
native rank or retaining the complete match set. The three projections form
one capability.

## Workflow Groups

### `computed_fields`

Required trait: `ComputedFieldStorage`.

Owns shared and personal definition lifecycle, per-class computation state,
rebuild scheduling, and rebuild execution under a task lease. Definition
mutations and audit events are atomic. A stale worker must not commit a rebuild
after losing its claim.

### `schema_evolution`

Required trait: `SchemaEvolutionStorage`.

Owns immutable schema revisions, explicit activation, population-fenced impact
proofs, object compliance projections, and resumable validation checkpoints.
Impact checkpoints retain the immutable baseline, disjoint before/after counts,
and the count of separately persisted findings. `get_schema_work` returns this
bounded checkpoint; `get_schema_work_report` assembles all mismatched object IDs
grouped by their first failure from one consistent checkpoint/findings snapshot.
Every batch appends only its new findings, atomically with its checkpoint, without
reading or rewriting accumulated findings. Report assembly uses a hash index for
grouping so its work grows linearly with the findings.
Findings may also retain bounded diagnostics, the inspected object revision,
and its inspection time. Legacy findings remain readable without inventing
missing details. `save_schema_repair_report` stores a complete rendering under
the source impact task, rechecking the authorized class collection; it replaces
only the prior rendering. `get_schema_repair_report` returns that artifact
without consulting live object data or rerunning validation.
`get_schema_impact_boundary` reads current
schema identities, target lifecycle, and population epoch without scanning
objects, so report polling can recompute readiness at constant query cost.
Every backend atomically commits evidence, progress and audit/outbox events.
Task failure also marks its schema checkpoint `failed` and releases its active
work slot in the same transaction, retaining committed findings. Schema provenance
uses UTC microsecond precision in live records and embedded history snapshots.
The class collection used for authorization is rechecked at mutation time.
See [schema evolution](../schema_evolution.md) for activation and recovery rules.

### `remote_targets`

Required trait: `RemoteTargetStorage`.

Owns point and list reads, atomic audited create/update/delete operations, and
invocation provenance. Transport configuration crosses the boundary only in
redacted-debug DTOs. The application owns template and policy validation plus
the actual outbound call.

### `task_queue`

Required trait: `TaskQueueStorage`.

Owns idempotent submission under shared admission policy, access facts, task pages,
events, import results, and retained export and backup outputs. It is the
application-facing history of work, not the worker lease state machine.
Task pages must honor the carrier's `excluded_kind` before counting or applying
pagination. Generic schema task reports require unscoped administrator access;
initiator attribution and ordinary task ownership do not grant report access.
Return the task's known logical UUID in `StorageTask::identity` from the same
record as the integer ID and status. Legacy unresolved correspondence yields
`None`. Apply `StorageTaskSearch::identity` during selection, including for
the total count, under the same visibility and retention rules as the task page.
Projected total, processed, succeeded, failed, and attempt counters are
nonnegative. Projected creation, update, start, finish, redaction, and deletion
timestamps must form a non-reversed chronology. An adapter reports violations
in persisted rows as `Backend` corruption. Queued projections have no start,
finish, or lease; validating and running projections have a start and lease but
no finish; terminal projections have a finish and no lease. Cancellation may
happen before a task is claimed, so a cancelled projection need not have a
start. A waiting projection has a start, pinned deadline, bounded checkpoint,
and no execution lease or finish. Resumed queued export/backup tasks retain
their original start, checkpoint, and deadline. Retained export outputs contain
exactly one JSON or text representation and a nonnegative warning count.
Retained backup outputs carry a canonical lowercase SHA-256 digest, and full
outputs require their stored size and digest to match the document.

### `task_capacity`

Required trait: `TaskCapacityStorage`.

Owns first-writer policy initialization, revision-checked policy replacement,
and authoritative policy and accounting snapshots. Validated policy values
cross the boundary through private-field types. Every backend atomically
enforces deployment, principal, kind, collection, and internal repair limits
when admitting and claiming work. Recognized duplicates consume no additional
reservation; reduced limits allow existing work to drain.

Logical reservations, execution occupancy, resident bytes, and cumulative work
are distinct dimensions. Restore preserves control policy and cumulative work,
invalidates obsolete occupancy, and reconciles current task identities before
admission resumes. Unknown identity or incomplete reconciliation fails closed.
The application supplies administrator authorization and common observations;
adapter errors retain a bounded capacity rejection reason. See
[task admission](../task_admission.md) for ownership and reconciliation rules.

### `api_request_admission`

Required trait: `ApiRequestAdmissionStorage`.

Owns authoritative revision-bound request policy, atomic deployment/principal
occupancy and exact-owner settlement. Every physical HTTP attempt is charged
independently of durable task idempotency. `StorageApiRequestPermit` snapshots
finite limits and accompanies productive storage execution; nested scopes retain
the original owner. Settlement fences new work and waits for issued work before
releasing occupancy. Expired unsettled owners remain charged. Policy reductions
drain admitted requests; logical restore preserves policy/cumulative charges and
fences obsolete application incarnations.

This is the partial occupancy/fencing slice of #521. Request-wide H5
candidate/source-byte accounting and hard-heap acceptance remain required.
See [expensive request admission](../api_request_admission.md).

### `task_execution`

Required trait: `TaskExecutionStorage`.

Owns claims, lease renewal and recovery, claim-checked events and state
changes, atomic completion artifacts, failure accounting, and output
retention. Claims are opaque tokens that callers can only return to the
backend.

`wait_task` atomically checkpoints an uncommitted export/backup claim and releases
execution while preserving logical admission and resident bytes. `resume_task`
consumes the matching opaque wait token once and queues the same task for an
ordinary fresh claim. Waiting is distinct from an expired lease. Cancellation,
principal disablement, and original-deadline recovery settle a wait without
reacquiring execution; stale notifications cannot mutate it. The application
observes both operations through the task-execution capability. See the
[durable-wait contract](../task_admission.md#durable-waiting-foundation).

A claim is valid only when its task projection is active (`validating` or
`running`), carries a lease expiry, and has the same task ID as its opaque
lease. `update_task_state` accepts only active updates. `complete_task` accepts
only terminal updates (`succeeded`, `failed`, `partially_succeeded`, or
`cancelled`) and exactly this task-kind/artifact matrix:

| Task kind | Required completion artifact |
| --- | --- |
| `import` | None |
| `reindex` | None |
| `schema_validation` | None |
| `schema_profiling` | Schema profile artifact |
| `export` | Export artifact |
| `backup` | Backup artifact |
| `remote_call` | Remote-call artifact |
| `history_expiry` | None for a finished empty pass; an admitted batch must remain pending |

The completion DTO validates the matrix before adapter dispatch. The adapter
must additionally verify that the DTO's declared task kind matches the claimed
persisted task; it must reject a mismatch as `InvalidInput` without consuming
the claim.

`get_schema_profile_output` returns a bounded JSON report or distinguishes
missing output from expired output. `purge_expired_schema_profile_outputs`
removes only expired artifacts and preserves retained task output metadata.
Publish profiling artifacts with successful fenced completion only; cancellation,
deadline expiry, and lease loss must not publish them. Profiling artifacts are
transient and excluded from backup documents and cleared during restore.

### `backup_snapshots`

Required trait: `BackupSnapshotStorage`.

Owns a consistent projection of live state into the canonical backup sections,
with optional history. The application owns document metadata, serialization,
hashing, and retained task artifacts.

### `restores`

Required trait: `RestoreStorage`.

Owns durable artifact staging, compare-and-set lifecycle transitions, global
drain coordination, rollback-safe state replacement, provenance, cleanup, and
recovery. The application validates and decodes the backup document; the
backend owns destructive transactional application.

### `imports`

Required trait: `ImportStorage`.

Owns planning lookups, rollback-only preflight, strict atomic application,
best-effort per-item application, reference resolution, and durable result
recording. The application supplies an exhaustive typed plan, resolves public
defaults and final overwrite values, and owns validation, authorization, and
collision policy. Adapters receive concrete execution policy, identity scopes,
schema-validation state, and permission replacement behavior.

### `export_queries`

Required trait: `ExecutionStorage` with a `StorageExecutionScope` query-budget
override.

Owns a backend-enforced, optional non-zero query budget around each export read
stage. The application specifies a logical budget, not a database timeout
primitive. PostgreSQL currently implements it with transaction-local
`statement_timeout` that cannot leak through pool reuse.

### `export_template_lifecycle`

Required trait: `ExportTemplateStorage`.

Owns point and scoped list reads, collection-source discovery, and atomic
audited lifecycle writes. The application owns template syntax, query,
source-composition, class-binding, permission, and API PATCH validation.

## Event and Operational Groups

### `event_administration`

Required traits:

- `AuditEventStorage`;
- `EventConfigurationStorage`; and
- `EventDeliveryAdministrationStorage`.

This group owns visibility-scoped audit reads, sink and subscription
lifecycle, and claim-free delivery inspection, retry, and dead-letter actions.
Sink and subscription mutations include their lifecycle events atomically.

### `operational`

Required traits:

- `MetricsStorage` and `OperationalStateStorage`;
- `DeletionControlStorage` and `HistoryLifecycleStorage`;
- `EventDeliveryWorkerStorage`, `EventFanoutStorage`, `EventHealthStorage`, and
  `EventRetentionStorage`;
- `RuntimeSettingsStorage`;
- `TokenRetentionStorage`; and
- `ExecutionStorage`.

This group owns probes and administrative snapshots, logical metrics inputs,
shared runtime settings, retention, worker claims and acknowledgements, and the
execution context applied across requests and workers.

`RuntimeSettingsStorage` persists one revisioned record for every runtime
settings group, plus an append-only audit trail. Updates are revision-checked
and commit the new value with its audit record. Loads return a complete
snapshot, never a partial one. Values cross the boundary as validated group
types; adapters may persist them as JSON documents. Settings and audit records
are deployment configuration: they survive logical restores, and portable
backups exclude them. Native memory instances remain independent process-local
stores. Candidates are separate, short-lived verification state with credential
ownership and bounded admission. Every adapter implements atomic approved
activation and offline recovery, preserves immutable provider namespaces, fences
external login completion by revision, and discards candidates on restore.
`WorkerNotificationProvider` is an
optional application-composition provider: adapters may implement it for
lower-latency wake-ups, but it is not part of `StorageBackend`.

`DeletionControlStorage` owns read-only runtime authority reads, privileged
capture, and exact-predecessor transitions for protected deletion authority.
Recovery may advance several revisions while preserving all newer local decisions.
Maintenance/readiness and worker claims enforce `RecoveryQuarantine` whenever
retained intents remain. Logical replacement must preserve these records
and reject retained intents until restriction reapplication is implemented.
The application owns independent checkpoint publication and recovery evidence;
see the [deletion recovery foundation](../deletion_recovery.md) for its durability
contract and activation gates.

`HistoryLifecycleStorage` owns bounded identity-only policy inspection and
exact-predecessor policy/hold/review transitions. Capture includes the adapter
clock and application/deletion/history fences. Commit appends canonical audit
atomically; recovery preserves every retained policy and hold transition and is
quarantine-only. Logical replacement preserves this authority and invalidates
issued previews through the application incarnation. Independent publication is
an application responsibility; a commit does not authorize physical expiry.
See [history retention](../history_retention.md) for activation and evidence gaps.

Queue and gauge snapshots correlate optional oldest/last timestamps with their
counts. A positive queued, active, due, pending, or terminal count requires the
matching timestamp; a zero count forbids one. Task gauge ages cover every task
kind exactly once, and computed-object projections exactly match distinct rows
in their enclosing page.

Common logical observation is reported through application-owned
`StorageObserver`. An adapter may also define native telemetry for pool,
transaction, and query mechanics. Production composition supplies both; a
no-op implementation is an explicit test, benchmark, or one-shot tool opt-out.

Event workers form a pipeline:

```text
audited mutation
      |
      v
EventFanoutStorage -> durable deliveries -> EventDeliveryWorkerStorage
                                              |
                                              v
                                      external transport

execute_event_retention_batch -> EventRetentionStorage claim/complete + EventArchiveSink
optional WorkerNotificationProvider wakes workers without exposing native listeners
```

`ExecutionStorage` is cross-cutting. One composable `StorageExecutionScope`
carries bounded call-site attribution, mutation provenance, revision
preconditions, and optional query budgets. `run_in_scope` supports task-local
work; `run_in_scope_send` is the explicit `Send` form. An absent override
inherits its surrounding value, while a present `None` deliberately clears
one. The adapter translates the scope into its native mechanism; callers never
select task locals, session variables, or transaction settings.

Retention uses durable claim/archive/complete coordination. The core
`execute_event_retention_batch` helper owns that ordering so adapters cannot
override it. Archive calls run outside the database transaction and are
idempotent by batch ID. Failed archives preserve the exact claim and source
events for retry; completion deletes exactly that claim and is itself
idempotent.

## Changing a Semantic Capability Group

Traits and crate versions are the compatibility mechanism for statically linked
adapters. Do not add a parallel contract version, runtime capability
negotiation, or a dynamic plugin ABI. A backend may live in another repository,
but the application selects and links it at compile time.

When a semantic capability group changes, update all of the following together:

1. The owning trait and `StorageBackend` when the aggregate changes.
2. Common dispatch and observation in `StorageHandle`.
3. Every selectable adapter.
4. The shared compatibility behavior.
5. Backend-native tests where consistency or failure mechanics change.
6. `semantic-coverage.toml`, including exact methods, tracked variants, and
   shared or native scenario evidence.
7. `method-contracts.toml` when a page, candidate, batch, or complete read is
   added or changed.
8. This document and any sanitized administrator settings affected by the
   change.

Query observation control notifications are wake-up hints for the shared override.
`WorkerNotificationProvider` accepts a boxed callback so each process can refresh
its own collector. Providers invoke it on registration/reconnection and changes;
periodic reads remain the recovery path if notification delivery is interrupted.

## Verified artifacts

Required traits: `ArtifactStore` and `TaskArtifactStore`. Every selectable adapter
must implement bounded staging, sealing, independent reads, fenced publication,
and idempotent cleanup. `bind_task` admits physical reservations against the exact
stable task identity and live lease. Task-owned `publish` calls are rejected;
`complete_task` consumes the verification proof in the same atomic operation as
output metadata and terminal status. Restore copies portable frames into fresh
identities and preserves all pre-existing physical obligations.

The [artifact contract](../artifact_staging.md) defines wire integrity, spool
lifetime, finite limits, retained-reader compatibility, and cleanup accounting.

### `task_retention`

Required trait: `TaskRetentionStorage`, within the workflow family.

Owns protected receipt authority, immutable prospective policies, holds, bounded
backfill and expiry selection, scoped task/output purge manifests, composite
checkpoint capture and recovery reapplication. Runtime creation, duplicate lookup
and exact admission activation remain on `TaskQueueStorage`. All selected
backends implement the complete contract; see [task retention](../task_retention.md).
