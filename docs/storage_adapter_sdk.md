# Storage Adapter SDK Compatibility

The experimental storage SDK in this edition is `0.11.0`. Adapter authors
upgrading from Hubuum v0.0.24 should follow the
[0.7 to 0.11 upgrade](#upgrading-from-07-to-011).

## Supported Crate Graph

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
| `hubuum-storage-core` | Complete capability traits, DTOs, errors, transactions, and aggregate | Default only |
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
- Project `StorageTaskControl::acknowledged_at` on every read. Apply
  `StorageTaskSearch::acknowledged` before counting, seeking or limiting.
  Preserve the nullable timestamp in terminal task history across restores.
- Implement `acknowledge_tasks` for the authorized `StorageTaskReview` values
  obtained through `StorageTask::review_target`. Recheck identity, submitter,
  kind and finish time atomically. Return `Conflict` for a missing or changed
  target. Keep the first acknowledgement, preserve lifecycle timestamps and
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

The SDK has three additive optional features.

- `hubuum-schema-diagnostics/openapi` adds Utoipa schemas for diagnostics.
- `hubuum-domain/openapi` adds Utoipa schema implementations and enables
  `hubuum-schema-diagnostics/openapi`.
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
- `hubuum-domain`: `EventDeliveryStatus`, `JsonPatchErrorKind`,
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

Update all ten SDK dependencies to exactly `0.7.0` together. This is a breaking
supported Rust crate change: `OperationalStorage` now requires
`RuntimeSettingsStorage`. Implement `load_runtime_settings`,
`update_runtime_settings`, and `list_runtime_settings_changes`; an adapter cannot
substitute empty or unsupported implementations.

Return complete snapshots for all four settings groups. Persist each assignment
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

For the experimental Apple profile, check
`StorageAdmittedExternalIdentity::previous_apple_principal` during both login
and renewal. If present, load that principal's display name and email within
the same transaction and pass them to `synchronization_with_previous_profile`.
This preserves the first name supplied at authorization and the last signed
email when Apple omits them. Never use either field to identify the principal.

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
