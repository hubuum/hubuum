# Transactions and Side Effects

Hubuum exposes a backend-neutral unit of work for application workflows that
need to compose resource operations atomically. It does not expose a database
connection, a Diesel transaction, or a general query interface.

This is a mandatory part of every selectable `StorageBackend`.
The normative six-part guarantee is defined in the
[storage contract](contract.md); this guide expands its transaction and event
semantics.

## The Shape

```text
TransactionStorage::with_transaction(EventContext, callback)
                            |
                            v
                  opaque StorageTransaction
             /          /       |       \          \
  collections()  classes()  objects()  class_relations()  object_relations()
             \          \       |       /          /
                            v
              one backend-native transaction
                            |
                  commit `Ok` / roll back `Err`
```

The accessors return crate-owned operation types with inherent methods. This
makes operations discoverable in an editor without creating a mirrored set of
`TxCollectionStorage`, `TxClassStorage`, and similar traits.

A callback must compose through the transaction passed to it. Starting another
unit of work through the outer storage handle creates an independent native
transaction and is unsupported; with a bounded pool it can also deadlock while
waiting for a second connection.

The ordinary lifecycle traits remain the implementation contract underneath
those types. An adapter therefore implements each resource semantic once and
provides a connection-scoped execution path for its transaction object.

## When to Compose and When to Add an Operation

Use a unit of work when application logic needs to combine already-safe
resource primitives and the combination has no hidden backend invariant. For
example, creating two objects and a relation between them is a natural
composition.

Add or retain one operation-shaped trait method when the backend must own a
state machine, lock protocol, specialized query, or consistency rule. Examples
include:

- task claims, completion artifacts, and lease-checked transitions;
- restore application and recovery;
- strict and best-effort import execution;
- computed rebuilds guarded by a live task claim;
- permission mutation with owner-revision advancement; and
- event delivery, retention, and worker coordination.

The decision is semantic, not based on the number of SQL statements.

```text
Can the use case be expressed entirely with existing safe resource operations?
            |                                      |
           yes                                    no
            |                                      |
 use StorageTransaction             add an operation-shaped capability

Does the backend need to keep a hidden invariant across the whole operation?
            |                                      |
           no                                     yes
            |                                      |
 composition remains valid           keep the invariant in one backend call
```

This keeps the trait boundary from growing for every orchestration while
preventing application code from rebuilding backend state machines.

## Audit and Event Guarantee

`TransactionStorage::with_transaction` requires one `EventContext`. Callers do
not pass an optional event context to individual transactional mutations.
`TransactionalCollections`, `TransactionalClasses`,
`TransactionalClassRelations`, `TransactionalObjects`, and
`TransactionalObjectRelations` forward the required context automatically.

For every successful transactional mutation:

1. The adapter performs the state mutation.
2. The adapter constructs the summary, snapshots, metadata, and schema version
   through the backend-neutral `AuditDocument` API.
3. The adapter appends the mutation's durable audit event using the inherited
   context.
4. Both changes are part of the same native transaction.
5. The backend publishes follow-on transactional notifications, if any, only
   as part of that commit.

If the callback returns `Err`, state, audit events, and transactional
notifications roll back together. A backend that commits the state but loses
the audit event does not satisfy the contract.

External transport is not executed inside this transaction. After commit, the
fan-out capability creates durable delivery rows, and delivery workers call the
configured sinks with at-least-once semantics. Notifications reduce latency;
polling the durable event and delivery state remains the recovery path.

Login issuance uses `StorageTokenCreate::for_login` with a validated `StorageLogin`
snapshot. The adapter checks that the current human's password hash and update
stamp still match the authenticated snapshot and that the user is not anonymized.
Provider-managed users must also retain a successful external sync; a rejected
identity cannot issue tokens while its cached authority is invalid.
This check and token insertion share the principal lock used by password changes,
so issuance either precedes reset and is revoked, or observes the reset and fails
with `AuthenticationRequired`. Both backends cover this in
`src/tests/storage_contract/authentication.rs`.

`TokenStorage::create_token` must commit the token, `token.created`, and
`authentication.succeeded` together and return both audit receipts. The application supplies a validated
`EventSubject` after authentication, identity synchronization, and the configured
administrator-policy check. Adapters persist this immutable snapshot in
`metadata.subject`; fan-out must not look up current membership or identity.
Ordinary token creation and renewal have no login subject and must not emit an
authentication event. PostgreSQL rollback and shared adapter tests cover this
contract in `src/tests/storage_contract/login_events.rs`.

The lower-level lifecycle traits also require an `EventContext`; there is no
optional-context escape hatch in the ordinary storage contract. A committed
resource mutation returns `StorageMutationOutcome::Committed` with an `StorageAuditReceipt`
identifying the durable event written in the same atomic operation. A genuine
no-op returns `StorageMutationOutcome::Unchanged` and appends no event.

Fixture compatibility helpers use explicit system attribution. Import and
restore behavior belongs to explicit workflow capabilities because those
operations preserve or reconstruct durable history rather than masquerading as
ordinary user mutations.

## Context-Free Mutation Inventory

The following review-maintained list is intended to cover every
`StorageBackend` method that may durably write without accepting an
`EventContext`. They are deliberately outside the ordinary audited-mutation
category. Every contract method now has exactly one effect classification, and
the guard requires this inventory to equal the union of `observation` and
`workflow_mutation` methods. Reviewers must classify and test a new
context-free writer, add it to the appropriate category here and in
`semantic-coverage.toml`, or the architecture suite fails. Source inspection
does not infer write effects, so choosing the correct effect remains a review
responsibility. An ordinary resource or configuration mutation is not eligible
for an exception.

- Best-effort credential provenance and source observations:
  `AuthenticationStorage::record_credential_creation` and
  `AuthenticationStorage::observe_credential_source` preserve issuance evidence
  and recent source aggregates without changing token revisions or authorization.
  Recording failures never reject a successfully validated credential.
- Session and activity retention: `AuthenticationStorage::purge_auth_sessions`
  and `AuthenticationStorage::purge_credential_sources` remove only eligible
  retained evidence, with bounded batches. Family cleanup waits for its access
  token rows to complete normal token retention and audit handling.
- Best-effort observation: `AuthenticationStorage::authenticate_bearer_token`
  may throttle-write token use time. This does not change authorization or
  lifecycle state, and a valid authentication does not fail solely because the
  timestamp could not be refreshed.
- Bootstrap and provider reconciliation:
  `LocalIdentityCredentialStorage::bootstrap_default_admin` runs only while no
  actor can yet exist; `IdentityScopeStorage::ensure_identity_scope` is
  idempotent provider configuration reconciliation;
  `ExternalIdentityStorage::claim_ldap_refresh` grants a time-limited lookup.
  `ExternalIdentityStorage::finish_ldap_refresh` commits its result under the
  owner, provider revision and original identity snapshot.
  `ExternalIdentityStorage::record_external_sync_failure` is synchronization
  bookkeeping and fails closed by invalidating rejected identities;
  `ExternalIdentityStorage::sync_external_user` is an
  identity-provider reconciliation operation that emits a system-attributed
  audit event and returns its `StorageMutationOutcome`.
- Authentication interactions: `AuthenticationStorage::create_auth_interaction`,
  `AuthenticationStorage::bind_auth_interaction_browser`, and
  `AuthenticationStorage::advance_auth_interaction` maintain bounded ephemeral
  authority, including committed polling backoff and terminal rejection.
  `AuthenticationStorage::complete_auth_interaction` atomically consumes that
  authority with the purpose-specific result. Its session and approval variants
  require event context and return the existing audited mutation outcomes;
  provider verification only updates the bound candidate and issues no credential.
  `AuthenticationStorage::purge_auth_interactions` removes eligible expired rows
  in bounded batches, preserving consumed-session cleanup metadata for one hour.
- Workflow state machines:
  `ExternalIdentityStorage::claim_upstream_credential` consumes an encrypted
  upstream credential before network I/O and assigns a bounded lease.
  `ExternalIdentityStorage::finish_upstream_renewal` validates the lease, live
  session, immutable subject and provider revision before atomically updating
  memberships and replacing the credential.
  `ExternalIdentityStorage::fail_upstream_renewal` destroys the consumed credential
  and records bounded outage or definitive rejection without reviving old authority.
  `ComputedFieldStorage::request_computed_field_rebuild`,
  `ComputedFieldStorage::execute_computed_field_rebuild`, and
  `TaskQueueStorage::create_task` create or advance durable work whose task row,
  submitter, claim, and task-event stream carry its provenance.
  `TaskQueueStorage::acknowledge_tasks` records shared review state for a
  batch of authorized terminal tasks. It checks identity, submitter, kind
  and finish time atomically and preserves the first review timestamp.
  A review leaves the task-event stream and execution state untouched.
  `TaskExecutionStorage::request_task_cancellation` records the authorized
  actor from its typed request and serializes intent with claim/finalization.
  Worker-only transitions are `TaskExecutionStorage::admit_task_execution`,
  `TaskExecutionStorage::acknowledge_task_stop`,
  `TaskExecutionStorage::begin_remote_dispatch`,
  `TaskExecutionStorage::wait_task`,
  `TaskExecutionStorage::resume_task`,
  `TaskExecutionStorage::claim_next_task`,
  `TaskExecutionStorage::renew_task_lease`,
  `TaskExecutionStorage::recover_expired_task_leases`,
  `TaskExecutionStorage::append_task_event`,
  `TaskExecutionStorage::update_task_state`,
  `TaskExecutionStorage::complete_task`, `TaskExecutionStorage::fail_task`,
  `TaskExecutionStorage::purge_expired_schema_profile_outputs`,
  `TaskExecutionStorage::purge_expired_export_outputs`, and
  `TaskExecutionStorage::purge_expired_backup_outputs`.
- History publication coordination:
  `HistoryLifecycleStorage::admit_history_publication` reserves bounded durable
  ownership under the original registered application and history fences.
  `HistoryLifecycleStorage::settle_history_publication` removes only that exact
  owner after positive producer and driver completion.
  `HistoryLifecycleStorage::admit_history_archive_execution` atomically reserves
  the archive parent and producer; `HistoryLifecycleStorage::admit_history_producer`
  reserves a child in its original scope, and
  `HistoryLifecycleStorage::settle_history_producer` records exact positive
  completion without reacquiring a retired API owner. These registry writes
  do not create retention policy, expiry or removal audit events. Ledger and
  read-scope tests cover this capability; production transport integration,
  protected expiry execution and H4 resource acceptance remain separate gates.
- Event coordination:
  `EventDeliveryAdministrationStorage::release_event_delivery_for_retry` and
  `EventDeliveryAdministrationStorage::mark_event_delivery_dead` are explicit
  administrator interventions on derived delivery state. Worker protocols use
  `EventDeliveryWorkerStorage::claim_event_delivery_batch`,
  `EventDeliveryWorkerStorage::begin_event_delivery`,
  `EventDeliveryWorkerStorage::finish_event_delivery`,
  `EventDeliveryWorkerStorage::mark_event_delivery_succeeded`,
  `EventDeliveryWorkerStorage::mark_event_delivery_failed`,
  `EventFanoutStorage::change_lifecycle_delivery`,
  `EventFanoutStorage::process_event_fanout_batch`,
  `EventRetentionStorage::claim_event_retention_batch`, and
  `EventRetentionStorage::complete_event_retention_batch`. Claims and task or
  delivery state provide the concurrency evidence; none of these methods is an
  ordinary domain lifecycle shortcut.
- Retention: `TokenRetentionStorage::purge_expired_tokens` applies configured
  expiry and emits the token-purge semantics owned by the retention worker.
- Application admission and recovery: `DeletionControlStorage::register_runtime_isolated`
  records the trusted local process-isolation identity. `DeletionControlStorage::capture_application_execution`
  validates live ownership and released application state, then invalidates any
  prior drain acknowledgement before admitting work.
  `DeletionControlStorage::capture_application_execution_with_maintenance` also
  observes maintenance in the same protected operation; an inherited permit is
  validated and preserved rather than refreshed. `DeletionControlStorage::acknowledge_runtime_drain`
  acknowledges only an exact current application fence. `DeletionControlStorage::reapply_deletion_decisions`
  rechecks all supported bindings, removes recovered closed history, and records
  an application-specific receipt atomically. `DeletionControlStorage::release_application_exposure`
  requires that exact receipt and its independently protected checkpoint identity;
  it releases pending restore maintenance in the same transaction.
  `DeletionControlStorage::recover_application_control` preserves newer compatible
  authority, rotates local application identity and revokes only owners covered
  by the caller's actual exclusive process-isolation proof. Unknown domains block.
  In that transaction rotate the source generation and clear the replay
  receipt of every retained lifecycle delivery slot. A partial update must
  roll back the incarnation change and all slot updates. Keep the original
  audit, gap evidence, deadlines and reservations.
  Registration and drain housekeeping emit no application audit events. Physical
  deletion transitions retain required canonical audit facts without erased payload.
- Deletion authority maintenance: `DeletionControlStorage::commit_deletion_control`
  persists a validated exact-predecessor transition under privileged authority.
  `DeletionControlStorage::register_runtime` records bounded, restore-isolated
  ownership before runtime work starts; `DeletionControlStorage::unregister_runtime`
  consumes that ownership only after a confirmed shutdown.
  `DeletionControlStorage::prepare_archive_erasure` binds reviewed membership
  and physical copies under the authority, hold and inventory locks.
  `DeletionControlStorage::withdraw_archive_catalogs` verifies the protected
  decision and commits every catalog change with its displaced copy records.
  `DeletionControlStorage::observe_archive_survivors` returns a bounded prefix
  of current descriptors at the old source after verifying the fence and holds.
  `DeletionControlStorage::handoff_archive_survivors` rechecks the generation,
  original source and verified replacement before committing the moves and
  preserving the displaced locations for reader drain and future erasures.
  `DeletionControlStorage::authorize_archive_segment_retirement` rechecks the
  application fence, holds, catalog and readers under those same locks. When
  selected query inputs remain, one transaction reclaims up to 16 that have
  expired and have no publication claim. It accounts for their storage and
  preserves pin history. The next attempt reads the inventory again. The
  coordinator independently protects the issuer challenge before physical
  removal and protects its verified response before acknowledging the copy.

  `DeletionControlStorage::prepare_hot_object_history_deletion` checks the exact
  predecessor and a closed UUID-bound history
  copy before retaining its deletion intent, exact historical membership, and
  requested/access-restricted canonical events in the same transaction.
  `DeletionControlStorage::cleanup_hot_object_history` rechecks those fences and
  commits exact-copy removal with its receipt and required audit fact in one transaction, including
  reconciliation of a recovered copy whose prior outcome was already removed.
  These operations retain only UUID selectors, ownership, copy outcomes, and
  checkpoint identities outside logical application replacement. Independent
  durable intent protection precedes cleanup; completion acknowledgement requires
  independently protected removal evidence. This workflow does not release
  application quarantine or erase other managed copies.
  `DeletionControlStorage::observe_deletion_checkpoint` atomically records an
  independently verified intent/completion observation and its canonical event.
  The service retains the authenticated repository session and independently
  protects required audit evidence before cleanup or completion acknowledgement.
- Synchronous request accounting: `ApiRequestAdmissionStorage::admit_api_request`
  and `ApiRequestAdmissionStorage::settle_api_request` acquire/fence/release occupancy for an exact request
  owner without ordinary resource mutations. Physical-attempt time charges are
  monotonic and survive settlement and logical restore. Explicit administrator
  policy replacement uses `ApiRequestAdmissionStorage::replace_api_request_policy`
  with a required revision;
  the application records its actor/revision through common diagnostics. These
  operations do not publish domain payloads or create durable tasks.
- Task policy maintenance: `TaskCapacityStorage::initialize_task_policy`
  establishes deployment control state only once; subsequent initializers read
  the existing policy. `TaskCapacityStorage::replace_task_policy` is an explicit
  administrator action with a required revision token. Both serialize with
  admission, retain control state across restore, and return the effective
  revision. The application records the authorized administrator and resulting
  revision through its common diagnostics.
- Maintenance: `RestoreStorage::stage_restore_artifact`,
  `RestoreStorage::expire_restore_stage`,
  `RestoreStorage::start_restore_draining`, `RestoreStorage::apply_restore_replay`,
  `RestoreStorage::fail_restore_and_resume`,
  `RestoreStorage::resume_maintenance_without_restore`,
  `RestoreStorage::resume_terminal_restore`,
  `RestoreStorage::tick_restore_coordinator`, and
  `RestoreStorage::remove_restore_instance` form the capability-authenticated
  restore and coordinator protocol. `ImportStorage::apply_import_strict`,
  `ImportStorage::apply_import_best_effort`,
  `ImportStorage::apply_claimed_import_strict`,
  `ImportStorage::apply_claimed_import_best_effort`,
  `ImportStorage::record_import_results`, and
  `ImportStorage::record_claimed_import_results` preserve or reconstruct imported
  state and results under the typed import workflow.

`BackupSnapshotStorage::capture_backup_replay` is not listed because it only
reads a consistent projection. `ImportStorage::preflight_import` executes
against rollback-only state and does not durably write. `ExecutionStorage`
scope changes are native execution context, not durable storage mutations.
Personal and shared computed-field definition lifecycle, administrator local
password reset, and every other ordinary mutation require `EventContext` and
return `StorageMutationOutcome`.

## Example

```rust
use hubuum_events_core::EventContext;
use hubuum_storage_core::{
    StorageObjectCreate, StorageObjectRelationCreate,
    StorageObjectRelationCreateSelector, TransactionStorage,
};

storage
    .with_transaction(EventContext::system(), |transaction| {
        Box::pin(async move {
            let left = transaction
                .objects()
                .create(&left_class, left_command)
                .await?
                .into_value();
            let right = transaction
                .objects()
                .create(&right_class, right_command)
                .await?
                .into_value();
            let prepared = transaction
                .object_relations()
                .prepare(StorageObjectRelationCreateSelector::Explicit(
                    StorageObjectRelationCreate::new(
                        left.id(),
                        right.id(),
                        class_relation_id,
                    ),
                ))
                .await?;
            transaction.object_relations().create(&prepared).await
        })
    })
    .await?;
```

The boxed callback future is the only allocation introduced by the contract.
It makes the callback lifetime expressible on the workspace MSRV while keeping
the result strongly typed. Individual operations remain ordinary static async
trait calls.

## Backend Requirements

A complete adapter must:

- implement `TransactionStorage` and every trait aggregated by
  `StorageBackend`;
- provide one native atomic unit for the complete callback;
- implement every exposed transaction accessor;
- reuse the same validation, resolution, revision, relation-cardinality, and
  event semantics as calls outside a transaction;
- serialize access when its native transaction cannot execute concurrent
  operations safely;
- commit only when the callback returns `Ok`;
- roll back state and side effects when it returns `Err` or native commit
  fails; and
- log native diagnostic context inside the adapter and convert the failure once
  into a safe `StorageError` at the adapter boundary.

An adapter may use a connection, session, batch, compare-and-swap log, or other
native mechanism internally. Those types never cross the contract.

## Cancellation

Dropping the future requests cancellation. An adapter must not report a
successful commit after the callback returned an error. If its native system
cannot cancel work immediately, it must still preserve the externally visible
commit-or-rollback contract and document any background completion behavior.

The PostgreSQL adapter holds one checked-out connection for the unit of work.
Dropping or failing the native transaction rolls it back through the adapter's
runtime transaction mechanism.

## Observability and Performance

The unit of work is one logical storage entrypoint with the bounded labels
`transaction` and `with_transaction`. The PostgreSQL runtime separately
measures pool checkout and native transaction duration. Constituent calls do
not create a second set of logical entrypoint metrics; query-level diagnostics
remain an adapter concern.

The transaction reuses one native connection. It does not add a database
round trip to each constituent operation. Compared with calling several
independent audited operations, it removes repeated pool checkouts and nested
`BEGIN`/`COMMIT` pairs. The contract adds one boxed callback future and a small
in-process serialization guard per constituent call.

Benchmarks and query-budget tests must protect both single-operation latency
and composed transaction behavior. A backend should optimize its private
execution without changing the contract.

## Compatibility Evidence

The shared transaction scenario runs against PostgreSQL and the deterministic
memory model. It:

- commits a collection, two classes, a class relation, two objects, and an
  object relation through one callback;
- verifies committed state through ordinary capability reads and confirms one
  durable audit trail for every resource operation;
- repeats all five mutation operations and returns an application error; and
- verifies that neither state nor any operation-specific audit event survives.

Backend-native tests remain responsible for isolation, connection loss,
driver cancellation, commit failure, notification visibility, and native
locking behavior.

## Schema evolution

`SchemaEvolutionStorage::save_schema_repair_report` is a context-free artifact
write. It replaces the latest complete rendering for an existing impact task,
rechecks its class collection, and changes no source checkpoint, object, schema,
or domain audit history. Its paired read returns only the saved artifact; API
consumers must enforce the source analysis authorization on every access.

`SchemaEvolutionStorage` belongs to the workflow family. Staging, abandonment,
activation and work requests return durable audit receipts. The context-free
`SchemaEvolutionStorage::process_schema_work` operation uses its live task lease and captured initiator
to commit each bounded batch's evidence, new findings, checkpoint and audit/outbox together.
Expired schema-validation tasks resume that checkpoint; other task kinds keep
their existing recovery policy. Cancellation fences subsequent batch commits.
Impact compares both policies against each captured object revision and commits
its comparison counts with the bounded checkpoint while appending the batch's
redacted findings separately. `record_impact` returns each finding to persist;
adapters must commit it in the same fenced transaction as the updated checkpoint.
`get_schema_work_report` assembles the full groups from a consistent snapshot;
workers and activation proofs use `get_schema_work` without reading past findings.
Impact does not replace active evidence. Strict activation rechecks the captured baseline
and population epoch while holding the class boundary.

## External identity rejection

`sync_external_user` matches existing humans by the configured external subject.
Name collisions with different subjects, unmanaged principals, or other principal
kinds must fail without overwriting identity state. Stable subjects may rename to
an unused name; username subjects remain valid identity keys within a scope.

`record_external_sync_failure` distinguishes `Unavailable` from `Rejected`.
Unavailability records the attempt while preserving the last successful sync.
Rejection atomically clears the last success, invalidates pending login evidence,
and revokes all active principal tokens. Pending evidence must remain invalid after
a later successful synchronization, even when the profile is unchanged. The current
adapters store a non-authenticating rejection marker in the existing password field
to advance the user snapshot; successful synchronization clears that marker and
returns a password-free human with a newer snapshot. This requires no migration.
Subsequent unavailable attempts must not restore the rejected cache.
Use the same principal lock and transaction ordering
as token issuance and external synchronization. The operation retains
`mark_external_sync_attempted` as its telemetry label for compatibility.
These are synchronization metadata
and credential invalidation effects, with no independent lifecycle audit event.

## Runtime settings

`RuntimeSettingsStorage::update_runtime_settings` changes deployment
configuration, not a domain resource. In one atomic operation it checks the
group's expected revision, replaces the group's assignment, advances its
revision, and appends one runtime settings audit record with the actor,
request, correlation, previous value, and new value. Notification-capable
adapters publish a commit-ordered `RuntimeSettings` wake-up in the same
transaction. A stale revision returns `RevisionConflict` with the current
revision; requesting the current assignment returns `Unchanged` without a
revision, audit record, or notification. These records are separate from the
domain event stream. Logical restores preserve settings and their audit
records, and portable backups exclude them.

### Artifact workflow mutations

`ArtifactStore::register_destination`, `ArtifactStore::stage`,
`ArtifactStore::append`, `ArtifactStore::seal`, `ArtifactStore::publish`,
`ArtifactStore::abort`, `ArtifactStore::cleanup`, `TaskArtifactStore::bind_task`,
`TaskArtifactStore::abort_task`, and `TaskArtifactStore::cleanup_batch` are
context-free workflow operations. They change
physical storage state and durable ownership, not ordinary domain resources.
Task completion owns the terminal task event and atomic output publication.
Exact task abort validates the original immutable attempt, task ID and claim
token, including after productive admission closes. It cannot authorize reads
or publication, and cannot release physical reservations by itself.
Cleanup retains obligations and reservations until bounded physical deletion
finishes, independently of application task deletion and logical restore.

## Protected task-control mutations

`TaskQueueStorage::activate_task_submission` atomically acknowledges an exact
protected admission generation. It consumes no fresh capacity or approval and
emits creation provenance once. The following administrator/worker state-machine
operations carry canonical protected authority and generation preconditions
instead of ordinary domain mutation event contexts:

- `TaskRetentionStorage::prepare_expired_task_outputs`
- `TaskRetentionStorage::commit_task_control`
- `TaskRetentionStorage::recover_task_control`
- `TaskRetentionStorage::replace_task_retention_policy`
- `TaskRetentionStorage::change_task_hold`
- `TaskRetentionStorage::advance_task_receipt_erasure`
- `TaskRetentionStorage::expire_task_receipts`
- `TaskRetentionStorage::prepare_task_details_purge`
- `TaskRetentionStorage::purge_task_details_batch`
- `TaskRetentionStorage::reapply_task_retention`
- `TaskRetentionStorage::backfill_task_receipts`

Their immutable manifests, receipt generations, policy revisions, holds and
independently authenticated checkpoints provide recovery provenance. Normal
domain mutations retain their existing event-context requirements.

## History lifecycle control

History policy/hold/review transitions are context-free workflow mutations with
mandatory canonical audit derived from their private typed receipts. Principal,
operation identity, original clock, proposal and review evidence are validated
before commit. `HistoryLifecycleStorage::commit_history_lifecycle` compares the
exact predecessor and application/deletion/history fences and appends these facts
atomically with protected control state. An audit failure rolls back authority.
`HistoryLifecycleStorage::recover_history_lifecycle` is quarantine-only and replays stable original facts;
it cannot discard newer compatible local authority. These operations grant no
physical deletion authority and do not enable a runtime expiry path.

`HistoryLifecycleStorage::register_history_runtime` is a startup ownership
transition declaring the complete online history protocol. It preserves runtime
ownership, isolation, capacity and application exposure checks. Registrations
never expire from a timer; disappearance of an API request owner is not evidence
of publication quiescence. Legacy registration is refused once retained expiry
requires the new protocol. Admission must serialize its mixed-fleet check with
registration before recording an intent; native race qualification remains
required.

## History archive catalog and captured query control

`HistoryArchiveStorage::publish_history_archive` installs immutable descriptors
under a catalog generation check after confirming retained primary versions.
`HistoryArchiveStorage::history_archive_task_result` reads the published
reference and retention deadline for one stable task and principal under an
admitted reader. The operation checks the physical publication, visible
succeeded task, original collection identity, expiry and deletion authority.
It neither consumes a query read reservation nor extends result retention.

`HistoryArchiveStorage::lookup_history_archive_submission` reads one submission
by its principal and key under the active receipt policy. Checking a retained
key consumes no capacity. The service rechecks the same identity and decision
after authorizing access to the original task.

`HistoryArchiveStorage::review_history_archive_task` reads the selected historical
collection ID, version and name under the archive execution permit. The service
checks current and historical collection permission outside the transaction.
The adapter compares the reviewed source and owner during atomic admission.
A changed as-of selection leaves the submission key available for a fresh review.

`HistoryArchiveStorage::admit_history_archive_task` uses the existing receipt
and capacity transaction. A fresh submission records the task's logical
principal and collection, pins the catalog selection with its task UUID, and
emits the queued event or pending protection ticket atomically. Replays return
the original submission outcome. For a delayed destination, the same
transaction attaches the entire provider plan to the original capture.
Previously reserved physical blocks retain their charge. A capture or block
reservation failure rolls back the task, its charge, the key, newly attached
consumers, new physical reservations and any queued event. Dispatch starts
after commit and receipt activation.

`HistoryArchiveStorage::capture_history_archive` persists bounded hot input and
selected-location pins under the same catalog scope lock. Both use short
transactions after original application/deletion and registered Legacy-owner
validation. Catalogs and captures remain outside logical application replacement.

`HistoryArchiveStorage::capture_history_archive_timeline_batch` saves up to
three direct collection pins for one principal, generation, deadline and
execution. Only the last point may be an as-of lookup. The default implementation
uses ordered point captures. PostgreSQL locks and reads the catalog once per
batch, prepares the bounded inputs before locking capacity and checks the
original task lease before commit. A capacity refusal commits the saved
prefix and expired-pin cleanup. It returns separate evidence for the first
refused point. No later point is saved. These short transactions emit no
resource events and do not span authorization or provider I/O.

`HistoryArchiveStorage::validate_history_archive_refusal` runs after
policy evaluation even if no capture was saved. PostgreSQL checks the
authority, resource and generation in one repeatable-read snapshot.
Memory holds one read guard. Neither path writes or charges the caller.

`HistoryArchiveStorage::validate_history_archive_timeline` checks every
[independent pin](contract.md#collection-timeline-access) after policy
evaluation. PostgreSQL uses one repeatable-read transaction under the
original reader. It compares the decoded catalog and checks direct captures
as a set, including their current withdrawal and subscription state. Compare
the UTF-8 description by SHA-256 and all other capture fields by JSONB
equality. Memory compares the original values under one read guard.
Observe the clock after checking all sources. A committed change after the
snapshot becomes visible on the next check. Keep authorization callbacks,
provider reads and response handling outside the snapshot.

`HistoryArchiveStorage::stage_history_archive_timeline` validates the direct pins and attaches
the private header and fragments in a single write transaction. PostgreSQL
uses repeatable read, locks capture capacity before the ordered member rows,
and checks subscription state against the retrieval counter. A conflict or
refusal rolls back every charge. Retry a serialization failure at most six
times. Each retry opens a fresh snapshot and repeats authorization and pin
checks under the same permit. Memory checks all limits before changing
the inventory under one write guard. These writes emit no resource events.

`HistoryArchiveStorage::load_history_archive_timeline` reads the whole set and catalog under one
consistent snapshot. A fresh reader must match the original authority epoch.
Only a restored checkpoint can validate under a different runtime. Loading
never renews a deadline or reserves another provider attempt. A page repeats
the joint authorization check even after a successful load.

`HistoryArchiveStorage::reserve_history_archive_read` reserves cumulative work
against the principal-owned capture before external segment reads. These are
control/workflow mutations, without ordinary resource events or source deletion.
Every access retains the original owner, fence, identities and deadline; external
I/O never holds a transaction. Service authorization remains configured and live.

For a [grouped read](contract.md#grouped-archive-reads), check membership
when creating the capture, enrolling a retrieval and making each direct
or resumed debit. Enrollment checks the group before reserving provider
capacity and does not itself spend a read attempt.
Lock the member before the root. The root must name itself, match the
principal, application fence, history authority and publication generation,
and remain available at least until the member expires. Reject pending
source expiry, withdrawal and missing roots. Independent capture and
provider authorization checks still apply to every source.

For dependency-bearing frames, retain the verified primary commitment,
the exact dependency UUIDs and `DependencyIncomplete` together. Both the
member and its root can have dependencies. Check both records before any
charge. The final snapshot covers every supplied reader after the service
checks the references. No durable upgrade of coverage occurs.

Commit the exact requested direct charge or the 8 MiB grouped retry charge
to both records together. Use checked arithmetic and count a root read
once. Rejection must leave both counters unchanged. A successful reservation
is permanent even if the caller never receives the reply. Bounded expiry
cleanup can skip locked rows and retry later. It must never give a surviving
member an independent allowance.

After the configured permission check, validate all prepared readers and
their authorization inputs in **one** snapshot. PostgreSQL uses repeatable
read with the inspection-only `inspect_path` mode for grouped collection
captures. Ordinary inspection, reservation and withdrawal retain their
existing isolation and locking rules. Memory holds one read guard.
Check all deadlines together at the end. The snapshot neither reserves
bytes nor prevents changes after its observation point. Keep external
policy and archive I/O outside the transaction.

`HistoryArchiveStorage::reserve_history_archive_retrieval` binds a consumer's
capture and block ordinal to one immutable provider ticket. Admission rechecks
the captured location, original execution owner, current deletion authority and
deadline. The first committed request reserves the physical bytes and receives
dispatch authority. Concurrent consumers and retries receive the existing attempt
ID. The transaction ends before provider I/O. A lost acknowledgement leaves the
intent available for reconciliation. Each consumer retains its own authorization.

`HistoryArchiveStorage::withdraw_history_archive_retrieval` checks the original
capture owner and execution fence. It atomically prevents future attachments
and releases the capture's logical slots across all blocks. Capture reclamation
also releases those slots. Both paths retain shared physical byte reservations
until the provider work can be reconciled.

`HistoryArchiveStorage::claim_history_archive_retrieval_poll` leases one due
attempt for the worker's destination under its current archive authority. A poll
for another destination leaves the ticket and its budget available. PostgreSQL skips rows
locked by other workers. After the claim commits, the worker can reopen the
exact publication and observe its saved provider version.
`HistoryArchiveStorage::record_history_archive_retrieval_observation` then
checks the same lease and current authority in a second transaction. It records
the provider outcome, its actual readable-until bound and the next due time.
A worker that loses its lease cannot overwrite a newer observation. The
physical reservation survives withdrawal and polling-budget exhaustion.

`HistoryArchiveStorage::confirm_history_archive_dispatch` accepts the original
producer's consumed grant and a positive provider response for its exact
physical block. Confirmation invalidates earlier observation leases. Under the
same application fence, a destination worker can release up to sixteen
confirmed, unreferenced attempts after a fresh direct observation or a fresh
archived observation following a witnessed temporary-copy deadline. The
capacity transaction adds the returned attempts and bytes to cumulative
accounting. Lost replies, unavailable versions and retained consumers keep the
physical reservation.

`HistoryArchiveStorage::resume_history_archive_retrieval` selects the principal's
attachment, retained withdrawal or task-bound source under a newly registered
reader. The task row is locked before the capture. Task cancellation or account
deactivation withdraws the same consumer in the transaction that stops the task.
The adapter checks the capture's source and history fences and the earliest
observed temporary-copy cutoff. A fresh-session withdrawal locks the same capture, releases its consumer
slots once, and preserves other captures, the physical attempt and its bytes.
Repeated cancellation returns the retained withdrawn state. Prepared data requires
a live task or subscription at release, together with current authorization.
An independent request reserves 16 MiB against its original cumulative budget
before issuing a segment read. A status inspection consumes no provider-read
budget.

## History producer slot transactions

Productive admission orders deletion/application authority, history authority,
API-owner SHARE, then publication parent UPDATE and child INSERT. Child admission
updates the parent directly; taking parent SHARE first would introduce a lock
upgrade. The counter, monotonic assigned bit and single-assignment child record change
atomically. The only child unique key is its parent; child nonce collisions
across parents do not introduce index waits. Settlement never clears assigned.
A retained RR snapshot conflicts rather than admitting work across retirement.

Child settlement takes only exact child UPDATE followed by its matching parent
counter UPDATE; it records a retired child without deleting unknown obligations.
Parent retirement deletes only an exact parent with zero occupied slots and no
unretired child, then its retired child record. Both paths are exempt from
productive application/history/API locks. Rollback preserves the counter and
child together; retries within the parent lifetime do not decrement twice.
Known physical completion may settle after fencing, while drop, timeout, missing
owner and clock expiry provide no retirement evidence. Restore and production
transport/producer recovery remain separate qualification requirements.

## Fixed archive publication claims (unpublished lifecycle contract)

`HistoryArchiveStorage::claim_history_archive_publication` reloads one original
closed-version capture and commits a single-assignment claim before returning its
private, non-wire claim handle. It issues no artifact operation. The manifest
retains original selection, principal, interval, absolute deadline, generation,
execution binding and bounded input/authorization digests. It neither selects a
replacement version nor grants authorization or physical artifact ownership.

Claim admission chooses child **UPDATE NOWAIT** at the outermost productive
validator, after deletion/application/history authority and API ownership, before
parent SHARE and capture/claim targets. The five read entries retain child SHARE
NOWAIT. Claim admission changes the child tuple and capture pin flag atomically
with its parent-keyed claim insert. A retained RR settlement must conflict with
that changed tuple rather than miss a newly inserted claim. There is no new
claim foreign key, trigger or secondary unique key. Every same-parent admission
already owns the same exclusive child lock before it reaches the claim index.

Claimed input is excluded from bounded expired-pin cleanup through a flag on the
capture tuple, so cleanup cannot use an old snapshot to discard a concurrent
claim. The original capture reservation stays charged; claim metadata is bounded
to 256 KiB plus a ledger allowance. Each claim additionally reserves a fixed
16 MiB artifact ceiling, which the future physical producer must enforce. These
are logical bounds, not measured RSS, spool, H4 or liveness qualification.

Child and parent settlement refuse any unfinished claim, including after API
settlement, restore or a successful application task join. No outcome/cleanup
receipt is inferred from a task result, identity, timeout, cancellation or drop.
The provider ownership/outcome bridge remains required before external effects;
current claim admission cannot retire its physical obligation. Production remains
Legacy, and generic expiry remains disabled.

After readback through the original owned filesystem session,
`HistoryArchiveStorage::checkpoint_verified_history_archive` records the SHA-256 digest of the
encoded artifact manifest on the same claim. Each attempt, including an
identical retry, requires the original live producer, capture, deadline and
catalog generation. A competing digest conflicts. Recovery reconstructs
the expected artifact reference from this digest and the immutable claim
location. Claims created before this checkpoint have no verified reference.
The provider phase, catalog handoff and hot-copy retirement each require
independent evidence. A recording alone leaves the capture and bytes charged.

`HistoryArchiveStorage::handoff_history_archive` appends one verified filesystem
location to the captured resource's catalog and records the successor generation
on the original claim in one transaction. It rechecks the live producer, pinned
capture, original deadline and primary row under the resource lock. A retry
requires the receipt on the same claim and its exact catalog member at that
generation or later. The primary row, capture pin and producer reservation remain live.

`HistoryArchiveStorage::complete_history_archive_handoff` settles a live transfer
after the issued producer has exited and the filesystem driver has verified its
published copy. It rechecks the retained primary row and exact catalog member
under the resource lock. The durable receipt and the release of the original
parent, child, capture pin and reservation commit together. A retry can confirm
that receipt using the original ownership and intent commitments.

The initial movement claim, first verified checkpoint and first catalog handoff
each retain their own canonical event and exact membership in the transaction
that advances the producer. Replaying a verified checkpoint or catalog handoff
preserves its first audit revision and occurrence time. PostgreSQL checks for
the canonical event before committing an assigned transfer.

Under a replacement worker lease, `HistoryArchiveStorage::review_warm_archive_retirement`
reads the original assignment and waits for readers admitted through the handoff.
The worker verifies the retained file after the transaction ends.
`HistoryArchiveStorage::retire_warm_archive_source` then rechecks the lease,
source, governing policy, catalog member and original issuer response. The
transaction removes the exact hot version and records its archive authorization,
removal receipt and collection-scoped `lifecycle.archive.source_retired` event.
PostgreSQL checks the audit membership at commit, including calls issued directly
to the removal function. The receipt supplies the event time.
`AuditEventStorage::read_archive_movement_membership`
resolves its original resource and version after ordinary audit retention.
Completion counts this receipt on the original task.

During isolated offline recovery, `HistoryArchiveStorage::load_history_archive_cleanup`
reads the original claim, pinned capture and target version’s copy history under
the quarantined application fence. A matching physical identity keeps the claim
charged, even if the recorded digest differs. Provider I/O runs outside database
transactions.
`HistoryArchiveStorage::settle_history_archive_cleanup` locks and compares the
same claim, rechecks its copy history and retires its reservation, child and
parent while unpinning the capture in a single transaction. Only an exact physical cleanup receipt for
the precommitted filesystem intent permits this transition. Signed reapplication
checks exposure separately.

For a catalogued publication, `HistoryArchiveStorage::load_history_archive_handoff`
reads the committed generation, current descriptor and original pinned observation
under the quarantined application fence. A subsequent catalog generation may still
contain the exact member. The filesystem issuer verifies its durable published
state, identity indexes, manifest, every block and the original segment version.
`HistoryArchiveStorage::settle_history_archive_handoff` rechecks the same
observation and writes the completion record in the transaction that releases the
claim, producer, parent and capture pin. A retry under the same isolation domain
reads the original completion. The primary row and catalogued bytes remain available.

### Native history-expiry admission

`HistoryLifecycleStorage::admit_history_expiry` requires an original OnlineV1
application scope and selects exact native membership inside the authority
transaction. Lock deletion/application authority before history authority UPDATE,
API/task validation and native source rows. First intent admission serializes
with runtime registration; a Legacy producer blocks admission. Recheck the
captured policy/hold fence, native original intervals/identities and protected
current/open copies. Ordinary age pages keep complete-row input within 16 MiB,
source rows within 1000 and transferred metadata within 1 MiB. A bounded empty result does not prove
source exhaustion. Return `HistoryExpiryAdmissionResult` with examined-row counts
and a finite-pass continuation even without membership. Count every examined
source row before filtering and advance after deciding it; preserve byte-deferred rows for a fresh page
and skip individually oversized rows. Each pass keeps its original native bound;
`PassFinished` requires a later pass to restart at the beginning. Neither native
positions nor pass boundaries establish a committed-data watermark. Preserve the
run, origin, scope and application/deletion fence while checking current policy
authority on every page. Persist the intent, read-exclusion projection and required
canonical audit facts together; append failure rolls back all of them. Existing
publications stay charged after their original revision is fenced and require
exact positive settlement. Primary commit grants no deletion authority: capture
and independently publish its recovery authority before any removal step.

Initial size passes use complete family accounting followed by an unchanged
second pass, both under the same control gate. Share the original five-second
planning clock and 64-MiB metadata budget; cap each pass at 100,000 rows and report
all examinations. Keep at most 1000 oldest eligible candidates and 1 MiB of
metadata, retaining the ordinary input/manifest/completion bounds. Resolve
original clocks and exact sources, reserve pending unreceipted copies once per
source, and stop size-dependent selection at the lower target. Persist each
member's original pressure episode and observed/reserved byte witness. Ending
pressure changes no admitted cleanup obligation; current policy, hold, native
interval and dependency checks remain mandatory. Preserve these witnesses through
independent checkpointing and physical recovery replay. Empty size passes must
protect pressure transitions before acknowledging task completion, also on retry.
Only read-only unavailable planning may fall back to independent age eligibility;
report `size_accounting_unavailable`. Required audit/commit failure is terminal
to the transaction. Existing native-position cursors finish their original pass.

`HistoryLifecycleStorage::recover_history_expiry_task` uses independent original
OnlineV1 application admission and locks history authority before task capacity
and owner rows. Resolve one batch from the bounded retained journal, never source
rows. Indexed original-run and latest-cleanup discovery-metadata lookups bound task work.
The non-secret cleanup batch reference survives terminal payload redaction. An active
owner prevents adoption; a busy row is retryable, never evidence of deletion.
Waiting owners resume through the generic transition, retaining their exact
checkpoint, deadline, progress and accounting; retries are spaced by 30 seconds.
Terminal owners remain terminal. A missing, cancelled, timed-out or failed owner
can be replaced by one internal cleanup task bound to the original batch/run,
origin and application image. The history lock and active-cleanup unique index
serialize competing recovery. The queued payload binding, admission accounting
and required audit commit together. The claimed owner persists its execution
checkpoint only after the original execution deadline is pinned. Recovery payload v2 cannot select new membership. Protection,
positive publication retirement and current eligibility are rechecked by the
physical executor; wakeup grants no removal authority. Restored application images
fail closed here and still require explicit restore qualification.

`HistoryLifecycleStorage::process_history_expiry_task` requires that same
independent original OnlineV1 control scope and the current task lease with its
pinned deadline. Lock history authority before task capacity/accounting, the task
row and native sources. Fresh selection also requires current initiation-bound
authorization from the configured service. Native admission, required audit,
exclusions, the original versioned checkpoint and resident accounting commit in
one transaction. Any failure rolls back the entire step. Restart resolves an
admitted checkpoint to its original retained manifest before selecting again;
missing or changed correspondence is unavailable. Waiting and cancellation retain
history obligations. The service independently publishes and reads back admitted authority. A trusted,
nonserialized `HistoryExposureProtection` on the request permits at most one exact
closed-copy removal per call. Recheck the original membership and native interval,
current governing policy revisions, holds, dependencies, fleet and application
fence under the same authority lock. Every publication owner admitted at or before
the intent's predecessor revision must positively settle; clocks, lost runtimes
and API-owner retirement cannot substitute. Newer owners obey exclusions and do
not block this batch.

The native DELETE, exact one-row receipt, canonical audit, task checkpoint,
accounting and final live-lease/deadline/cancellation check commit together.
Absence cannot create a receipt. A retry skips already receipted members and
preserves first clocks and checkpoint identities. Independent read-back must cover
all committed receipts before a completed checkpoint can be written. Finalization
rechecks that checkpoint against the retained ledger and exact success count.
One task completes after one bounded admitted batch, or after an empty finite
pass; later tasks restart scanning to revisit late rows and closures. Production
workers still exclude this kind and no submission trigger is enabled.

### Shared history task admission

`HistoryLifecycleStorage::reapply_history_expiry` takes trusted authenticated
recovery evidence and exact retained membership. Serialize authority, quarantine,
positive runtime/publication drain, policy/hold/dependency revalidation, native
deletion, first receipt and required audit in one transaction. Return `true` only
for one physical deletion; return `false` only for an absent already-receipted
copy. Replay preserves original receipts and canonical audit identities. A new
application image cannot resume the old task. Release independently verifies
complete first receipts and absence of every excluded exact or derived copy.

`submit_history_warm_archive_task` retains the caller's publication and locks
task capacity before the active version owner. It validates native eligibility
and the original initiator before returning an existing task. A new assignment
and its queued event commit together. The initial transaction issues no
filesystem operations.

`discover_history_warm_archive_tasks` advances a destination's traversal
cursor in its own transaction under the current history publication. Replicas
serialize page allocation. A crash before admission leaves the native source
intact and the next finite pass revisits it. Cursor writes issue no audit event.

`HistoryLifecycleStorage::submit_history_expiry_task` takes trusted typed service
input, never a serialized permission grant. Acquire history authority, task
capacity, then the existing task row in that order. Serialize both manual and
periodic triggers by their exact stable family/scope key. Return the original
active owner without replacing its origin, payload, creation time, checkpoint,
deadline or accounting. A busy owner requires retry. Retained cleanup for the key
precedes a fresh scan. New tasks atomically retain discovery scope, bounded
payload, capacity accounting and canonical queued audit. A partial unique index
protects active scopes in PostgreSQL, including legacy payload-only owners.

Manual services recheck configured unscoped administrator authorization before
coalescing. Bind manual input to the original stable principal identity. Periodic
input names an immutable retained expiry policy revision and its original
principal; it requires no new human approval. Preserve that root through batch
admission and cleanup adoption. A later prospective override does not erase older
closure obligations. Both adapters reject stale application images, maintenance,
unknown scopes and unavailable admission capacity. Production workers remain
gated until restore and resource qualification is complete.

For a [scoped hot expiry run](../history_retention.md#tracing-a-hot-expiry-run),
write the request, first start and terminal outcome in their respective
task transactions. Use the original identity and the pre-redaction task for
settlement. Roll back scheduling, capacity, task events and lease changes
together if the required run event fails. A batch of lease recoveries has
one commit boundary. Coalescing, duplicate stop requests and replacement
claims add no run transition. A recovery task has its own operation ID
and preserves the interrupted run's identity and batch.

Warm archive runs share this admission budget.
`HistoryLifecycleStorage::submit_history_warm_archive_task` rechecks the closed
version, original policy and destination under the admission lock. Repeated
manual and scheduled submissions share the active task and its original initiator.
`HistoryLifecycleStorage::discover_history_warm_archive_tasks` advances a
bounded cursor for the destination under the calling runtime's history
publication. Discovery reserves no capacity. A later pass revisits eligible
versions when capacity becomes available.

Reviewed warm migrations use `HistoryArchiveStorage::submit_history_warm_migration_task`.
The filesystem reader verifies original frames before the storage transaction. Admission
then locks the collection catalog and task capacity, checks the original human
principal, and checks each version's current visibility, dependencies, governing
destination, expiry and holds. One collection can have one active migration.
Concurrent submissions by the same principal for the same reviewed window reuse
the original task and replacement identity. The assignment binds the original
filesystem issuer and application image. Reopening another root under the same
destination UUID cannot issue the original publication receipt. A changed assignment
requires a new review. Admission takes up to 1,000 members and 16 MiB of assignment data.
Destination review identifies both filesystems while the task is active.

Before writing an output, the worker calls
`HistoryArchiveStorage::reserve_history_warm_migration_attempt`. Storage retains
the exact encoded filesystem intent, the reviewed assignment and the original
task deadline under a live task lease. Both destination reviews and each selected
version's erasure inventory include the reservation even if the queue row expires.
A retry uses the same output. A replacement producer must first observe that the
previous producer has drained. The staging ledger accepts up to 256 reservations
and 1 GiB of assignment and intent data.

The worker reopens the published file and verifies every block before calling
`HistoryArchiveStorage::handoff_history_warm_migration`. Under the original
task lease, this transaction rechecks the source catalog, governing policies and
deletion generation. It commits the replacement locations, old physical references,
any successor to a retired hot row, and the task checkpoint together. Earlier
captures retain their original locations. A repeated acknowledgement returns the
committed generation. Physical cleanup of the displaced source proceeds separately.

### Complete logical-size pressure observation

`HistoryLifecycleStorage::observe_history_size` is a context-free workflow write
with an explicit stable principal UUID. It exhausts the complete retained family,
measures compact JSON v1 logical bytes and resolves captured original policy
attribution under the same control transaction that retains any start/end
pressure receipt and canonical audit. Incomplete, ambiguous and over-budget
scans cannot publish a partial gauge or mutate pressure. Intermediate gauges are
no-ops; terminal capacity is reserved for active episodes. Independent recovery
publication and read-back are required before service acknowledgement. Pressure
observation authorizes no physical expiry. [P6 qualification](../performance/task_retention_measurement.md#29-december-2026-scope-decision)
remains outstanding.

`RuntimeSettingsStorage::create_security_candidate` and
`RuntimeSettingsStorage::verify_security_candidate` write only short-lived
verification state, never domain identity, membership or sessions. Their typed
owner and verification revision fence competing updates.
`RuntimeSettingsStorage::purge_security_candidates` removes expired authority.
These are context-free workflow writes. Candidate activation is an audited
settings mutation: consume candidate and operation-bound approval, recheck local
recovery authority, commit the expected revision and audit, preserve provider
namespace bindings, and revoke affected external credentials in one transaction.
Offline recovery updates both security groups and records explicit recovery
evidence atomically. Logical restore discards candidate authority and preserves
installation-owned provider bindings.
