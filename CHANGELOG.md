# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- **Breaking for Project 3 archive adapters, including earlier 0.20 builds.**
  Implement the [three timeline methods](docs/storage_adapter_sdk.md#upgrading-from-019-to-020)
  to check all pinned versions together and save and reopen private results
  for the same principal after a restart. Implement
  `validate_history_archive_refusal` to recheck current access before
  reporting a staging limit. Adapters that inherit the default report
  the request as unavailable when staging fills.
  Stop old processes, apply the [offline migration](docs/deployment.md#project-3-workload-lifecycle)
  and reconcile runtime grants with matching binaries. Recreate disposable
  intermediate databases. Public timeline discovery remains disabled (#519).

- Administrators can see checkpoint waits, admission timeouts and long
  holds for the responding process in `GET /api/v0/meta/tasks`. Prometheus
  reports wait, hold and phase durations by operation. The task dashboard
  and admission timeout alert help identify contention across replicas.
  Enable `HUBUUM_CONTROL_CHECKPOINT_TIMING=true` for [detailed diagnostics](docs/performance/task_retention_measurement.md#measuring-checkpoint-contention)
  during a controlled investigation.

- Project 3 administrators can trace a hot history expiry run from
  admission to its first claim and final outcome in the event history.
  **Breaking for Project 3 storage adapters using earlier 0.20 builds.**
  Upgrade adapters together to [record each run transition](docs/storage_adapter_sdk.md#upgrading-from-019-to-020)
  atomically with its task. No database migration is needed for this change.
  Production expiry remains disabled (#513, #550).

- Project 3 can verify a group of retained collection versions and all
  their declared dependencies before releasing any rows. Public archive
  tasks still select one collection. Adapters using the 0.20 development
  SDK must [preserve incomplete coverage](docs/storage_adapter_sdk.md#upgrading-from-019-to-020)
  on individual captures and deploy matching readers and database functions.

- **Breaking for Project 3 archive adapters, including earlier 0.20 builds.**
  Implement `HistoryArchiveStorage::validate_history_archive_path` to check
  the entire prepared collection path in a single snapshot before returning
  rows. Stop old processes and apply the [offline migration](docs/deployment.md#project-3-workload-lifecycle)
  with matching binaries. Recreate intermediate development databases.

- Project 3 storage adapters can share one 64 MiB read allowance across
  retained collection captures and retries. Upgrade matching adapters and
  apply the [offline migration](docs/deployment.md#project-3-workload-lifecycle)
  before using groups. Earlier readers reject grouped captures. Independent
  queries and HTTP behavior are unchanged.

- Storage adapters report a lifecycle delivery history gap after logical
  restore or physical recovery. The assessment survives a new reservation
  and acknowledgement. Live delivery and public gap review stay disabled.

- Guard individual task actions, event and result pages, and downloads with
  `X-Hubuum-Expected-Task-Identity` after checking lifecycle capabilities.
  OpenAPI documents submission keys, accepted task locations, export warning
  headers and UTC interpretation of offset-free task times.

- **Breaking for Project 3 storage adapters.** Pass `StorageTaskReadTarget`
  through output reads and child queries. Match known task UUIDs in the read
  snapshot and under the cancellation lock. Follow the
  [0.20 upgrade guide](docs/storage_adapter_sdk.md#upgrading-from-019-to-020).

- **Breaking for Project 3 storage adapters.** Handle
  `LifecycleDeliveryChange::Acknowledge` in the 0.20 SDK. Apply
  the Project 3 migration with writers offline.
  The storage operation records reviewed gaps and their audit evidence.
  Public gap review, lifecycle sends and catch-up remain disabled.

- Review completed tasks once for everyone with access. Filter task history
  by `acknowledged` and dismiss matching failures across pages with a
  server-provided finish cutoff. Later failures remain outstanding (#747).

- Administrators can set or clear lifecycle delivery limits in the revisioned
  `events` runtime settings. The policy covers retained rows and payload bytes
  per scope and across the deployment, gap slots and visibility windows.
  Existing settings remain unconfigured. Upgrade every replica before writing
  this field. Earlier binaries cannot read a configured policy or its audit
  history. Live lifecycle delivery and test sends remain disabled.

- Operators can count task submissions refused after a checkpoint lock timeout
  with `hubuum_control_checkpoint_admission_timeouts_total`. Requests arriving
  during a failed wait keep their queue position for the next publisher (#561).

- Administrators can review the current catalog assignments for a warm
  filesystem migration window. The review identifies versions still on the
  draining source, already on the configured replacement or held elsewhere.
  Each response includes the original intervals and a fingerprint for the
  selected route and catalog generation. Offline exact-version reviews also
  group observed copies, catalog references, readers and outstanding retrievals
  by destination UUID. Catalog-window and warm-migration previews identify
  intervals without catalogued versions and flag overlapping assignments.
  Offline control status can now review references to one destination across
  all resources, including displaced copies and detached provider attempts.
  Supplying its filesystem registration also reports on-disk publication,
  cleanup and retained fencing records without exposing object paths.

- Unscoped human administrators can confirm a reviewed warm filesystem move
  with `POST /api/v1/admin/history-lifecycle/warm-migration-runs`. Protected
  workers verify the replacement before switching the catalog. An authorized
  task response reports when the original archive still awaits retirement.
  **Breaking for storage adapters.** Implement the warm migration admission,
  reservation and handoff operations in `HistoryArchiveStorage`. Apply the
  grouped lifecycle migration and refresh the restricted runtime grants
  before deploying the updated workers.

- Administrators can preview a committed warm archive publication or hot-source
  retirement through a webhook template for the original collection. The
  payload includes the scoped operation and counts. Preview checks the
  current sink grant and the original protected membership. Previews also
  support accepted, ready, failed, cancelled and expired archive data requests
  for the original live collection. A confirmed archive integrity failure
  now has its own preview with a bounded reason code. A ready result can
  report incomplete source coverage. Ready and expiry show the original
  result window. Actor identities and result locations stay private. Live lifecycle
  subscriptions and test deliveries remain unavailable.

- Audit readers can filter `GET /api/v1/events` by `resource_uuid`,
  `version_uuid` or both. Historical membership covers warm archive movement,
  hot-history expiry and protected offline erasure according to the caller's
  current access. Install the Project 3 migration and reconcile
  PostgreSQL runtime grants before deploying the updated API.

- Warm archive workers record transfer start, successful verification, catalog
  publication and hot-source retirement for each assigned collection version.
  Collection audit readers can follow the original task UUID and resolve its
  exact movement membership after ordinary event cleanup. Unscoped
  administrators retain access after collection deletion.
  `GET /api/v1/events/{event_uuid}` returns a retained audit event with the
  same visibility and redaction as the caller's audit list.
  **Breaking for storage adapters and downgrade.** Implement
  `AuditEventStorage::read_archive_movement_membership` with the current
  collection visibility scope. Match the historical collection UUID before
  returning membership to scoped audit readers. Commit each fact
  and its membership with its transition. Stop older writers and apply the
  grouped offline migration. Once a movement receipt exists, roll forward
  to retain its membership.

- Collection audit readers can find verified archive results that reported
  missing pinned data, corrupt content or incomplete dependencies by the
  original archive request UUID. **Breaking for storage SDK users.** Pass the
  observed outcome to `HistoryArchiveTaskResultPublication::new` and persist
  both audit facts when the result has an integrity finding.

- Operators can erase a purged task's matching and ownership evidence while its
  key continues to suppress duplicates through the original deadline. Ordinary
  keyed submissions return HTTP 409 with reason `idempotency_key_reserved`.
  Archive queries return HTTP 404 after their original scope is erased.
  **Breaking for recovery readers and storage SDK adapters.** Stop old binaries,
  migrate, reconcile grants, and upgrade checkpoint readers before first use.
  Implement `TaskRetentionStorage::advance_task_receipt_erasure`, handle
  `StorageErrorKind::IdempotencyKeyReserved`, and consume the generation carried
  by `ExpiryProtectionRequired`. Complete and expire outstanding reservations
  before downgrade. See [task receipts and retention](docs/task_retention.md).

- Submitting a saved export template now reads only its authorization identity
  before authorizing the caller. Actual request bytes and saved settings share a
  64 MiB allowance per submission attempt. Larger requests return HTTP 413 with
  `api_capacity_source_bytes`. The worker reads the rendering text.
  **Breaking for storage adapters.** Implement
  `ExportTemplateStorage::get_export_template_run` with the new
  `StorageExportTemplateRunTarget` argument. Match its ID, name and collection
  in the same snapshot before returning settings.

- Unscoped human administrators can list the registered warm archive filesystems
  on each replica by destination UUID and check which accepts new publications.

- Operators can include known backup and replica copies in a reviewed archive
  erasure. The receipt identifies each declaration and keeps it blocked pending
  independent removal evidence. **Breaking for older recovery readers.** Upgrade
  every checkpoint reader before recording a decision with declared copies.
  Offline recovery reapplies protected catalog withdrawals and retains the
  original receipt while physical cleanup remains outstanding.

- Operators can withdraw a reviewed archive time window using its original
  window and rewrite fingerprints. The receipt preserves the approved selector
  after catalog movement or withdrawal. **Breaking for older recovery readers.**
  Upgrade every reader of deletion checkpoints before recording a window-based decision.

- Unscoped administrators can page through the exact historical versions in
  a hot-history expiry audit event, including after task or event-row purge.
  Each page preserves the original collection and manifest ordering.

- The audit log records when a collection archive request becomes executable,
  begins preparation, first waits for a delayed provider, publishes its verified result, fails or
  finishes cancellation. Each transition uses the stable task UUID. After the
  original download deadline, maintenance records result expiry even when a hold
  preserves the bytes. **Breaking for deployment and downgrade.** Stop writers,
  apply the Project 3 migration and reconcile runtime grants before
  starting the new workers. Settle active preparations and drain pending expiry
  records before downgrading. **Breaking for storage adapter implementations.**
  Handle the new lease-fenced archive preparation access mode.

- Archive query task discovery reports the result's availability and original
  UTC expiry after a fresh login. Clients can inspect these on the task list
  and individual task before downloading. Task progress identifies a wait
  for archive retrieval or retirement of a published warm version's hot copy.

- Archive erasure review reports how many other catalogued versions still use
  the selected version's current or displaced segments. Changing those versions
  invalidates the review even when the count stays the same. Mixed-segment
  handoff can resume across multiple bounded catalog publications. Operators
  can confirm the complete version selection with `--expect-archive-rewrite`.
  A stale review stops rewrite planning before it reads archive data.
  Operators can verify the selected and surviving frames in every recorded
  segment within a read budget using `--verify-archive-segments`.
  An offline administrator can use `--withdraw-archive-catalog` to remove the
  reviewed descriptors after the independent checkpoint covers the exact
  archive decision. For a whole segment on its original registered filesystem,
  `--retire-archive-segment` removes up to 16 blocks per invocation and records
  the original issuer's verified removal receipt. The authorized erasure
  receipt retains the archive review fingerprint and original descriptor count.
  It also lists the exact resource and version pairs reviewed and the
  outstanding retirement prerequisites for individual copy obligations.
  Operators can preview closed versions in one collection archive catalog
  with `--archive-catalog-window RESOURCE_UUID/FROM/UNTIL` and confirm the
  returned exact selection for withdrawal.
  Unscoped administrators can preview the same window over HTTP and bind the
  operator review to its original selection fingerprint.
  New mixed-segment decisions on a registered filesystem reserve one owned
  replacement in the independent checkpoint. Retries publish and verify the
  same surviving frames, move bounded batches of current catalog descriptors,
  and report how many still point at the old source. After readers drain,
  a further invocation can retire the original owned segment. Restored
  state requires fresh proof of the replacement and physical absence.
  Later erasures can account for previously retired archive segments by
  verifying physical absence at the original issuer. Upgrade recovery readers
  before recording a decision that refers to a previous removal. New survivor
  reservations honor deletions committed since the last checkpoint. Review and
  recovery reject conflicting manifests for a protected archive identity.
  Segments awaiting a survivor handoff or publication-owner evidence report
  as blocked. Offline retries reclaim expired source inputs for the selected
  copy in bounded batches before retiring its bytes. Other managed copies
  retain their own outstanding obligations.
  **Breaking for storage adapters and downgrade:** implement
  `HistoryArchiveStorage::review_history_archive_catalog_window`,
  `DeletionControlStorage::prepare_archive_erasure`,
  `DeletionControlStorage::withdraw_archive_catalogs`,
  `DeletionControlStorage::observe_archive_survivors`,
  `DeletionControlStorage::handoff_archive_survivors` and
  `DeletionControlStorage::authorize_archive_segment_retirement`. Upgrade the server
  and migrator before the first archive withdrawal. The migrator reports an
  offline upgrade while the Project 3 migration is pending. Stop API
  servers, workers and recovery tools before applying it. Retained format 4
  decisions require the upgraded reader and prevent downgrade.

- The filesystem artifact adapter supports resumable retirement of an exact
  published object. **Breaking for mixed-version filesystem roots.** Upgrade
  every process sharing the root before enabling retirement. Its format-3
  tombstones preserve the original publication identity across restarts.

- Administrators can review collection movement to a registered filesystem
  archive separately from final expiry. Inspection and policy previews report
  the exact matching versions, their closure times and policy revisions, and
  counts for unavailable accounting or destinations. Omitting `warm_archive`
  preserves an existing movement rule. **Breaking for mixed-version deployments
  that enable warm policies.** Upgrade API servers, workers and recovery tools
  together before setting it. Older readers reject an explicit movement rule.
- Administrators can submit a closed collection version to
  `POST /api/v1/admin/history-lifecycle/archive-runs`. Concurrent submissions
  return the original active task with its original policy cutoff, including
  when an earlier submission reaches the queue second.
  **Breaking for storage SDK adapters.** Implement
  `HistoryLifecycleStorage::submit_history_warm_archive_task` and
  `discover_history_warm_archive_tasks` before upgrading. Pass the persisted
  task deadline to `HistoryArchiveCaptureRequest::authorize_movement`.
  Implement `HistoryArchiveStorage::review_warm_archive_retirement` and
  `retire_warm_archive_source`. Once earlier readers have drained, the worker
  verifies the original file and removes its closed hot copy. If it loses its lease
  after removal, its replacement counts the durable receipt once.
  Qualified filesystem workers also discover eligible versions in bounded
  periodic passes and retain the initiating policy revision on scheduled tasks.
  Workers assigned a warm collection version verify its filesystem publication
  and persist a checkpoint before waiting for source retirement. If the selected
  destination has no available worker, the task stays queued.
  Recovery preserves the verified publication and attaches its checkpoint only
  to the original task with the same initiator, policy window and assigned file.
  Recovery caps a previously started task at its original publication deadline.
  A restored task that predates its first claim adopts the verified publication
  and deadline on its next claim.
- Exact-version and as-of collection archive reads retain historical name-based
  permissions after a verified hot-source retirement. A missing hot row without
  a recorded retirement continues to report unavailable coverage. Exact-version
  control status identifies the removing publication, governing policy revision,
  and whether historical authorization still needs erasure. Retirement preserves
  the original operation and its actor, initiator and task in the erasable record.
  For task-backed publications, PostgreSQL accepts a retirement review only
  after handoff settlement and enforces the original deadline through hot-row removal.
  It waits for readers admitted before the handoff to release their ownership.
  A resumed PostgreSQL worker recognizes an already confirmed removal and reports
  one success for its original task. A restored hot copy prevents completion.
  Workers revisit the oldest published movement waiting for their filesystem
  after 30 seconds, including after a restart.
  Apply the Project 3 migration and reconcile runtime grants during the
  coordinated offline upgrade, before restarting API, worker and recovery processes.
  Removing the source or erasing the record invalidates prior inventory reviews.
- Administrators reviewing an exact archive version with `hubuum-admin --control-status`
  can see whether the producer or recovery settled the filesystem handoff, which
  lifecycle revisions it used, and whether the verified destination is still catalogued.
  For manual and scheduled archive tasks, the report includes the original task UUID,
  initiating principal, trigger and policy revision.
- Clients can submit exact-version and as-of collection queries to
  `POST /api/v1/archive-queries`, poll the returned task, and download its
  verified JSON result in a later authorized session, including when protected
  task receipts are enabled. Lifecycle discovery
  reports transport and credential support. Production AWS retrieval is disabled.
- **Breaking (REST clients with closed task-kind enums):** the task vocabulary adds `archive_query`.
  Regenerate clients from OpenAPI or add `archive_query` to task response and
  event-subscription filter enums before upgrading.

- **Breaking task vocabulary and storage SDK 0.20 change.** Upgrade API and
  worker processes together for the new `archive_query` task kind. The
  Project 3 migration copies the installation's export limits and
  scheduler weight into this ordinary task class. Complete adapters must
  implement `lookup_history_archive_submission` to resolve the original task
  under the active key policy. A changed archive query can receive a key conflict
  only while the caller can still read the original task or its receipt and
  the original version. Upgrade control-recovery tooling with API and worker
  processes before admitting reviewed archive tasks. Their protected receipts
  retain the source authorization needed for an expired retry. Implement
  `review_history_archive_task` to return the selected version and
  collection permission attributes. Pass the execution permit to
  `HistoryArchiveTaskAdmission::into_parts` and reject a changed source during
  admission. Implement `admit_history_archive_task` and commit a fresh keyed task and its
  original collection snapshot together. If staging is full, reclaim a bounded
  batch of expired pins and allow the caller to retry with the same key. Store
  the task ID with its source pin. Supply the SHA-256 digest of the canonical
  query JSON. Receipt activation can then recognize a matching retained query
  and reject reuse of its key for another collection or point.
  On reader replacement, validate the retained task and pass its collection to
  `HistoryArchiveRetrievalSnapshot::from_task`. Direct preparation preserves
  the original coverage and read budget across sessions. Handle the new
  `StorageTaskCompletionPayload::ArchiveQuery` variant by publishing the
  verified result and its terminal task event in one lease-fenced transaction.
  Results include the catalog generation captured at submission.
  Start the configured result retention window when publication succeeds.
  Implement `history_archive_task_result` to reopen that result for its original
  principal in a later authorized session, including after the staging pin expires.
  Storage adapters handling an archive wait must verify the request's
  `archive_source()`, original capture, provider subscription and live task
  lease in the transaction that records the checkpoint and releases the slot.
  Standard workers can publish directly readable archive results or release
  their execution slots while awaiting a provider. A replacement worker resumes
  the original task after a wait or lost lease. Set
  `HUBUUM_ARCHIVE_RESULT_RETENTION_SECONDS` to change the default 48-hour
  download window. Apply the Project 3 migration before
  starting these workers. Before downgrading, drain archive-capable workers and
  resolve waiting tasks, retained result copies, receipts and reservations.
  Terminal task backups omit the archive polling timestamp so backups made
  before archive waits were introduced still pass restore verification.

- Operators can repeat `--archive-copy-target` with `hubuum-admin --control-status`
  to review up to 1,000 exact versions in one snapshot. The report
  gives each version's copy counts, pending publications and review fingerprint.

- Task submissions and discovery responses include the stable `task_identity`
  UUID when known. A later session can look up the original task using
  `GET /api/v1/tasks?task_identity=UUID` under its current permissions.

- Authenticated clients can use `GET /api/v1/config/lifecycle` to discover task
  and archived-history capabilities. Unscoped administrators can also discover
  receipt access. Human administrators see the history policy actions, enforced
  review limits and archive configuration for the responding replica.

- **Breaking storage SDK 0.20 change.** Complete adapters must implement
  `reserve_history_archive_retrieval` and `withdraw_history_archive_retrieval`
  to share one physical attempt across authorized consumers and detach each
  consumer independently on withdrawal or capture expiry. Workers use
  `claim_history_archive_retrieval_poll` with their configured destination and
  `record_history_archive_retrieval_observation` to resume provider checks
  after restart and retain the provider's temporary-copy deadline. Implement
  `resume_history_archive_retrieval` so a newly authorized reader can reopen
  a subscription within its original read budget and source lifetime. Handle
  fresh-session `Withdraw` and retain the owner's `Withdrawn` state for retries
  until capture reclamation. Fence prepared reads after cancellation. Apply the
  Project 3 migration and refresh runtime grants before
  deploying the matching server. Downgrade requires resolving outstanding
  physical retrieval obligations. A transient provider outage keeps
  the original task waiting while it has polls and time remaining.
  **Breaking storage-adapter change.** Archive task admission now returns
  `HistoryArchiveTaskOutcome`. Reserve every block of an optional retrieval
  plan in the task creation transaction and return dispatch grants only for
  new physical requests. Update external adapters before deploying this server.
  AWS cold retrieval remains disabled.

- Unscoped runtime administrators can look up offline erasure receipts by
  intent UUID at `GET /api/v1/lifecycle-receipts/{receipt_uuid}`. The response
  reports independent recovery protection, declared copy obligations and
  completion after reapplication, including after ordinary event retention.
- Operators can pass the archive copy fingerprint from `hubuum-admin --control-status`
  to `--delete-object-history-version` using `--reviewed-archive-inventory`.
  A stale review, known archive copy, or unsettled publication blocks admission.
  Receipts retain the accepted fingerprint across recovery. **Breaking downgrade
  boundary after first use.** Upgrade all server, worker and recovery binaries
  before recording a reviewed intent. Older binaries cannot load that checkpoint.
  Storage SDK adapters must serialize reviewed inventory reads with archive
  writes through the intent commit. The original transition rejects new
  reviewed requests until the adapter implements this check.
- Unscoped administrators can read the exact resource and version for a protected
  offline erasure event at `GET /api/v1/events/{event_uuid}/members`, including
  after ordinary event retention. Apply the Project 3 migration and
  refresh runtime database grants before serving the route.
- **Breaking storage SDK 0.20 change.** Implement
  `AuditEventStorage::read_protected_erasure_membership` on each selectable
  adapter using the retained erasure authority.

- A filesystem archive transfer can release its producer, capture pin and
  reservation while the server is running. The published file and primary
  history remain available. **Breaking storage SDK 0.20 change.** Implement
  `complete_history_archive_handoff`. Apply the consolidated
  Project 3 migration offline and refresh runtime
  grants before deploying producers. Once a live completion is recorded,
  schema recovery requires rolling forward.

- Operators can include the recorded archive inventory for an exact resource
  version in `hubuum-admin --control-status` with `--archive-copy-target`.
  The report gives the catalog generation, distinct location count, pending
  publication count and a fingerprint for detecting changes while reviewing
  erasure scope. A reserved or interrupted write remains visible until its
  claim settles, including writes without a catalog entry. An unsettled write
  blocks archive rewrite planning for its exact version. The report also
  counts derived archive task results from reservation through physical cleanup.
  A retained result blocks reviewed hot-only deletion and archive rewrite
  planning for the source version. Before rollback, drain archive workers and clean up
  their retained results.

- **Breaking storage SDK 0.20 change.** Pass the target version’s fenced copy
  history to `HistoryArchiveCleanupClaim::from_retained`. Upgrade recovery tools
  and adapters together. Offline filesystem cleanup preserves a claimed attempt
  when the version’s catalog, a query pin, or displacement history names it.
  The claim stays charged for reconciliation.

- **Breaking archive catalog reader change.** Newly published collection
  descriptors with descriptions of at least 1 MiB include
  `primary_commitment_v1`. PostgreSQL can then verify the observed primary
  without transferring the description to the server process. Upgrade archive
  catalog, query-pin and recovery readers before publishing such versions.
  Existing descriptors continue to use full-primary verification. Storage
  adapters with exhaustive matches on `HistoryArchiveInput` must handle the
  observed-primary and corrupt-primary outcomes.
- Retained collection history reads now verify the closed primary once and
  reuse its identity, interval, historical authorization and content digest for
  later checks. **Breaking persisted archive pin format.** Upgrade processes
  that reopen query pins before admitting reads that write `verified_primary_v1`.
  Updated readers also accept existing full-row pins.

- **Breaking storage SDK 0.20 change.** Complete adapters must implement
  `history_archive_copy_history` for privileged erasure review. This replaces
  the unreleased `history_archive_pinned_copies` method and metric label.
  Update draft-branch dashboards to the new label. Query reclamation and catalog
  replacement preserve the immutable location of each former copy, including
  copies never held by queries. Pass the resource catalog from the same snapshot
  to the copy-history constructors. Pass pending publication commitments to
  `HistoryArchiveCopyHistory::from_sources` from the same snapshot. Operators
  receive the current generation, current location and all distinct recorded
  locations. Stop API and worker processes, back up the database, apply
  the Project 3 migration, reconcile grants and start matching
  writers. Roll forward once displaced locations are recorded. Inventory coverage
  begins when the migration is installed.
- Offline control recovery can settle a filesystem archive handoff after the
  producer stops. It verifies the original published bytes, preserves primary
  history and records completion before releasing the producer reservation.
  **Breaking storage adapter change.** Implement `load_history_archive_handoff`
  and `settle_history_archive_handoff`. Apply the Project 3 migration offline and
  upgrade recovery tools together. A recorded completion requires roll-forward
  recovery.

- Backup and export downloads include the exact `Content-Length` and an RFC 9530
  SHA-256 `Content-Digest`. Clients can verify the downloaded bytes before using
  a file. Existing backup digest headers remain available.

- Task responses include a timestamped progress observation. Clients can
  distinguish waiting for a worker from waiting for a durable continuation and
  see when an active task has a pending cancellation.

- Administrator configuration reports `artifacts.cold_retrieval` as `disabled`.
  Startup rejects attempts to select an AWS cold retrieval profile through
  `HUBUUM_ARCHIVE_COLD_RETRIEVAL` or `--archive-cold-retrieval`.

- Offline recovery can release a filesystem archive claim when the producer
  stopped before its first provider create. The original registered destination
  records a durable cancellation that also fences late retries.
  **Breaking recovery compatibility during an interrupted cancellation.**
  Finish the cancellation with the upgraded recovery binary before restarting
  older writers.

- The internal collection history service can read exact versions and as-of
  snapshots from a registered Unix filesystem archive. Set
  `HUBUUM_HISTORY_ARCHIVE_FILESYSTEM` to its destination UUID and private
  directory, joined by `=`. Only published copies are readable. Erasure planning
  verifies each observed copy in its recorded destination before admitting a rewrite.

- **Breaking storage SDK 0.20 change.** Complete adapters must implement
  `handoff_history_archive`. Deploy the Project 3 migration and update
  runtime function grants before running the filesystem producer. A verified
  archive becomes queryable when its catalog entry and claim receipt commit.
  The original producer can retry after a lost response. Reconcile committed
  handoffs before downgrading the schema.

- **Breaking storage SDK 0.20 change.** Complete storage adapters must implement
  `checkpoint_verified_history_archive` and load the optional verified manifest
  digest during isolated cleanup. Upgrade adapters and recovery tools together.
  Filesystem archive staging now retains the original verified output across
  process death. Reconcile checkpointed claims before downgrading the schema.

- Offline recovery can reconcile an interrupted filesystem archive publication
  against its original private root and committed v2 intent, including a crash
  while reserving IDs before staging begins. Signed reapplication
  can release quarantine after physical cleanup and retirement of all obligations.
  Older unbound claims stay quarantined. Upgrade all writers and preserve the root
  and its issuer file before using v2 intents.
- **Breaking storage SDK 0.20 change.** Complete adapters must implement
  `load_history_archive_cleanup` and `settle_history_archive_cleanup` and
  recheck the pinned claim under the isolated recovery fence. Upgrade adapters
  and the recovery binary together.

- Gated logical-size expiry selects the oldest eligible original history clocks
  from complete bounded accounting, reserves pending exact copies against the
  lower target, and retains each selected copy's original pressure episode.
  Protected cleanup and signed restore/replay preserve that selection cause
  after pressure clears while rechecking policies, holds and dependencies.
  Empty passes independently protect pressure transitions before task success.
  Administrator operation evidence shows size selection witnesses without
  exposing retained object names or payloads.
  Production activation remains gated. Sustained 10,000-receipt performance
  remains unqualified under P6.
- **Breaking storage SDK 0.20 size admission/recovery:** complete adapters must
  preserve `HistoryExpirySizeAuthorization` with exact membership and enforce
  complete two-pass selection budgets. `HistoryExpiryAdmissionResult::scanned`
  can report up to 200,000 source examinations for an initial size pass; preserve
  its accounting-unavailable diagnostic when falling back to independent age
  eligibility. Deploy matching adapters and all checkpoint/restore readers
  before retaining size-selected membership; older decoders cannot preserve its
  original authorization. Preserve signed evidence and roll forward.

- Administrator history accounting refresh measures complete bounded retained
  sets using compact JSON v1 logical bytes and records independently protected
  pressure start/end transitions with durable hysteresis and audit evidence.
  Partial, ambiguous and over-budget scans fail closed. Size-driven deletion
  and production expiry remain gated. P6 performance sign-off is outstanding.
- **Breaking storage SDK 0.20 accounting capability:** complete adapters must
  implement `HistoryLifecycleStorage::observe_history_size` and preserve pressure
  transition lineage and reserved terminal capacity through recovery. Deploy
  matching adapters and binaries with the Project 3 migration and refreshed
  grants; older binaries cannot decode retained pressure facts.

- **Breaking storage SDK 0.20 recovery capability:** complete adapters must
  implement `HistoryLifecycleStorage::reapply_history_expiry` for quarantined,
  independently protected exact-copy replay. Restore preserves first-removal
  clocks and refuses exposure while excluded or unresolved copies remain.
  Upgrade external adapters and refresh Project 3 runtime grants together.
- Gated manual and periodic history expiry admission share one active task per
  exact stable family/scope. Coalesced requests preserve the original initiation
  and clocks; retained cleanup precedes fresh scans. Manual admission rechecks
  configured administrator authority, and periodic work retains its policy root.
  Production admission remains disabled pending restore and resource qualification.
- Gated history expiry reports source rows exceeding its input or identity
  budgets as explicit task warnings, preserves those rows and advances the
  bounded scan so later eligible versions can progress. This also covers object
  authorization facts that exceed their 64 KiB retention limit.

- Gated history expiry tasks can remove retained exact closed versions in bounded
  transactions after independent membership protection and positive publication
  retirement. Deletion, first receipts and canonical audit commit atomically;
  completion requires independent protection of every receipt. Holds, changed
  policies, dependencies, cancellation and stale ownership preserve pending
  obligations. Qualified workers can wake retained continuations without changing
  their deadline, and adopt cancelled, timed-out or purged tasks into separate
  cleanup tasks while preserving original membership and receipts. Production
  expiry and manual/periodic triggers remain disabled.

- **Breaking storage SDK 0.20 isolation descriptors:** renderer subprocesses
  inherit configured runtime exclusion across exec. Parent
  crashes cannot release offline recovery while a renderer remains alive. HTTP
  and export ownership may retire only with the original versioned inheritance
  proof and exclusive isolation; older owners and external claims stay charged.
  Stop older producers/readers, upgrade all producers, descriptor readers and
  matching renderer binaries, then restart. Configured startup records the new
  proof automatically; preserve unresolved older ownership and roll forward.

- **Breaking storage SDK 0.20 error contract:** `ArtifactError` drops `Clone`,
  `Eq` and `PartialEq` to retain an owned, non-serializable source without copying
  private evidence. Move errors and match typed categories; producer failures
  retain both the primary cause and failed abort, with redacted diagnostics.
  Cleanup failure does not replace productive causality or prove removal.
- Optional producer-owned artifact staging for filesystem and S3 stores binds
  exact creation intent before returning a private admission receipt. Legacy
  mutators reject owned attempts; cancellation, errors and publication fences
  retain unresolved physical obligations. **Owned-state upgrade restriction:**
  upgrade every writer and maintenance process before using owned staging;
  older binaries reject its filesystem v2/S3 records. Preserve durable producer
  intents and roll forward; do not adopt existing legacy staging as owned.
  This does not enable the default database/memory history producer or expiry.
- **Breaking storage SDK 0.20:** upgrade all ten exact SDK dependencies together
  and implement the required `HistoryLifecycleStorage` control, audit, scoped read,
  publication and recovery contracts, including bounded native
  `admit_history_expiry` with atomic membership/audit retention and no payload
  removal. Its return type is now `HistoryExpiryAdmissionResult`: update
  adapters and consumers to handle bounded continuations even without an admitted
  batch, finish each finite pass, and restart to revisit late commits and closures.
  Holds, open/retained versions and oversized rows cannot pin every later page;
  subsequent native batches preserve all earlier retained membership.
  Implement exact nonproductive
  `TaskArtifactStore::abort_task` cleanup using the original attempt/task/claim. Deploy the new
  Project 3 migration offline and
  refresh grants and preserve signed format-3 authority for roll-forward recovery.
  Archive entries now preserve the original history publication and producer
  owners for both supported protocols, and retained collection expiry prevents
  archive fallback. Production remains Legacy; generic online expiry stays
  disabled until the remaining safety gates are qualified. See the 0.19 to 0.20
  adapter upgrade guidance.
  Upgrade every API, backup and publication producer before enabling expiry;
  retained expiry refuses subsequent Legacy startup.
- **Breaking (REST clients with closed task-kind enums):** the task vocabulary adds `history_expiry`.
  Regenerate clients from OpenAPI or extend closed task-kind enums before
  upgrading. Complete task-policy updates must include its capacity and
  scheduling weight; public and periodic submission remain disabled.
- Task execution accepts human submitters without querying a nonexistent
  service-account record. Service-account submitters still require the current
  enabled-state check before execution.
- **Breaking storage SDK 0.20 task vocabulary:** `history_expiry` adds a closed
  task kind, versioned payload/checkpoint reader and required
  `HistoryLifecycleStorage::process_history_expiry_task` and
  `HistoryLifecycleStorage::recover_history_expiry_task` capabilities. Complete
  adapters must also implement shared
  `HistoryLifecycleStorage::submit_history_expiry_task` admission.
  Preserve durable admission scope and optional scheduled policy roots through
  cleanup ownership changes. Add `policy` to scheduled-origin constructors and
  `admission_scope` to expiry discovery constructors (`None` for legacy values).
  Upgrade adapters and exhaustive kind matches
  together. Stop older API, worker, restore
  and administrator processes, back up the database, apply the Project 3 migration
  and refresh grants before starting matching binaries. Include the eighth kind and scheduling
  weight when editing task policy. Migration preserves all existing limits and
  adds one execution, 64 outstanding runs, 64 MiB resident capacity, one run per
  principal and weight one. Admission, required audit, exclusions and the original
  task checkpoint commit atomically; restart retains exact batch membership.
  Pending batches wait for independently protected execution, and task
  cancellation preserves every retained history obligation. Unknown payload or
  checkpoint versions stay unclaimed. Production workers keep their existing
  seven-kind support; manual/periodic admission and production physical cleanup
  remain disabled. Retained eighth-kind work prevents downgrade; preserve recovery
  evidence and roll forward.
- Historical population reads preserve explicitly selected logical class UUIDs.
  Retained expiry gaps require original authorization facts and configured
  permission checks; unproved correspondence remains unavailable. Supported
  logical restores may remap numeric object, collection and class coordinates
  only after validating all original UUIDs, relationships and restore provenance.
  Configured current and historical authorization still apply before any expired
  population response; reused IDs, changed identities and stale scopes fail closed.
- Scoped history policy revisions, bounded deadline inspection and issued
  preview/application with independent recovery protection; administrator holds
  preserve original creation and expiry clocks. Maintenance settles natural hold
  expiry once and protects its original audit fact independently. Physical history-expiry execution remains under
  development; see [scoped history retention](docs/history_retention.md).
  Inspection returns HTTP 409 when authority changes during its scan. An
  initialized independent checkpoint reports pristine history as protected.
  Workers now avoid a duplicate checkpoint capture when protected task
  cleanup shares the repository and history has no recorded decisions.
  During detail grouping, workers allow up to 300 ms between light sweeps
  so task claims and completions have more time to proceed (#561).

- **Breaking storage SDK 0.19:** all ten SDK crates advance together. Complete
  adapters must implement `HistoryArchiveStorage` with persisted catalogs,
  bounded captured hot inputs, generation-checked pins and original registered
  owner and application fences. Preserve bounded prepared-capture budget
  evidence through adapter errors and reauthorize before budget projections.
  Recheck original authority after external authorization, and retain bounded
  expired-capture cleanup when admission is rejected for insufficient capacity.
  Update exact SDK dependencies together; see
  `docs/storage_adapter_sdk.md` for the 0.18 to 0.19 upgrade. Deploy the
  Project 3 migration and refresh runtime grants. Production still uses
  Legacy before retained expiry. The adapter also checks the original history
  scope for OnlineV1. Production online expiry and live AWS retrieval remain
  disabled. Full #514 acceptance is still open.

- **Breaking storage SDK 0.18:** all ten SDK crates advance together. Complete
  external adapters must implement `ApiRequestAdmissionStorage`, carry the
  admitted request owner through productive execution scopes, and fence/settle
  issued work before releasing occupancy. Update exact SDK dependencies together;
  see `docs/storage_adapter_sdk.md` for the 0.17 to 0.18 upgrade contract.

- Shared admission occupancy for selected expensive authenticated API requests,
  with principal/deployment ceilings, fenced cancellation settlement, finite
  ingress/execution/publication allowances and administrator policy revision
  updates. This is a partial slice of #521; H5 scan/candidate and hard-heap
  acceptance and automatic crashed-owner reconciliation remain open. Lost owners
  remain charged until fenced operator recovery. Deploy the Project 3 migration and refresh
  runtime grants before upgrading. See `docs/api_request_admission.md`.

- Preserve exact offline deletion membership and original lifecycle audit facts
  in independent recovery evidence. Required audit failure prevents the transition
  or completion acknowledgement; unchanged retries retain their original event IDs.
  Administrator status reports retained evidence after ordinary event expiry.

- Add read-only `hubuum-admin --control-status` JSON reports for protected
  deletion recovery, bounded copy blockers and operator actions. Completion
  confirmation requires independently protected reapplication of the current
  application and remains independent of task-detail retention.

- Verified, chunked PostgreSQL export and backup outputs with bounded producer
  backpressure, streamed downloads, and durable cancellation/expiry cleanup.
  Templates replay indexed temporary files; backup capture reuses its row spool.
  Configure spool and worker resident limits with
  `HUBUUM_ARTIFACT_MAX_SPOOL_BYTES` and `HUBUUM_ARTIFACT_WORKER_RESIDENT_BYTES`.
- Protected idempotency receipts preserve retry behavior after task details expire.
  Authorized matching retries receive a minimal HTTP 410 response using the
  standard error/message envelope; changed requests conflict during their fixed
  deduplication window. Task/output cleanup
  uses protected bounded batches, honors holds and available outputs, and
  preserves retained decisions across backup recovery. Administrators can preview
  and enable receipt protection, set prospective policy, manage holds and run
  maintenance; see [task retention](docs/task_retention.md).
  Protected output cleanup includes physical artifact chunks, manifests and
  reservations; holds and producer grace cannot be bypassed by ordinary cleanup.
  Export and backup result availability starts at successful publication, so
  preparation time does not shorten the configured post-ready window.
  Concurrent receipt settlement does not prevent retention policy or hold
  updates; competing edits to the same decision still conflict.
  Cleanup shares its fixed row/byte budget across multiple protected manifests
  and coalesces their completion checkpoints; receipt retirement has a separate
  bounded metadata batch instead of inheriting the physical task-manifest limit.
  Concurrent protected admissions share bounded repository verification work
  while retaining each submission's exact generation and recovery checks.
  A small admission group allows up to 10 ms for concurrent reservations to join
  before acquiring the publication lock, reducing tiny checkpoint publications.
  Exact-ticket activations overlap under shared authority locks; retention changes
  and recovery remain excluded until those activations finish.
  Admission briefly waits for a contended cross-replica publication lock before
  returning HTTP 503 and groups requests that arrive during that wait, avoiding
  repeated full requests and checkpoint work during ordinary contention.
  Already protected requests at the head of an admission queue complete without
  republishing for newer requests; uncaptured requests retain their queue order.
  Checkpoint cleanup reuses at most three authenticated snapshot decodings while
  still checking current files, signing keys and supersession before collection.
  Protected maintenance checks for newly eligible work at the worker poll cadence
  after idle passes, avoiding the legacy output cleanup timer's five-minute delay.
  Productive or temporarily contended protected passes retry after a bounded
  100 ms publisher pause instead of waiting for the full idle poll interval.

- `--reapply-control` verifies retained deletion decisions against the current
  application image, independently protects completion, and reopens access.
  Logical restore reapplies later supported decisions before exposing data;
  unresolved identities and unsupported obligations remain quarantined.
  History-free restores preserve source-version ancestry through later backups
  so baseline version changes cannot bypass retained deletion decisions.
- Offline control recovery can retire crashed runtimes only after proving that
  every registered process in the same local repository domain has stopped.
  Requests, streaming bodies, administrator output and background producers carry
  their original application fence through completion.

- Administrators can remove one exact closed object-history version through
  `--delete-object-history-version`. The command requires drained runtimes and
  independent protection of both its intent and completion receipt. It removes
  only that hot history copy and keeps recovery quarantine active.

- Offline authenticated control recovery restores missing deletion authority.
  Configured API and worker startup checks independent recovery evidence; retained
  deletion decisions enforce deployment-wide recovery quarantine.

- Administrator commands can publish authenticated deletion-control checkpoints
  to an independent durable directory and verify recovered authority against the
  latest checkpoint. These checkpoint commands alone authorize neither physical
  cleanup nor quarantine release; see [deletion recovery](docs/deletion_recovery.md).
- Shared weighted task scheduling across worker replicas, principal start fairness,
  bounded overdue-task promotion, and live worker/reservation diagnostics.
  Small eligible pools share execution capacity without preempting existing work.
  Ordinary claims stop reading queue heads once service ordering determines the
  winner, reducing database work while preserving promotion and locking rules.
  The queue-head optimization also applies on PostgreSQL 16.
- Administrator task queue diagnostics expose `waiting_tasks` separately from
  queued work and occupied execution. The durable-wait storage foundation is
  dormant; current built-in producers do not create waiting tasks.

- Shared task admission and execution limits across API/worker replicas, with
  separate resident-byte and cumulative-work accounting, internal repair
  admission, and administrator policy/usage endpoints at
  `/api/v1/admin/task-capacity`. Policy and cumulative charges survive logical
  restore; stale claims cannot occupy capacity after reconciliation.

- The global audit event list can find retained lifecycle facts by their exact
  transition name and stable operation UUID, with permission-scoped totals.
  Collection audit readers can look up request acceptance, provider wait and
  readiness for their original collection, including the result deadline.
- Operators can retain read access to multiple registered warm archive
  filesystems while directing new movement to a replacement. Set
  `--history-archive-filesystem-reader` for each draining destination.

### Changed

- A waiting task retention status command can reserve the next checkpoint
  session ahead of new worker maintenance and task admission attempts. This
  reduces repeated busy responses during sustained cleanup (#561).

- `hubuum-admin --task-retention status` retries a busy publication lock
  for up to one second and verifies the report against a single checkpoint.
  Workers reuse the initial checkpoint for pending admissions and eligible
  receipts selected at the start of the sweep. Sweeps that expire receipts
  and purge task data now save one publication under the repository lock by
  protecting purge intents in the expiry checkpoint. After a partial task-detail
  purge batch, each worker groups new detail expirations for three seconds
  to conserve the limited number of recovery manifests. Existing purges and
  explicit administrator sweeps remain eligible immediately (#561).

- Protected task submissions already covered by a checkpoint and new
  submissions in the same batch can finish under one repository lock.
  The batch still serves at most 32 requests and verifies every task's
  generation independently (#561).

- **Breaking for storage adapters.** Implement the two lifecycle capacity
  operations on `EventFanoutStorage` and update dispatch and retention together.
  Apply the PostgreSQL migration before deploying the server. Drain retained
  reservations and subscription tombstones before downgrading. Existing
  subscriptions remain unchanged and live lifecycle delivery stays disabled.

- The restore coordinator waits 1.25 seconds between successful heartbeats
  during normal operation to reduce idle database traffic. A new drain may
  take up to 250 ms longer to detect. Once draining or in recovery quarantine,
  and after a failed heartbeat, the coordinator keeps the one-second interval.

- Exact and as-of collection archive queries reuse verified blocks shared by
  the segment header or index and the selected record. Each query still
  verifies its pinned version and charges every block fetched (#514).

- **Breaking for large synchronous history lists.** Collection, class, object,
  export-template and remote-target history, including the object population
  of a class at a requested instant and individual as-of versions, can return
  HTTP 413 above 64 MiB of source or 10,000 fetched rows in one request.
  Reduce the page size or narrow the history filter. An individual version
  larger than the allowance exceeds it even when selected on its own.

- **Breaking for large history navigation requests.** Class and object timeline
  markers now share the per-request history budget of 10,000 fetched rows and
  64 MiB of source. Lookahead and repeated authorization reads count even
  without totals. If a request returns HTTP 413, narrow the time window or
  reduce the page size. Storage adapters must charge only the projected marker
  fields before loading them (#521).

- **Breaking for oversized exact history reads.** A class or object history
  entry now charges the authorization marker and the full version against
  the same request budget. If the entry returns HTTP 413, use the timeline
  for metadata alone. Adapters must measure the visible version before
  loading its payload (#521).

- Large imports reuse their prepared JSON when matching protected task receipts.
  Requests issued before an upgrade keep their original idempotency fingerprints.

- **Breaking for large synchronous aggregates.** PostgreSQL now charges the
  scoped objects before filtering and grouping under the 64 MiB source limit.
  Counted continuations reserve a second pass. Requests over budget receive
  HTTP 413 with `api_capacity_source_bytes`. Narrow the class or token scope
  or omit the continuation total. Apply the grouped offline migration and
  reconcile runtime grants before starting the new server.

- PostgreSQL counts groups in the first page of a locally authorized object
  aggregate using the same grouped query. Cursor pages retain the total across
  the complete filtered result.

- **Breaking storage SDK change.** Implement
  `HistoryArchiveStorage::review_history_archive_destination` for fenced
  operator snapshots before upgrading a custom storage adapter.

- A warm archive worker can retire a closed hot version on its publication
  lease once earlier readers have drained and the published copy passes an
  independent readback. A blocked or interrupted retirement keeps its
  checkpoint and original deadline for a later worker.

- **Breaking for audit clients.** Audit lists, event details and structured searches return
  HTTP 413 with `api_capacity_source_bytes` when a page exceeds 64 MiB of
  authorized source data. Reduce the page size or narrow the filter. A single
  oversized visible event also exceeds the limit. Stop event writers for the
  retained-event size backfill and reconcile grants before restarting.

- Delayed archive retrieval now returns physical capacity after the final
  consumer leaves and the provider confirms the copy is settled. Lost
  dispatch replies keep their reservation. Stop archive producers to migrate
  and reconcile runtime grants. Downgrade refuses after the first physical
  settlement to preserve cumulative work accounting. **Breaking for custom storage
  and retrieval adapters.** Implement `HistoryArchiveStorage::confirm_history_archive_dispatch`
  and return per-block `HistoryArchiveDispatchReceipt` values from
  `ArchiveRetrievalProvider::dispatch` for acknowledged requests.

- **Breaking for clients that request large history totals.** An exact count
  above 10,000 visible matching collection, class, object, export template
  or remote target versions returns HTTP 413 with `api_capacity_candidates`.
  Page with `include_total=false` or narrow the revision filter. This includes class and object
  timelines, historical relationships and as-of class object populations.
  External policy decisions and token restrictions are applied before counting.

- **Breaking for clients that request large audit totals.** Exact counts return
  HTTP 413 with `api_capacity_candidates` above 10,000 visible matching events.
  Narrow the filters or page with `include_total=false` to read a larger result.

- **Breaking for object aggregate clients.** The class ID and class name
  endpoints accept up to 10,000 source objects in the selected class and token
  scope. A larger population returns HTTP 413 with `api_capacity_candidates`
  even for a single result page or a filter that matches nothing. Clients
  querying a larger population must select a smaller authorized object scope
  or move the analysis to an export. Computed and delegated aggregates share
  a 64 MiB limit across candidate projections, including repeated reads. The
  memory backend charges the scoped source objects. A larger capture returns
  HTTP 413 with `api_capacity_source_bytes`. Custom storage clients matching
  `ApiRequestRejection` must handle `SourceBytes`. Protected import retries avoid encrypting
  an already accepted request, and direct export submissions reuse the
  original request digest.
- **Breaking for deployments with an expensive-request output allowance above
  16 MiB.** Admitted responses now publish at most 16 MiB, including when the
  configured allowance is larger. Request smaller pages or use the existing
  export workflow for larger downloads. JSON serialization stops as soon as
  the response exceeds the effective limit.

- **Breaking storage SDK change.** Archive handoff recovery now checks the decoded
  collection version against the captured source before releasing the claim.
  Update callers of `HistoryArchiveRetainedHandoff::after_readback` to supply
  the decoded identity, interval, dependencies, and raw payload as a `HistoryArchiveFrame`.
  Source retirement also requires a fresh `ArtifactPublicationReceipt` in
  `HistoryArchiveRetiredSource::from_primary`. A replacement process can
  obtain it from the original filesystem using the settled handoff's reference
  and intent digest. For a task-backed handoff, the filesystem must also
  reproduce the response to the original publication challenge.

- Archive erasure planning now observes all selected versions in one storage
  snapshot, including when a publisher relocates a version during the scan.
  **Breaking storage SDK 0.20 change.** Custom adapters must implement
  `HistoryArchiveStorage::history_archive_rewrite_inventory` and release the
  snapshot before the planner opens any artifacts.
- PostgreSQL retains the digest and JSON-encoded length of 1–4 MiB collection
  history descriptions for archive verification. Apply the migration with
  history writers stopped to backfill existing rows before starting updated
  readers. Recreate disposable databases that used earlier archive drafts.
  Logical restore rebuilds the values from the restored history.

- **Breaking for older PostgreSQL archive readers.** New publications store
  compact per-resource catalogs with complete version UUIDs and payload digests.
  Stop old API, worker and recovery binaries, back up the database, apply
  the Project 3 migration, reconcile role grants and
  deploy matching binaries. Existing JSONB catalogs remain readable. Downgrade
  requires a pre-upgrade backup once packed rows exist.

- Task submissions use less temporary memory when hashing large JSON requests.
  Existing idempotency keys and stored request hashes continue to work.

- **Breaking for large imports and exhaustive storage SDK clients.**
  An import submission or its credential approval accepts up to 10,000 graph
  rows and nested preparation candidates combined. Larger requests return HTTP
  413 with `api_capacity_candidates`. Split large imports at dependency
  boundaries and use a distinct idempotency key for each new import.
  Use task discovery to inspect an older ambiguous submission. Update exhaustive
  matches on `ApiRequestRejection` to handle `Candidates`.
  [Counting rules and upgrade guidance](docs/api_request_admission.md#import-preparation)

- **Breaking for older experimental archive readers.** New history segments use
  64 KiB blocks and a v3 index. Only the fixed-width index is compressed.
  Upgrade every archive reader and recovery tool before publishing v3 segments.
  Readers continue to open the JSON v1 and fixed-width v2 formats.

- Experimental archive erasure can verify the same selected resource version
  in several published segments. Each physical copy counts toward one shared
  limit of 1,000 selected frames and 16 MiB before staging a replacement.

- Opening a retained history segment now reuses verified header and footer
  blocks while loading the index. Each new open and each subsequent record
  lookup still charges the bytes it fetches.

- **Breaking for experimental Windows history-aware HTTP runtimes:** owned
  publication now fails with HTTP 503 before history admission because bounded
  socket-abort retirement under backpressure is unqualified on Windows. Keep
  production registration Legacy; Windows OnlineV1 HTTP requires a separately
  qualified driver-cancellation mechanism. Ordinary Legacy HTTP is unchanged.

- **Breaking HTTP compatibility:** unsupported methods on known macro-routed
  endpoints now return HTTP 405 with an `Allow` header instead of HTTP 404.
  Clients that treated these responses as missing resources must handle 405.

- PostgreSQL computed-field rebuild and read-repair workers now read only the
  task settings row when selecting the size of each batch.

- **Breaking for project deployments using runtime admission overrides:** shared
  task capacity remains authoritative. Runtime task/backup per-user fields are
  read-only deployment seeds; update live limits through
  `/api/v1/admin/task-capacity` with its current policy revision. Existing runtime
  assignments do not overwrite shared capacity or reset accounted usage.

- **Breaking storage SDK and operational change:** upgrade all ten SDK crates to
  `0.14.0` together; adapters must implement atomic
  `observe_deletion_checkpoint` and preserve lifecycle event identities and recording
  times through recovery. Stop older producers, apply
  the Project 3 migration, reconcile grants and deploy matching
  binaries. Retain the independent repository; format-3 evidence prevents downgrade.
  See the [0.14 upgrade guide](docs/storage_adapter_sdk.md#upgrading-from-013-to-014).

- **Breaking configuration limit:** export and backup output settings now have a
  64 GiB format ceiling. Before restarting upgraded processes, reduce
  `HUBUUM_EXPORT_MAX_OUTPUT_BYTES` and `HUBUUM_BACKUP_MAX_OUTPUT_BYTES` values above
  `68719476736` and partition larger workloads. Tune shared capacity consistently;
  the format ceiling does not imply resource qualification at that size.
- **Breaking (storage SDK):** advance all ten SDK crates to `0.9.0` and implement
  the required artifact contract and verified completion variants. Follow the
  [0.9 upgrade guide](docs/storage_adapter_sdk.md#upgrading-from-08-to-09).
- **Breaking backup compatibility:** new backups use format 12, including portable
  retained export artifact frames. Upgrade restore binaries before consuming
  them; formats 6–11 remain readable. Restore assigns fresh physical artifact
  identities and retains earlier cleanup obligations.
- **Breaking operational change:** stop older API/worker processes and run
  `hubuum-admin --migrate` before starting matching artifact-aware binaries.
  Reconcile task-owned artifacts before downgrading. New export replay rows and
  backup source rows are capped at 4 MiB; related template input is capped at
  8 MiB per batch and hydrated output at 4 MiB per row. Narrow oversized queries.
- **Breaking operational change:** stop older producers, apply the
  Project 3 migration, reconcile grants and deploy matching binaries.
  Explicitly preview and enable finite legacy deduplication with the independent
  repository configured on every producer. Original terminal timestamps remain
  authoritative; old receipts may expire immediately. Existing task details
  remain grandfathered out of new expiry policy.
  Legacy backups with reminted task or principal identities remain quarantined
  when correspondence to retained purges or receipt owners cannot be proven;
  restore from a backup with matching stable identity evidence.
- **Breaking Rust SDK change:** upgrade all ten SDK crates to 0.16.0 and implement
  protected task admission, receipt/retention capabilities, composite checkpoints
  and combined exposure proofs. Policy replacement compares the policy revision;
  hold updates compare the captured hold decision, preserving concurrent receipts. See the
  [0.16 upgrade guide](docs/storage_adapter_sdk.md#upgrading-from-015-to-016).

- **Breaking operational change:** stop every older API, worker and administrator
  process, apply the Project 3 migration and reconcile grants,
  then start matching binaries. Configure the independent repository on all
  producers. Keep its stable `RUNTIME_LOCK` file; do not copy, replace or unlink it
  to clear registrations. Recovery always requires fresh application reapplication.
  History-free restore refuses to discard ancestry after 64 source versions;
  older derived versions without provenance remain quarantined when a retained
  deletion targets the same resource. Use a backup with proven ancestry that
  permits reapplication before reopening access.
  See [deletion recovery](docs/deletion_recovery.md).
- **Breaking Rust SDK change:** upgrade all ten SDK crates to 0.13.0 and implement
  application permits, runtime drain acknowledgements, reapplication/release and
  task-claim fencing in every adapter. See the
  [0.13 upgrade guide](docs/storage_adapter_sdk.md#upgrading-from-012-to-013).

- **Breaking Rust SDK change:** upgrade all ten SDK crates to 0.12.0 and implement
  protected runtime registrations and exact managed-copy prepare/cleanup in every
  complete adapter. Preserve registrations across logical restore and keep
  legacy unbound deletion obligations unchanged. See the
  [0.12 upgrade guide](docs/storage_adapter_sdk.md#upgrading-from-011-to-012).
- **Breaking operational change:** stop every older API/worker process, apply the
  Project 3 migration and reconcile grants before starting matching binaries.
  The migration rejects malformed or duplicate object-history version UUIDs;
  repair their identity provenance before retrying. Runtime registrations have no
  expiry: crashed processes or uncertain request/worker shutdown block offline
  cleanup. There is no force-clear operation or automatic quarantine release.
  Retain independent v2 control checkpoints; older binaries cannot read them.

- **Breaking Rust SDK change:** upgrade all ten SDK crates to 0.11.0 and handle
  `MaintenanceState::RecoveryQuarantine` in adapter maintenance, readiness, and
  worker gates. Follow the [0.11 upgrade guide](docs/storage_adapter_sdk.md#upgrading-from-010-to-011).
- **Breaking operational change:** stop runtime replicas, apply the Project 3
  migration, and reconcile split-role grants before restarting matching binaries.
  Deployments requiring physical recovery protection must configure
  `HUBUUM_CONTROL_RECOVERY_DIRECTORY` and `HUBUUM_CONTROL_RECOVERY_KEY` outside
  database backups on every runtime replica. Retained deletion intents prevent
  startup and ordinary exposure until lifecycle restrictions can be reapplied.

- **Breaking Rust SDK change:** the storage SDK moves to 0.10.0 and requires
  `DeletionControlStorage` for complete adapters. Upgrade all ten SDK crates
  together, preserve control authority across logical replacement, and implement
  the restore gate described in the [upgrade guide](docs/storage_adapter_sdk.md).
- **Breaking operational/API change:** stop API and worker replicas and back up
  the database before applying the Project 3 migration and role grants. Restart
  matching binaries together. Administrator policy updates must include the new
  `scheduling` object; internal repairs now also obey per-kind execution caps.
  See [task scheduling](docs/task_scheduling.md).
- **Breaking storage SDK change:** upgrade all ten crates to `0.15.0` together.
  Claims require `StorageTaskClaimRequest` with a stable worker-slot identity;
  adapters must implement durable scheduling and availability diagnostics. See
  the [0.15 upgrade guide](docs/storage_adapter_sdk.md#upgrading-from-014-to-015).

- **Breaking (REST clients with closed task-status enums):** task responses and
  cancellation requests support `waiting`. Regenerate clients from OpenAPI or
  extend task-status enums before enabling a wait-capable consumer. Waiting
  cancellation completes without an execution lease; private checkpoints and
  wake tokens are never exposed through the task API.
- **Breaking (supported Rust crates / storage SDK):** advance all ten SDK
  dependencies together to `0.17.0`. Adapters must implement
  `wait_task` and `resume_task`, preserve bounded typed checkpoints and original
  deadlines, and handle nonterminal `StorageTaskStatus::Waiting` without counting
  it as occupied execution. See the
  [0.17 upgrade guide](docs/storage_adapter_sdk.md#upgrading-from-016-to-017).
- **Breaking operational change.** Drain old workers before the offline
  Project 3 upgrade. Deploy matching API and worker binaries before enabling
  durable waiting. Current executors
  reject stored checkpoints they cannot interpret. Finish or
  cancel all checkpointed tasks before downgrade; migration rollback refuses to
  discard them. Logical backups retain terminal tasks only and do not resume
  pending waits after replacement.
- **Breaking operational change:** task capacity requires an offline upgrade.
  Stop API/worker replicas, back up the database, run `hubuum-admin --migrate`
  through capacity backfill and role grants, then start matching binaries.
  Per-kind active-task environment settings initialize the shared policy once;
  later changes use the revision-checked administrator endpoint. Existing work
  drains after limit reductions. See [task admission](docs/task_admission.md).
- **Breaking (supported Rust crates / storage SDK):** advance the coordinated
  train to `0.8.0`, implement `TaskCapacityStorage`, and remove the local quota
  argument from `StorageTaskCreateRequestBuilder::try_build()`. Preserve the new
  fourth element of `StorageError::into_parts()` when translating errors. Update all ten
  SDK dependencies together and follow the
  [0.8 upgrade guide](docs/storage_adapter_sdk.md#upgrading-from-07-to-08).

- **Breaking operational change:** logical identity backfill requires an offline
  upgrade. Stop older API and worker processes and take a database backup. For
  split roles, reapply generated role setup/grants SQL as the database
  administrator before migration so the owner can create the control schema. Run
  `hubuum-admin --migrate` to finish the resumable identity backfill, then start
  matching binaries. Internal resource, principal, task and historical-version
  UUIDs survive restore without replacing REST integer IDs or revision counters.
  See the [upgrade instructions](docs/logical_identity.md#upgrade-and-backup-compatibility).
- **Breaking backup compatibility:** new backups use format 11 with captured
  identity evidence. Upgrade restore binaries before consuming them. Formats
  6–10 remain readable through an isolated identity upgrade; ambiguous legacy
  references do not establish correspondence to existing archives or receipts.
- **Breaking (supported Rust crates / storage SDK):** advance the coordinated
  SDK train to `0.7.0`. Update all ten SDK dependencies together, implement
  `LogicalIdentityStorage`, use captured principal UUIDs for history-name
  resolution, and consume the validated restore replay as described in the
  [0.7 upgrade guide](docs/storage_adapter_sdk.md#upgrading-from-06-to-07).

### Upgrade

- **Breaking for Project 3 development databases and archive adapters.**
  Retired versions now carry the identity of the application dataset that
  supplied the hot row. Recreate disposable databases from the supported
  baseline and update archive adapters together. Preserve this identity
  during control recovery and rotate it on logical replacement. See the
  [adapter guide](docs/storage_adapter_sdk.md#retired-archive-reads-across-control-recovery) (#515).

- **Breaking for development databases.** Project 3 adds one offline migration,
  `2026-12-29-000001_workload_lifecycle`, to the existing `main` history.
  Stop writers, back up PostgreSQL and independent recovery material, run
  `hubuum-admin --migrate` through backfill and reconcile grants before
  restarting matching binaries. Recreate disposable databases from earlier PRs.
  Keep any retained installation offline with its matching binaries and backups.
  Never edit migration records. See the [upgrade guide](docs/deployment.md#project-3-workload-lifecycle).

- **Breaking deployment change.** The
  [task acknowledgement migration](docs/deployment.md#shared-task-acknowledgements)
  requires downtime. Stop all writers, take a PostgreSQL snapshot, run
  `hubuum-admin --migrate` and restart with matching binaries. Existing tasks
  start unacknowledged. On Project 3, preserve the independent recovery
  repository with the snapshot and apply the Project 3 migration.
  Returning to v0.0.27 requires restoring the snapshot
  and discards later writes.
- **Breaking storage SDK change.** External adapters must implement
  `TaskQueueStorage::task_review_cutoff` and `acknowledge_tasks`, persist the
  shared review timestamp and filter before counting and paging. Recheck
  the captured task UUID and detail visibility before acknowledging. See the
  [adapter migration guide](docs/storage_adapter_sdk.md#shared-task-acknowledgements).

### Fixed

- Authorized exact and as-of reads can reopen a verified warm version
  after signed control recovery on the same dataset. Existing reader handles
  remain invalid after recovery (#515).

- A rejected archive read now releases its reader once admission has
  finished. Previously, a denied request could keep the server waiting to
  retire a verified warm version until recovery (#515).

- The Project 3 memory backend now rejects a cancelled warm archive worker
  before it can reopen its claimed input or replay a catalog publication.
  A committed archive remains available to authorized readers (#515).

- When the server cannot confirm independent protection of a history policy
  change, administrators receive HTTP 503 with
  `history_policy_protection_unavailable`. Inspect the stored policy revision
  before retrying. The change may have committed before the response failed.
  The API error metric reports the same reason.

- Archive query submissions without a declared length now return HTTP 413
  with `api_capacity_input_bytes` when the shared input limit stops the
  upload. The separate 4 KiB archive query limit still applies.

- History policy updates now return 404 for an unknown review or one owned
  by another administrator even after the policy changes. Clients should
  handle an inaccessible, mismatched or expired review before retrying a
  stale revision (#513).

- Prometheus now counts all four history policy review rejections in
  `hubuum_api_errors_total`. Administrators can distinguish an unknown,
  expired, mismatched or stale review without exposing review identifiers
  in metric labels (#513).

- OpenAPI now lists the history section names that the server already sends,
  including `collection_history`. Regenerate clients that used the previous
  PascalCase enum values. Stored data and HTTP payloads are unchanged (#514).

- Physical recovery invalidates old lifecycle gap reviews, including retries
  of a previous acknowledgement. Operators must review visible gaps again.
  Recovery preserves the audit history and delivery reservations (#550).

- Memory storage includes archive queries in task output state filters.

- Logical restore discards pending audit purge claims and delivery review
  tokens. A pre-restore worker can no longer purge a different audit event
  that reused the same numeric ID. PostgreSQL rolls back a purge if any
  affected review token or the completion receipt fails to update (#550).

- Lifecycle delivery now reserves capacity and counts missed deliveries
  only for eligible event names with the matching action. Audit-only events
  such as policy reviews no longer use delivery capacity or inflate gap counts
  (#550).

- Gated history expiry workers rotate admission between policy scopes when
  they share one outstanding task slot. Previously the same scope could take
  every turn. Scheduled hot expiry remains disabled in production (#513).

- PostgreSQL reads a protected task and its submission receipt from the same
  snapshot. Retrying a submission during task completion could previously
  return HTTP 410 while the task details were still available (#561).

- Bulk acknowledgement excludes results still being finalized at review time.
- Event fan-out now respects lease ownership through dispatch. Delivery
  workers use PostgreSQL time and scan the due queue in bounded windows.
- In-memory retention preserves active deliveries and resumes interrupted
  batches. Manual retries can reopen exhausted deliveries once per request.
- Task filter documentation includes schema profiling and its output state.

- OIDC discovery now reports a missing UserInfo endpoint when the group
  mapping requires it. Sign-in and renewal reject malformed access and
  refresh tokens. **Compatibility change for OIDC providers.** Return nonblank
  printable ASCII tokens and use RFC 6750 syntax for bearer access tokens.
  Providers that keep the same refresh token must omit `refresh_token` or
  return a valid token instead of `null` or an empty string.
- OIDC debug logs distinguish discovery and token verification failures
  without recording credentials, claims or provider responses.

- Manual event-delivery retry now returns HTTP 403 and leaves the delivery
  unchanged if the destination grant has been revoked or an ordinary
  destination disabled. Restore access or enable the destination before retrying.

- Audit pages and totals from the memory storage adapter now honor revision
  filters and nested structured audit predicates.

- Archive erasure review reports readers of other versions that still need a
  shared segment, including after relocation. The review fingerprint changes
  when one of those readers releases or moves its pin. **Breaking for storage
  SDK adapters.** Include physical reader pins with `with_segment_readers`
  when building erasure inventories. Apply the Project 3
  migration when upgrading PostgreSQL.

- Archive erasure reviews now count query inputs that retain the selected
  version's data or authorization, including hot-only and expired inputs.
  PostgreSQL also recognizes pinned archive locations and unfinished publications
  when a restore represents the same resource or version UUID in uppercase.
  Reviewed cleanup and restore replay recheck for managed archive copies before
  removing the hot row, including copies restored after the original approval.
  **Breaking for storage SDK adapters.** Include retained query inputs and
  provider attempts in archive inventories, then recheck managed copies and
  holds in the removal transaction. Upgrade adapters, servers and workers
  together and apply the Project 3 migration.

- Managed erasure now preserves closed object-history rows under active
  retention holds, including when a restore brings a previously removed row
  back. Erasure also waits when historical ownership cannot rule out a hold.

- Archive erasure reviews count retained provider retrievals against each
  affected version, including after the last consumer withdraws. A pending
  physical retrieval blocks segment rewrite and changes the review fingerprint.

- PostgreSQL archive capture admission reclaims at most 16 expired source pins
  per cleanup pass, including when the planner uses a nested loop.

- Archive queries accepted on installations with protected history could fail
  during worker validation with `Service unavailable`. The worker now checks
  the submitting principal under the archive execution permit before reading
  the selected source.

- Archive query admission now measures its default 48-hour source window from
  the storage capture timestamp. A difference between the API and database
  clocks could previously reject a valid submission.

- Filesystem archive transfers keep their original claim if another catalogued
  version overlaps the version being handed off. Live retries and offline
  recovery both require an unambiguous version before releasing the claim.

- Version-pinned S3 artifact reads now reject a response whose object-version
  header is missing or differs from the requested version. Readers also reject
  a published S3 block index whose lengths or digests differ from the retained
  manifest.

- The single-host updater checks Caddy's published HTTP and HTTPS ports from
  the host before rolling a running deployment and before reporting success.
  Failed checks report the phase, Caddy container address and port mappings.

- Restore uploads reject oversized declarations before reading the body and return
  HTTP 429 when staging capacity is exhausted. Backup validation now runs on a
  blocking worker.
- **Breaking permission change.** Import planning now requires read access to
  collection and class selectors. Grant the read actions and parent collection
  scopes required by existing imports before upgrading.

- New online history expiry audit records hash the documented v1 membership
  bytes. Each copy-removal record identifies the exact version removed from
  that collection. Older protected intents replay their original audit records.
  **Breaking control-format change.** Upgrade server writers and recovery tools
  together before admitting new expiry batches. Older binaries cannot read the
  new intent encoding field.
- A filesystem archive producer can retry a committed handoff after later catalog
  updates if the catalog still contains its verified copy.

- **Breaking request-admission change.** Template export submissions now share
  the deployment, principal, time and byte limits for direct export submissions.
  Handle the documented capacity responses when posting to
  `/api/v1/export-templates/{template_id}/exports`. The worker loads the
  collection's rendering templates once the task starts.
- PostgreSQL now decodes each retained expiry decision once when reconciling
  history exclusions. Admission and restore check the original version, intent
  and interval before adding missing exclusions.

- Archive catalog publication rejects a batch that gives one history version
  conflicting formats or locations. Both adapters preserve the previous catalog
  and generation when they reject the batch.

- PostgreSQL object aggregates with computed filters can group matching rows
  when an earlier object has a large payload that the filter excludes.
- History recovery rejects missing policy revisions and expiry selections or
  size-pressure observations that cite a policy before it could have existed.
  Policy previews also reject false coverage, repeated versions, and eligibility
  counts or sampled decisions that contradict the recorded evidence. Decoding
  rejects schema-event clocks on ordinary history and invalid size thresholds
  in saved previews, and checks revision continuity when loading a policy catalog.
- History policy previews return HTTP 409 if they expire or lose hold protection
  before issuance commits. Recovery rejects retrospective policies whose original
  review is missing or inconsistent with the cutoff, revision or hold history.
- History recovery keeps the database quarantined when a restored checkpoint and
  local history disagree on whether policies, holds or size pressure authorized
  an expiry selection. Recovery checks each endpoint at the original selection
  revision and time, and rejects expiry IDs that reuse an applied review ID.
- History size accounting returns a validation error when a JSON number's
  expanded decimal representation exceeds the supported byte count.
- In-memory expiry scans check ordinary history row sizes without copying their
  payloads. Size accounting includes policy lookup in its five-second deadline.
- History policy inspection and previews omit copies already owned by expiry.
  A review that expires or loses hold protection during commit returns its
  specific conflict reason. Policy listing reports recovery when protected task
  authority is ahead of the primary and documents both pagination parameters.
- In-memory history expiry continues past concurrently removed rows within the
  original pass. New schema events keep distinct IDs after expiry removes the
  highest retained event.

- History expiry blocks templates and remote targets with unresolved class
  references. Memory storage also protects schema history when a retained
  revision's class is unresolved. PostgreSQL indexes this dependency check.
- New size-pressure audit events keep the policy ID across revisions and
  distinguish administrator observations from manual and scheduled worker runs.
- Retrying a hold release after it recorded natural expiry returns the original
  terminal hold even if the authority revision has advanced.

- History inspection returns HTTP 404 for unknown class and collection UUIDs.
  Policy preview issuance reports HTTP 429 when review capacity is exhausted.
- Pending history expiry reserves only the bytes currently charged to each
  policy. Artifact cleanup continues while the history checkpoint writer is busy.
- The Project 3 migration builds each history dependency index separately
  and checks rollback eligibility before dropping the task index.

- History-aware HTTP rejects queued follow-up requests on a connection that
  already started an owned response. The first response can drain and retire
  its publication without admitting another owner on the same connection.
- Gated history recovery can verify larger current/open inventories in bounded
  metadata pages instead of rejecting the whole inventory after 1,000 rows or
  1 MiB. All pages share the original scan clock and authority locks; quarantine
  remains until complete verification, and oversized identities or unresolved
  ancestry still block exposure. Production expiry activation remains gated.
- Bound gated history-expiry recovery maintenance to 16 retained intents per
  worker poll, rotating across the complete journal. Full or busy task admission
  no longer forces every queue claim to retry all 256 obligations. Existing
  authority, completion recovery and original deadlines remain enforced.
- Gated history expiry retries unavailable bounded age-source reads under the
  original task lease and deadline instead of permanently failing the task on a
  query timeout. Failed reads admit no partial membership or pressure state;
  required audit and admission-write failures remain fatal.

- Gated history expiry counts PostgreSQL JSON separator overhead in retained
  manifest, journal and control budgets. Large batches stop before the native
  byte limit and continue from the deferred row while preserving completion space.
- Administrator history accounting reports unavailable when its bounded native
  census query fails or times out, preserving shorter inherited timeouts and
  leaving no partial pressure or audit facts.
- Gated history expiry uses indexed open-copy dependency checks so large closed
  histories do not starve independently eligible age cleanup after accounting
  reaches its census budget.

- History control writes pin application authority before history authority,
  avoiding a deadlock between runtime registration and a later control commit.

- Gated history expiry avoids copying the retained journal during serialization
  and discarding complete ledger copies during exact receipt updates. Updates
  preserve validated fixed membership, original receipts and the existing array
  encoding while still enforcing encoded capacity and completion reserves.
  PostgreSQL captures decode directly into validated control and encode removal
  predecessors once, retaining the complete native outcome comparison.

- Native history expiry compares complete returned control against validated
  canonical control without decoding the retained ledger again for every copy.
  Physical replay preserves existing receipts and audits without rebuilding an
  unchanged logical transition or recapturing the complete checkpoint per copy.
  New first receipts still receive independent protection, and all exact outcome
  and final exposure checks remain enforced.

- Gated history expiry requests fresh receipt protection directly from the last
  exact-copy transaction instead of rereading advisory task progress for every
  removal. The transient request is not persisted or accepted as completion
  proof; restarted execution still protects the retained batch on entry.

- Gated history expiry uses ordered receipt lookups during exact-copy removal,
  recovery and audit generation, avoiding repeated full receipt scans across
  concurrent batches while preserving original membership and outcome facts.

- Gated history expiry reuses independently protected immutable membership during
  exact-copy removal and freshly protects every receipt before completion.
  Repository contention waits under the original task deadline instead of
  repeatedly suspending the batch; current eligibility and lease checks remain
  native to every deletion.

- Gated history expiry records oversized-source warnings through the supported
  running event action, preserving explicit diagnostics, deferred rows and
  continuation progress instead of failing on an unknown event action.

- Gated history expiry control reads retain their original owner across
  receipt-only progress. Policy, hold and exclusion changes still fence them;
  response and external producer scopes keep full-revision fencing. Deploy
  matching storage SDK adapters and the Project 3 migration together as part
  of the coordinated offline upgrade.

- Retained history visibility uses indexed exact-copy and restore-ancestor
  lookups, keeping bounded expiry scans responsive as exclusions accumulate.
- Gated history expiry retries temporary checkpoint contention and service
  unavailability under its original execution deadline instead of failing the
  task immediately. Each attempt rechecks authorization; permission denials
  remain terminal.
- History-aware queue claims, lease recovery, execution admission and expiry
  wait/completion transitions
  retry atomic control operations fenced by concurrent expiry, retaining the
  original application permit and execution deadline. A new publication follows
  positive settlement of the previous attempt; inherited producers are never
  restarted.
- Concurrent gated history expiry workers preserve the shared restore fence
  without deadlocking routine history readers or other workers.
- Gated history expiry reduces batch membership to the remaining retained
  completion capacity, preserving existing exclusions and reservations when
  workers select concurrently.

- History lifecycle inspection and native admission preserve zero-length deletion
  tombstones and their subsequent read exclusions. Unknown restore ancestry stays
  unresolved in previews, and memory policy commits recheck review and hold expiry
  under the commit lock, matching PostgreSQL.

- History inspection and policy previews preserve retained dependency blockers.
  Memory expiry admission counts skipped source rows against its scan limits,
  and concurrent policy updates cannot cause a false recovery-required status
  in policy listings.

- Task workers cooperatively stop and drain execution during shutdown or lease
  loss. Cancelled and timed-out backup/export attempts can confirm exact staging
  abort without reopening productive admission. Offline recovery retires local
  backup, metadata and archive-read owners only after exclusive process isolation;
  older parent-only renderer owners and unresolved external outcomes remain charged.
- Handler-local conditional mutations and export query limits retain their
  original history publication while binding additional restrictions. Nested
  work cannot discard an inherited condition or weaken an inherited limit.
  The memory adapter now enforces revision preconditions on user updates.
- History-aware backup and export tasks retain publication ownership through
  producer completion and final output publication or confirmed cleanup. Failed
  aborts and interrupted work remain charged; production expiry stays disabled.
- API occupancy and history publication/producer settlement validate their
  existing ownership without acquiring a fresh application permit. Cleanup
  remains independent of productive admission and API response buffering.
- Artifact downloads keep their reader inside the response stream and preserve
  the original execution scope. Disconnecting drops pending reads instead of
  detaching a producer; final-block and whole-stream verification remain required.

- Keep query-usage analysis available when a PostgreSQL index disappears during
  catalog inspection; omit vanished indexes from native resource coverage.

- Full-history backups omit export bytes as soon as retention hides their output
  and exclude audit events and deliveries for waiting tasks. Backup diagnostics
  and the operational contract report the supported versions, 6 through 12.
- Streamed export and backup downloads retain their original execution permit.
  Related-object exports support graph sort fields across pages, share one
  authorization candidate budget, and account for final template hydration in
  both the stage timeout and the reported duration.
- Runtime export and backup limits must fit the configured artifact worker
  reservation. Ordinary object-name lookups avoid history and audit admission
  limits. Artifact cleanup continues after a zero-block state transition, and
  idle worker polls avoid scanning historical principals.

- The runtime permission proxy preserves external task-read, bulk-read and
  cancellation decisions instead of substituting default owner/admin behavior.

- Runtime-settings refresh failures during application admission mark security
  policy stale. Reconciliation preserves an explicitly selected external
  permission backend when runtime ownership is released, rather than replacing
  it with a different global deployment default.

- Task cleanup reports retain their exact verified checkpoint instead of
  reacquiring a contended repository or mixing it with newer database state.
  Receipt expiry reuses existing protection only when it covers the selected
  revision and every fixed terminal anchor.

- Task claim and retention lookups use indexed UUID comparisons and queue order,
  avoiding repeated scans as retained removal decisions and queued tasks grow.

- Background task cleanup defers a contended checkpoint publication without
  aborting the worker's next task claim. Explicit cleanup commands retain their
  retryable refusal, and authentication or filesystem failures remain fatal.
- Task maintenance runs independently of queue claimants, so bounded cleanup
  and artifact work can finish without pausing the next task execution. Each
  maintenance pass retains its application admission and recovery checks and
  pauses for the configured worker poll interval before reacquiring the
  repository, allowing other publishers to make progress.
- Startup readiness requires every migration packaged with the adapter,
  preventing an incomplete schema from passing after parallel migrations are
  integrated.
- Artifact cleanup backs off after an empty batch using the configured output
  cleanup interval, avoiding an extra database acquisition on every idle worker
  poll while retaining bounded draining and retries when work remains.
- Restore and offline verification accept the original manifest exclusions in
  backup formats 6–11, including backups created before protected deletion
  authority was introduced. New backups retain the current format-12 manifest.

- Runtime safety checks reuse coordinator and worker database connections,
  avoiding extra connection acquisitions while workers are idle.

- Prevent an HTTP connection from being closed prematurely during graceful
  shutdown by updating the server dependency's connection accounting.

- Restore draining now waits for active HTTP handlers and streamed response
  bodies to finish or disconnect. Deletion recovery quarantine fences productive
  task transactions and output publication against committed deletion intents,
  while cancellation and failure settlement remain available. Apply the
  Project 3 migration and reconcile runtime grants before restarting
  matching workers. Permanent deletion remains disabled.

- Retained history and task-event actor names no longer attach to a different
  principal when a restore timeline reuses an integer ID. Historical relation
  endpoint hydration also requires the captured endpoint identity.

- Best-effort imports can resolve a parent collection by name after an
  earlier item failed to find it and a later item planned its creation.

- Imports on the experimental memory backend preserve concurrent writes.
  Restoring an import that used the last available result ID preserves its
  receipts and prevents a later import from reusing that ID.

- The experimental memory backend preserves identifier high-water marks across
  restores and rejects exhausted writes without publishing partial history or
  audit records. Live processes must acknowledge a new restore drain before
  it can complete.
- Memory audit pages honor the requested timestamp and ID sort, include events
  at time-window boundaries, and preserve the full visible total on continuation.
- On the memory backend, a failed event configuration change preserves the
  previous settings. Deleting a subscription in the wrong scope leaves the
  subscription and its pending deliveries intact.

### Security

- Treetop checks spanning multiple batches now fail closed when the server
  reports different policy versions. Retry the request after the policy
  rollout stabilizes. This prevents combining permissions that never applied
  together, including access to historical collection names.

- Server and administrator help hide secret environment values, including
  database credentials, telemetry headers, TLS passphrases and recovery paths.

- Upgraded OIDC public-key validation and signature verification to `rsa` 0.10
  to resolve [RUSTSEC-2023-0071](https://rustsec.org/advisories/RUSTSEC-2023-0071.html).
  Hubuum used only public keys in production. Source builds temporarily fetch
  a pinned [OpenID Connect revision](https://github.com/ramosbugs/openidconnect-rs/pull/259)
  from GitHub.

- **Project 3 rollback requires a matching database.** Back up PostgreSQL
  and the independent recovery repository together before upgrading.
  After [independent object collections](docs/deployment.md#independent-object-collections)
  are installed, the old ownership revert command refuses to run. Do not restart v0.0.25 on a
  Project 3 database.
- Lifecycle audit events require direct access to their collection. Only
  unscoped administrators can read system lifecycle events. Related-collection
  membership grants no access to those events or their totals.

## [0.0.27] - 2026-12-15

### Fixed

- A shared class such as `Host` can once again have objects owned by different
  organizations. When creating an object by class ID or name, omit
  `collection_id` to use the class collection or specify another collection
  with `CreateObject` on both the class and the destination. Object names
  remain unique within the class.
- Moving a populated class keeps each object's collection and revision intact.
  Transfers still require `UpdateClass` and `DeleteClass` on the source and
  `CreateClass` on the destination. The new class owner can delete the class
  and all its objects, including those in other collections.
- Object aggregates respect each object's visibility. Imports and backups
  preserve independent collections.

### Upgrade

- **Breaking deployment change.** [Stop all writers, take a snapshot and migrate offline](https://hubuum.github.io/hubuum/v0.0.27/deployment/#independent-object-collections).
  Save the configuration and keys. Run v0.0.27 `hubuum-admin --migrate` and
  start matching binaries. Returning to v0.0.26 requires restoring the
  pre-upgrade snapshot and discards later writes.
- From v0.0.25, use the v0.0.27 administrator directly. Installing v0.0.26
  first or running standalone Diesel migrations can reject existing objects.
  Review the [other v0.0.26 upgrade requirements](https://github.com/hubuum/hubuum/releases/tag/v0.0.26),
  including remote PostgreSQL verification. Use the [v0.0.27 updater](https://hubuum.github.io/hubuum/v0.0.27/deployment/#updates)
  for single-host deployments.
- **Breaking storage adapter change.** Validate the class and collection
  references independently. Preserve object ownership during class moves and
  backup replay, filter aggregates by object visibility and retain the class
  deletion cascade. See the [adapter guidance](https://hubuum.github.io/hubuum/v0.0.27/storage_adapter_sdk/#independent-object-collections).

## [0.0.26] - 2026-12-15

### Security

- **Breaking change for class moves.** Only empty classes can change
  collections. Moving a nonempty class returns HTTP 409. Grant
  `DeleteClass` and `UpdateClass` together on the source and `CreateClass`
  on the destination. **This migration requires downtime.**
  Stop all writers and
  [check existing ownership](https://hubuum.github.io/hubuum/v0.0.26/deployment/#check-class-ownership-before-upgrading).
  Resolve mismatches before retrying the upgrade. For a return to v0.0.25,
  run [`hubuum-admin --revert-class-ownership`](https://hubuum.github.io/hubuum/v0.0.26/deployment/#revert-class-ownership-for-v0025)
  from v0.0.26 while writers are stopped. This reverses only the ownership
  migration in place and preserves subsequent writes without a database
  snapshot or restore.
- **Breaking database connection change.** Remote runtime, restore and
  migration connections require verified TLS, including when `sslmode` is
  omitted or set to `prefer` or `require`. Configure a trusted CA and matching
  hostname for [remote PostgreSQL](https://hubuum.github.io/hubuum/v0.0.26/deployment/#existing-postgres).
  Use `sslmode=disable` only on intentionally unencrypted networks. Refresh
  managed single-host configuration before starting new containers.
- **Breaking export changes.** Reduce oversized export pages or includes to
  fit the 16 MiB capture budget and total hydration limit. Repeated metadata
  and path objects count toward the byte limit. Export queries
  now default to a 10-second timeout, configurable with
  `HUBUUM_EXPORT_DB_STATEMENT_TIMEOUT_MS`. CSV templates escape cells
  automatically, including inside macros and captured blocks. Remove manual
  cell quoting and use one expression per cell.
  All export downloads disable caching and content sniffing.
- **Breaking import access change.** Scoped credentials must cover the
  original import scope to read retained details and item results. This also
  applies to import detail filters and idempotent retries. Use an unscoped
  credential for unscoped imports.
- **Breaking Treetop change.** Configure an HTTPS endpoint outside loopback
  and ensure direct connectivity. Startup requests no longer use proxies or
  follow redirects.
- Protect archive directory permission changes, redact sensitive outbound
  headers and event sink URLs, restrict the template worker override in
  production, and update `lettre` and `ecdsa`.

### Changed

- Container builds and static binaries built with Docker use ThinLTO and
  serialize the final builds to lower peak memory. Native builds retain fat LTO.
  Docker build contexts now exclude local `.env` files and `.worktrees/`.
- Account-wide login lockouts use the configured base duration on every
  occurrence. Network-specific throttles retain exponential backoff.
- **Breaking installation change.** Select a server tag or image explicitly
  for new single-host installs. Replace `latest` or untagged server images
  with a version tag or digest. For the first upgrade, download and run
  `scripts/update-single-host.sh` from the v0.0.26 server tag. Subsequent
  updates use the saved or requested server tag for the installer and check
  helper digests before rollout. See [Updates](https://hubuum.github.io/hubuum/v0.0.26/deployment/#updates).
- **Breaking filter limit.** Split oversized JSON list filters into requests
  of at most 1,024 entries each.

### Fixed

- Collection lists now apply explicit permission filters to both results and
  totals, including when a token restricts the caller's permissions.
- The memory storage adapter now grants collection owners access on creation
  and applies catalog and relation filters before counting and paging.
  Related classes and objects honor traversal depth, visibility and cursors.
  Related-object includes and template hydration respect per-root limits and
  path selection.
- Rust SDK cursor values now compare equivalent decimal and nested JSON
  numbers consistently. Encoding rejects invalid or out-of-range decimals.
  Graph capture reports serialization failures separately from size limits.
  See the [adapter checks](https://hubuum.github.io/hubuum/v0.0.26/storage_adapter_sdk/#catalog-and-relation-query-checks).
- Apply inherited collection permissions consistently to resource checks and
  preserve literal question marks in relation pagination cursors.

## [0.0.25] - 2026-12-09

### Added

- People can sign in with Keycloak OIDC, a GitHub.com OAuth App, or an OAuth
  provider with a compatible JSON user profile. The server handles the browser
  exchange for the CLI and frontend. Local and LDAP password login remain
  available. [Choose and configure a login method](https://hubuum.github.io/hubuum/v0.0.25/authentication/).

- Clients can discover login methods, complete a browser sign-in by polling or
  through a registered frontend return target, and revoke the issued session
  after a lost response. Local, LDAP and Keycloak users can approve a specific
  credential operation after fresh authentication. GitHub and generic OAuth
  return `capability_unsupported` for this operation.
  [Authentication interactions](https://hubuum.github.io/hubuum/v0.0.25/authentication_interactions/).

- Local administrators can test a provider with a real sign-in, inspect the
  identity and group preview, then activate the verified configuration. Treetop
  connection changes use the same candidate workflow. Offline recovery can
  restore local login and authorization.
  [Administer security settings](https://hubuum.github.io/hubuum/v0.0.25/security_candidates/).

- Keycloak webapps can present user access tokens to supported catalog
  operations. Configure the audience and allowed calling clients, then have
  each user sign in to Hubuum through that provider first.
  [Delegated access](https://hubuum.github.io/hubuum/v0.0.25/authentication/keycloak/#delegated-access-for-a-webapp).

- OIDC providers can use ML-DSA-44, ML-DSA-65 or ML-DSA-87 signatures for
  login and refresh. The tested stock Keycloak configuration uses RS256.
  [Signing algorithms and key rotation](https://hubuum.github.io/hubuum/v0.0.25/authentication/keycloak/#signing-algorithms-and-transport).

- The development Compose stack and single-host installer pass hosted login and
  runtime provider policy settings to the server. Single-host frontend deployments
  can also set the public browser origin and BFF return target. Development
  Compose sets PostgreSQL 18’s data directory to the existing volume mount so
  a fresh installation starts successfully. See the
  [authentication setup guide](https://hubuum.github.io/hubuum/v0.0.25/authentication/).

### Changed

- **Breaking deployment change.** Upgrading from v0.0.24 adds one offline
  PostgreSQL migration, `2026-12-06-000001_external_authentication`. Back up the
  database and deployment configuration, stop all API and worker replicas,
  migrate and reconcile role grants, then start matching binaries. Rollback
  requires the pre-upgrade snapshot. Rebuild development databases that ran
  preliminary authentication migrations or restore a snapshot taken before
  those migrations. [Upgrade and recovery](https://hubuum.github.io/hubuum/v0.0.25/security_candidates/#upgrade-and-recovery).

- **Breaking (deployment and administrator clients):** authentication preflight
  writes and direct authorization/security-group edits now require the candidate
  workflow. Legacy writes return HTTP 409.
  Stop all older replicas before the security-candidates migration,
  upgrade OpenAPI clients and complete Rust storage adapters, and explicitly allow
  private authentication targets when needed. Provider changes revoke affected
  external credentials while retaining manual grants. See
  [upgrade and recovery](https://hubuum.github.io/hubuum/v0.0.25/security_candidates/#upgrade-and-recovery).

- **Breaking for storage adapter authors.** Upgrade all ten SDK crates together
  from `0.7.0` to `0.11.0`. Implement candidate activation and recovery, durable
  interactions and approvals, identity and membership verification, coordinated
  LDAP refresh, and the encrypted upstream credential lifecycle on every
  backend. Handle client-bound refresh and replay, capture grants during local
  revocation, and update exhaustive signing-algorithm matches. The
  [adapter upgrade guide](https://hubuum.github.io/hubuum/v0.0.25/storage_adapter_sdk/#upgrading-from-07-to-011)
  covers the required operations, result variants and transaction boundaries.

- **Breaking for deployments restoring OIDC or OAuth users.** Configure matching
  scope names, provider kinds and identity namespaces at the destination.
  If a backup contains browser scopes without namespace evidence, take a new
  backup after upgrading the source. [Backup and restore](https://hubuum.github.io/hubuum/v0.0.25/backup-restore/).

### Fixed

- Replicas coordinate LDAP eligibility checks and discard outdated directory
  and browser renewal results. Provider outages respect the configured
  maximum age for cached memberships. A group mapping change requires fresh
  verification, including for queued work.

- A browser can resume a pending provider sign-in after a lost response.
  Unchanged providers keep their credentials across configuration changes.
  A due eligibility check can use another session’s available grant when the
  first grant has expired or is waiting to retry.

- Local logout, bulk revocation and cleanup of an orphaned session commit
  during a provider outage. Explicit revocation uses the captured credentials
  and original provider settings. Keycloak renewal discards unused grants
  locally to preserve shared upstream sessions. [Keycloak session behavior](https://hubuum.github.io/hubuum/v0.0.25/authentication/keycloak/#freshness-refresh-and-logout).

- LDAP metadata edits preserve a saved bind credential when both password
  fields are omitted. Candidate verification supports multiple browser
  providers and complete group previews. Treetop candidates using system
  trust can be verified while the optional deployment CA is unavailable.

- HTTPS endpoints with literal IPv6 addresses now use the configured
  private-target policy.

- PostgreSQL records token revocations at or after issuance when password resets,
  logouts and other revocations overlap token creation. The offline migration
  repairs retained tokens whose revocation timestamp preceded issuance, so their
  metadata can be read again. These tokens stay revoked.

- Restore draining now counts admitted HTTP requests until their handlers return,
  preventing restore replay from overtaking active interaction requests.

### Security

- **Breaking for provider administrators.** Saved LDAP and browser credentials
  are bound to their original destination. Supply a replacement when changing
  the bind account or client, and supply the acting local administrator’s
  current `admin_password` when assigning a secret alias. Verify existing LDAP
  selections to bind their directory identity. Use a new scope for a different
  directory and recreate pending candidates after upgrade.

- **Breaking for delegated Keycloak clients.** Set the access-token lifespan
  to 15 minutes or less. Delegated verification caches issuer keys and has a
  separate concurrency limit from interactive sign-in.

- **Breaking for OIDC deployments with incompatible signing keys.** Advertise
  the configured algorithm in discovery, publish its matching public key, and
  use distinct key IDs during rollover. Replace RS256 keys shorter than 2048
  bits. Upgrade replicas and administrator clients before selecting ML-DSA.

- **Breaking for GitHub OAuth callbacks.** The callback must include the
  issuer `https://github.com/login/oauth`. Upgrade all replicas and start a
  fresh sign-in for expired or failed interactions. OAuth token and profile
  responses require one JSON media type. [OAuth provider requirements](https://hubuum.github.io/hubuum/v0.0.25/authentication/oauth/).

- Hosted approval pages identify polling clients as unverified and display the
  registered return origin for frontend sign-in. Users should enter only a code
  shown by an application they opened. Restart pending external logins after
  upgrading. Invalid refresh credentials cannot trigger upstream renewal.

- Runtime Treetop connections can trust only the deployment CA bundle. Default
  outbound screening blocks local-use NAT64 and IPv6 site-local destinations.
  [Authentication upgrade and security](https://hubuum.github.io/hubuum/v0.0.25/authentication/security_review/).

- Update `curve25519-dalek` to 5.1.0 to fix incorrect scalar multiplication
  in its x86-64 AVX-512 backend.
  [RustSec advisory RUSTSEC-2026-0620](https://rustsec.org/advisories/RUSTSEC-2026-0620)

- Hosted browser interactions use `cookie` 0.18.3 or later in the 0.18 series.
  Hubuum uses opaque session cookies and does not enable private cookie jars.

## [0.0.24] - 2026-12-08

### Added

- `hubuum-server --validate` checks the selected role, required secrets,
  listener configuration and storage readiness, then exits before starting
  workers or serving traffic.

### Changed

- **Breaking deployment change.** Every API and worker requires a resolvable
  32-byte key named by `HUBUUM_RUNTIME_SETTINGS_ENCRYPTION_KEY_REF` at
  startup. Provision the same key on all replicas before upgrading. The
  single-host installer generates and preserves it. Credential-bearing import
  requests are encrypted when queued. Drain older requests before upgrading.

- PostgreSQL computed-field rebuild and read-repair workers now read only the
  task settings row when selecting the size of each batch.

- **Breaking change:** Review credentialed URLs before upgrading. Replace dynamic
  query names and template control blocks with literal parameter names and value
  expressions. Credential-bearing remote targets now bind the rendered request to the
  administrator-approved path prefix, not only the origin, preventing
  server-held credentials from being sent to other endpoints on the same
  service.
- **Breaking change:** Configure external scraper networks using
  `--metrics-allow-cidr` during installer refresh. The single-host installer restricts `/metrics` to `--metrics-allow-cidr`
  (default: the container bridge subnet) and disables the per-IP and
  per-subnet login scopes that would otherwise turn a shared proxy address
  into a deployment-wide lockout.

### Security

- Update aHash to 0.8.14, which includes the fix for collisions in its AES
  hashing implementation. [Upstream release notes](https://github.com/tkaitchuck/aHash/releases/tag/v0.8.13)

- Require `serde_json` 1.0.157 or later to validate raw JSON read from a map
  and prevent a stack overflow when parsing untrusted JSON.
  [Raw JSON advisory](https://rustsec.org/advisories/RUSTSEC-2026-0649.html) ·
  [Stack overflow advisory](https://rustsec.org/advisories/RUSTSEC-2026-0650.html)

- **Breaking for legacy TLS clients.** The OpenSSL HTTPS listener supports TLS 1.3 and hybrid key exchange
  with compatible peers and OpenSSL builds. Its minimum TLS version is 1.2.
  Upgrade clients that require TLS 1.0 or 1.1. TLS 1.2 clients that offer only
  CBC suites or static RSA key exchange must enable a supported suite, such as
  `ECDHE-RSA-AES128-GCM-SHA256` for a server with an RSA certificate.

- Update `pin-project-lite` to 0.2.19, which rejects incompatible macro options
  that could violate Rust's pinning guarantees.
  [Upstream release notes](https://github.com/taiki-e/pin-project-lite/releases/tag/v0.2.19)

- HTML export output is served with a sandboxed
  `Content-Security-Policy`, `X-Content-Type-Options: nosniff`, and
  `Cache-Control: private, no-store`, so template-authored markup cannot run
  with the API or frontend origin.
- Outbound HTTP screening now rejects 6to4, Teredo, ORCHID and the deprecated
  6to4 relay anycast range.
- Webhook `Retry-After` hints are clamped to one hour so a remote endpoint
  cannot park its delivery indefinitely.
- PostgreSQL cursor text and JSON literals now use escaped string syntax, so
  they remain safe if a deployment disables `standard_conforming_strings`.
- Deployment-configured files read through the bounded-file helper now reject
  a path replacement between inspection and open while still following
  administrator-managed symlinks.

- Remove the unused Actix Web cookie feature and its dependency on
  `cookie` 0.16.2 (RUSTSEC-2026-0594).

- **Breaking change:** Scoped credentials can list and read only tasks
  submitted by their principal, including with delegated authorization. Use
  an authorized unscoped credential for cross-principal task management.
- Login performs the dummy password verification for accounts with a missing
  or unusable hash, removing a timing oracle for anonymized accounts.
- **Breaking change:** Reading group membership now requires an administrator
  or a member of that group. Use an authorized identity for directory queries.
- Trusted-proxy resolution falls back to the connection peer when every
  forwarded hop is trusted, and the documentation warns against broad
  `HUBUUM_TRUSTED_PROXIES` ranges.

- Require `url` 2.5.9 or later to fix a stack overflow during URL origin
  calculation (RUSTSEC-2026-0592).

- **Breaking deployment change.** Template rendering requires working host
  isolation. Enable seccomp in Linux deployments, allow the worker to install
  its macOS sandbox, or provision AppContainer access to the Windows worker
  executable and a writable local profile for the service account as described
  in the template worker guide.

### Fixed

- The single-host updater checks Caddy's published HTTP and HTTPS ports from
  the host before rolling a running deployment and before reporting success.
  Failed checks report the phase, Caddy container address and port mappings.

- Restore uploads reject oversized declarations before reading the body and return
  HTTP 429 when staging capacity is exhausted. Backup validation now runs on a
  blocking worker.

- Best-effort imports can resolve a parent collection by name after an
  earlier item failed to find it and a later item planned its creation.

- **Breaking permission change.** Import planning now requires read access to
  collection and class selectors. Grant the read actions and parent collection
  scopes required by existing imports before upgrading.

- Imports on the experimental memory backend preserve concurrent writes.
  Restoring an import that used the last available result ID preserves its
  receipts and prevents a later import from reusing that ID.

- The experimental memory backend preserves identifier high-water marks across
  restores and rejects exhausted writes without publishing partial history or
  audit records. Live processes must acknowledge a new restore drain before
  it can complete.
- On the memory backend, a failed event configuration change preserves the
  previous settings. Deleting a subscription in the wrong scope leaves the
  subscription and its pending deliveries intact.

## [0.0.23] - 2026-11-21

### Security

- Require Actix HTTP 3.21.3 or later to fix malformed chunked request framing
  and request-header timeout bypass on persistent HTTP/1 connections
  (RUSTSEC-2026-0552, RUSTSEC-2026-0553 and RUSTSEC-2026-0554).

- Require `lettre` 0.11.24 or later for the email event sink to fix SMTP reply
  handling, message and address encoding, and unbounded response buffering
  (RUSTSEC-2026-0560 through RUSTSEC-2026-0565).

### Added

- Administrators can change `pagination.max_page_limit` together with
  `default_page_limit` through runtime settings, without restarting. Explicit
  client limits are clamped to the runtime maximum, bounded by the deployment's
  `HUBUUM_MAX_PAGE_LIMIT`. Discovery and client/admin configuration report the
  effective limits. Partial edits preserve omitted fields, and in-flight
  requests retain their original limits. Existing default-only settings and
  requests remain supported. Upgrade all API and worker replicas before setting
  a runtime maximum; older binaries cannot read the extended persisted policy.

- Runtime policy groups now cover log filters; metrics enablement/path; proxy
  trust and client allowlists; traversal depth; task lease/heartbeat, polling,
  recovery, reindex batches and admission limits; remote-call limits; token
  issuance/retention; login limits; event batching/delivery/retention/archive;
  export/template budgets; and backup/restore limits. Changes are validated,
  revisioned, audited and exposed through discovery and effective configuration.
  Requests/jobs retain their snapshots, batch changes wake idle workers, and
  sensitive policy edits require a local administrator with recovery access.

### Changed

- The server image uses Alpine 3.24.4 and the Rust 1.100 builder. The
  single-host installer pins Caddy 2.11.9, PostgreSQL 18.7, Valkey 9.2.0,
  Prometheus 3.16.0, and Grafana 13.3.1 by digest. Existing installations
  can apply new pins with the corresponding image overrides.

- Backup, query-usage analysis, and administrative schema endpoints now return
  HTTP 403 for scoped tokens and non-administrators before looking up the
  requested resource. Unscoped administrator service accounts retain access.

- **Breaking (REST clients with closed runtime-setting enums):** runtime-setting responses and discovery add operational policy groups and effect values.
  Regenerate administrator clients from the updated OpenAPI document or accept
  the new runtime-setting group and effect values before upgrading the server.
- **Breaking deployment change:** the runtime-policy migration adds group rows
  older binaries cannot read. Stop older API and worker replicas before applying
  `2026-11-10-000001_runtime_policies`, then deploy upgraded binaries everywhere.
  Rollback after editing a new group requires an upgraded binary or database
  backup because append-only audit history is preserved.
- **Breaking deployment change:** worker-only processes now bind their HTTP
  listener even with metrics disabled, supporting later runtime enablement.
  Assign distinct `HUBUUM_BIND_IP:HUBUUM_PORT` endpoints or separate network
  namespaces to workers that previously shared a host and port.
- Runtime configuration uses common validated policy definitions for persistence
  and discovery. Existing network/path validation is shared with storage;
  deployment-only lifecycle settings and secrets remain outside runtime editing.

### Fixed

- The single-host installer now saves explicit `--caddy-image`,
  `--postgres-image`, and `--valkey-image` overrides when refreshing an
  existing installation.

- Rendering tests use Cargo's reported template-worker path, supporting the
  relocated test executables introduced by Cargo 1.100.

- Shared login reservations retain their original expiry when runtime rate-limit
  windows change, so in-flight failures still count toward the captured policy.
- Shared login lockouts keep their expiry when overlapping requests finish under
  shorter runtime policies. Backup and restore requests retain their captured
  limits when runtime ownership changes during authentication.
- Metrics remain available after runtime-settings refresh failures, with network
  access controls still enforced. Runtime metrics paths retain their maintenance
  exemption during destructive restores.
- Stale-policy rejections remain visible in HTTP request metrics and tracing.

## [0.0.22] - 2026-11-09

### Added

- Administrator clients can discover runtime settings through
  `GET /api/v1/admin/runtime-settings/schema`, including JSON Schema types,
  deployment bounds, defaults, and application timing. Generic group reads and
  revision-checked `PATCH /api/v1/admin/runtime-settings/{group}` preserve omitted
  fields. Authentication continues to require its dedicated preflight workflow.
- Every discovered runtime setting includes a readable label and operational
  explanation; enum choices include help for each supported value.

- Administrators can change selected shared settings without restarting any
  replica. The default page size (`pagination.default_page_limit`) and query
  observation enablement, sampling interval, predicate budget, capacity, and
  retention are runtime settings. Use `GET /api/v1/admin/runtime-settings`, then
  `PUT /api/v1/admin/runtime-settings/{pagination,query_observations}` with an
  `expected_revision`, or `DELETE` to return a group to deployment
  configuration. Updates are validated against deployment ceilings,
  revision-checked (stale revisions return `412` with `current_revision`), and
  committed together with a durable audit record. Read the records through
  `GET /api/v1/admin/runtime-settings/history/{group}`. Replicas apply committed
  changes on notification or within 30 seconds. API requests resolve page
  limits once, when they start, including deferred searches in streaming
  responses. `GET /api/v1/admin/config` reports each group's
  source, revision, mutability, and effective value, and whether the responding
  replica's applied state is current or stale. `GET /api/v1/config` reports the
  effective default page size. Runtime settings survive restores and are
  excluded from portable backups. Startup configuration still applies until an
  administrator adopts a value; replica startup never overwrites shared
  settings. See [runtime settings](docs/runtime_settings.md).
- Administrators can select authentication providers and the authorization
  backend at runtime. Existing LDAP identity-scope names, including names with
  dots, Unicode, or more than 128 bytes, remain valid for deployment references
  and runtime adoption. Deployment and runtime providers share identity-scope
  validation. LDAP provider updates are validated and connection-tested
  before persistence; bind passwords are encrypted at rest using a
  key identified by an immutable secret reference. New requests use
  applied settings, and authorization initialization failures fail closed.
  Configure `HUBUUM_RUNTIME_SETTINGS_ENCRYPTION_KEY_REF` and retain prior key
  references and key material while stored credentials depend on them. See
  [runtime settings](docs/runtime_settings.md).

### Changed

- **Breaking (templates):** MiniJinja 3.1 charges fuel for string processing,
  allocations, output, and work inside filters and operators, in addition to
  instructions. Existing templates can exhaust their unchanged fuel allowance.
  Reduce their processed data or review and increase `HUBUUM_EXPORT_TEMPLATE_FUEL`;
  heap and output guards remain independent. Review rendered output for the
  upstream changes to escaping, ordering, and null/undefined handling. See
  [MiniJinja 3.1 release notes](https://github.com/mitsuhiko/minijinja/releases/tag/3.1.0).

- **Breaking for deployments with oversized pagination defaults:** deployment
  configuration and runtime settings now share default-page-size validation.
  `HUBUUM_DEFAULT_PAGE_LIMIT` must be between 1 and 4,294,967,295 and cannot exceed
  `HUBUUM_MAX_PAGE_LIMIT`. Reduce larger configured defaults before upgrading.

- **Breaking for unreleased runtime-settings clients:** authentication provider
  requests now require explicit `source` and `enabled` fields. Deployment
  definitions are read-only through the API; activation persists across restart,
  and editing a definition requires explicit runtime adoption. Existing stored
  definitions remain runtime-owned and enabled. Update clients and provision a
  local password-capable administrator before upgrading: authentication and
  authorization changes, including releases, now require that recovery identity.
  Authorization replacements must preserve its administrator access. Local
  authentication cannot be disabled, and exactly one authorization backend stays
  selected. Replicas reject new API requests and fail readiness when runtime
  settings become stale. See [runtime settings](docs/runtime_settings.md).

- **Breaking for unreleased main builds:** workload-capacity and data-lifecycle
  development moves to `project/workload-lifecycle`. The stable line retains
  `v0.0.21` behavior and independent testing/CI fixes. Project-only APIs, storage
  SDK changes, backup formats and migrations remain on the project branch.
  Installations that applied project migrations must stay on that branch and
  preserve deletion authority and recovery material; this change provides no
  database or backup downgrade. See the
  [separation guidance](docs/development.md#separating-project-3-from-main).
- Reject unknown applied migration versions during readiness and before the
  migration command writes changes, even when a supported migration sorts after
  an unsupported project migration.
- **Breaking:** query observation settings are now runtime-managed.
  `GET` and `PUT /api/v1/admin/query-observations` have been removed; use
  `GET /api/v1/admin/runtime-settings` and
  `PUT /api/v1/admin/runtime-settings/query_observations` with an
  `expected_revision`. The `query_observations.runtime_override` field of
  `GET /api/v1/admin/config` has been removed; read
  `runtime_settings.query_observations` instead. The migration imports any
  existing override as an audited revision. Apply it, then upgrade every API and
  worker replica together: upgraded replicas no longer read or write the legacy
  override, so previous-release replicas would not follow later changes.
  Replicas no longer read the setting from storage on query paths. A replica
  whose latest runtime settings refresh failed pauses collection until a
  refresh succeeds.
- **Breaking (metrics):** storage operation labels `query_observation_control`
  and `set_query_observation_control` are replaced by `load_runtime_settings`,
  `update_runtime_settings`, and `list_runtime_settings_changes` under the new
  `runtime_settings` capability label. Update dashboards and alerts that filter
  on the removed operation labels; metric names and other labels are unchanged.
- **Breaking storage SDK changes:** update all ten SDK dependencies to `0.7.0`
  together. Adapters must implement the new
  `RuntimeSettingsStorage` capability, now part of `OperationalStorage`. It
  requires complete snapshots, revision-checked updates that commit their audit
  record atomically, and bounded newest-first audit pages, all preserved across
  logical restores and excluded from portable backups.
  `QueryUsageStorage::query_observation_control`,
  `QueryUsageStorage::set_query_observation_control`, and
  `StorageQueryObservationControl` are removed. The
  `StorageNotification::QueryObservationControl` topic is renamed to
  `StorageNotification::RuntimeSettings`, and notification providers must
  support it. `StorageCapability::RuntimeSettings` is a new telemetry label. See
  the [0.7 migration guide](docs/storage_adapter_sdk.md#upgrading-from-06-to-07).

## [0.0.21] - 2026-10-26

### Added

- Queue class schema profiling with `json-schema-profiler`, configurable policy
  presets and sample sizes, authorized raw-data sampling, replay diagnostics,
  cancellation, and expiring reports. Apply the schema-profiling migration before
  starting the updated server, and upgrade all API and worker processes before
  accepting profiling requests. Suggestions never modify class schemas automatically.

- Discover observed raw and computed fields for a class ID or exact class name
  in one bounded, permission-filtered request. Responses include sample counts,
  structured paths, value types, previews, and explicit truncation details. The
  ID route also supports names such as `.` and `..` that URL parsers normalize.

- The storage SDK includes `hubuum-budget`, a standard-library crate for typed
  byte limits, cumulative accounting, and bounded writers. Backup and template
  output share its enforcement while preserving their existing limits and errors.

### Security

- Update `ctutils` to 0.4.4 in the application and fuzz lockfiles to address
  RUSTSEC-2026-0385 (non-constant-time mask generation and `u128` comparisons).

### Fixed

- Deleting a class or collection no longer deadlocks with computed-field workers
  that have acquired the definition lock but are waiting for the class row.
  The migration preserves retained history and closes its final validity interval.
- Schema profiling output-state searches include profiling tasks on the memory
  backend. Incomplete candidate replays fail without publishing a report.
- Scale lifecycle memory supervision counts each Linux process once rather than
  counting its shared address space again for every thread. Earlier reports that
  the large backup fixture exceeded 6 GiB and 12 GiB are superseded: the monitor
  inflated RSS and terminated the administrator prematurely.
- Scale lifecycle reports retain restore timing when structured logs precede the
  verification report, and leave unmeasured computed-data rebuild timing unset.

### Changed

- **Breaking (REST clients with closed task-kind enums):** task and event-subscription
  responses can now contain `schema_profiling`. Regenerate clients from the updated
  OpenAPI document or add `schema_profiling` to task-kind response enums before
  enabling profiling requests and subscriptions.

- **Breaking (supported Rust crates / storage SDK):** advance the coordinated
  SDK train to `0.6.0` for schema profiling task kinds, artifacts, and required
  output-read/cleanup methods. External adapters must update all ten SDK
  dependencies together and implement fenced report publication, cancellation,
  retention, and discovery as described in the
  [0.6 upgrade guide](docs/storage_adapter_sdk.md#upgrading-from-05-to-06).

- **Breaking operational change:** Stale computed reads return their evaluated
  snapshot without waiting for repair persistence. Bounded durable tasks coalesce
  repair identities and reload current data under transaction locks. Deployments
  that disable task workers must enable at least one worker process to persist
  read repairs; reads remain correct and retry admission when busy or full.
  Apply the bounded transactional migration during a quiet period; lock or scan
  timeouts roll it back so contention or capacity can be addressed before retry.
  Read-repair metrics distinguish queue admission outcomes from worker success
  and failure.

- Computed object reads reuse prepared definitions and cached-value validation
  metadata per class and owner, consume cached JSON without copying it, and skip
  source hashing when no shared fields are enabled. Read repair carries only
  typed identities. Stage spans separate pool waits, queries, locks, hashing,
  evaluation, repair, and response serialization without exposing object data.
- Stream computed-field source hashing into SHA-256 instead of allocating a second
  full canonical JSON document. Existing cache digests and freshness rules remain
  compatible; no cache rebuild or migration is required.

- **Breaking (backup/restore deployments):** Stream PostgreSQL backup capture, administrator file verification, restore
  uploads, and restore application through private replayable files. Validation
  retains identity and schema indexes instead of all decoded object and relation
  bodies. PostgreSQL stages restore artifacts in chunks of at most 1 MiB, shared
  by separately deployed executors, and applies rows in bounded batches inside
  the existing atomic transaction. Backup JSON versions 6–10 remain supported.
  Apply the migration and upgrade restore executors before staging new restores;
  old executors cannot read chunked stages. Complete or expire these stages before
  rolling back the migration. Temporary disk space is now required for spooling;
  refresh installer configuration or mount writable storage at the container
  `TMPDIR` (normally `/tmp`).
- **Breaking:** Administrator restore and backup verification enforce
  `--restore-max-upload-bytes`. The limit also applies to piped restore input.
  Increase that explicit limit when processing a larger artifact.
- **Breaking (storage SDK backup/restore):** Remove the materialized capture,
  staging, artifact-loading, and apply methods, their obsolete request types,
  and materialized snapshot restore-validation and normalization helpers.
  Adapters must implement the replay capabilities directly; migrate using the
  [0.5 SDK guide](docs/storage_adapter_sdk.md#upgrading-from-04-to-05).
  Storage operation metric labels now use `capture_backup_replay`,
  `stage_restore_artifact`, `get_restore_artifact`, and `apply_restore_replay`;
  update queries that filter the former operation names.
- **Breaking (storage SDK):** advance the coordinated SDK train to `0.5.0`.
  Class-relation commands retain validated aliases and limits; relation
  decomposition uses named fields, and session issuance carries validated
  deadlines. External adapters must update all ten SDK crates together and
  migrate constructors and accessors as described in the
  [0.5 migration guide](docs/storage_adapter_sdk.md#upgrading-from-04-to-05).
  No database migration is required.
- **Breaking (scale fixtures):** bundled large and huge profiles advance to
  version 2. Recreate disposable datasets and manifests with the matching new
  profile, or retain an archived version-1 specification with `--profile-spec`.
  Older custom profile files remain readable.
- Scale backup drills declare byte, row-work, resident-memory, and stage-time
  budgets. The large profile uses a 1 GiB document ceiling and four million
  scanned rows. A lifecycle-only command records per-stage memory and timing,
  bounds administrator execution, and removes temporary backup documents.
  Reports distinguish limit termination from completed verification or restore;
  the original memory-limit observations are superseded by the accounting fix
  described above.
  Production backup and restore defaults remain unchanged.
- Release builds use speed-oriented optimization (`opt-level = 3`) with the
  existing fat LTO and single codegen unit. Representative serialization, schema
  validation, query parsing, and template workloads improve at the cost of larger
  executables and containers and more expensive builds. See the
  [release-profile measurements](docs/performance/release_profiles.md). No
  configuration or database migration is required.

## [0.0.20] - 2026-10-22

### Added

- **Breaking:** interactive human login now uses `/api/v1/auth/login` with a
  required `client_id` and returns short-lived access plus single-use rotating
  refresh credentials. All `/api/v0/auth` routes are removed. Apply the session
  migration, upgrade all server replicas and frontend/SDK consumers together,
  clear existing BFF sessions, and sign in again. Refresh replay revokes the
  whole family; idle and fixed absolute deadlines apply. Existing PAT/service
  credentials remain valid and require fresh authentication approval to mint.
  `/api/v1/auth/logout_all` now preserves PATs while revoking human sessions;
  administrative user-wide revocation still revokes every credential. Session
  access tokens cannot be renewed into PATs. Stop older API and worker replicas
  before migration and apply role grants before starting matching binaries. The
  migration bounds lock waits to 5 seconds and statements to 60 seconds; retry
  aborted upgrades during maintenance after resolving contention or retention.
- Credential creation provenance and paginated recent source history at
  `/api/v1/iam/principals/{principal_id}/tokens/{token_id}/activity`, aggregated
  across interactive rotations. Collection defaults to a rolling 30-day window
  and 32 sources, with explicit overflow and best-effort coverage. Proxy source
  resolution follows the existing trust policy. Activity does not change token
  ETags, and authenticated request spans include the stable token ID.

- Optional directional class-relation labels and authorized, revision-aware
  `PATCH /api/v1/relations/classes/{relation_id}` editing. Wording follows class
  direction, survives imports, exports, history, and backups, and is available in
  graphs, report templates, and relation events. Unspecified wording falls back
  to `related to`; editing preserves IDs, object links, aliases, and limits.
  Apply the directional-label migration before upgrading. Pair uniqueness is
  unchanged; multiple relationship kinds remain a separate design.

- An administrator API to enable or disable query observation collection at
  runtime across all API replicas sharing PostgreSQL:
  `GET` and `PUT /api/v1/admin/query-observations`. The persisted override takes
  precedence over startup defaults, broadcasts changes to running replicas with a
  30-second idle recovery poll, and survives restarts and logical restores. Queries
  that can contribute observations refresh an expired one-second control cache. New
  replicas adopt the shared state before serving requests, and config reads apply
  it to the live collector before reporting `enabled`. Control refreshes have a
  250 ms budget including lock contention, after which queries skip collection.
  Apply the query observation
  control migration and upgrade all API replicas before using the shared toggle.

- Historical shared computed values at
  `GET /api/v1/classes/{class_id}/{object_id}/history/computed/as-of?at=...`,
  explicitly labeled as recomputation using retained object and definition
  revisions. Disabled fields, evaluation errors and missing history are explicit;
  personal historical fields remain unsupported. Apply the computed-definition
  history migration before starting the server. Existing definitions are observed
  at migration time; earlier results remain unavailable.

- Class and object relationship history and direct adjacency at an RFC3339
  instant, with historical endpoint context, provenance, authorized cursor
  pagination, and optional totals. Deleted relationships remain restricted to
  unscoped administrators. Apply the relationship-history index migration during
  maintenance before upgrading; its bounded transactional builds temporarily
  block writes.

- Point-in-time class object populations at
  `GET /api/v1/classes/{class_id}/objects/history/as-of?at=...`, with the
  matching historical class/schema snapshot, authorized cursor pagination and
  optional counts. Results describe retained history, including subsequently
  deleted objects only for unscoped administrators. Apply the bounded
  historical-population index migration during maintenance before upgrading,
  since it temporarily blocks writes.

- Exact-name object history at
  `GET /api/v1/classes/{class_id}/objects/history?name=...`, spanning retained
  versions across deletion and recreation with distinct IDs. Responses include
  full snapshots, provenance, cursor pagination, and optional exact totals.
  Deleted predecessors remain restricted to unscoped administrators; live and
  historical authorization and token boundaries apply independently.
- Lightweight class/object history timelines and direct, resource-scoped history
  entry lookup, including deletion markers. Timelines support exact timestamp
  and entry anchors, time windows, stable cursors, and optional authorized counts
  without downloading object data or class schemas. PostgreSQL navigation indexes
  keep deep pages bounded; apply the bounded index-build migration during
  maintenance before starting the new server, since it temporarily blocks writes.
- Opt-in `POST /api/v1/search/hydrate` for inspecting a bounded, permission-aware
  object neighborhood alongside search results, with unique objects/relations,
  visible paths, and explicit truncation. Root search matches and pagination
  are unchanged.

### Changed

- Refresh application, development, and validation dependencies and immutable
  GitHub Actions pins. Replace the temporary vendored Swagger UI patch with the
  upstream 10.0.2 fix. Keep SDK dependencies compatible with Rust 1.88.
- **Breaking template behavior:** upgrade to MiniJinja 3. Review templates relying
  on sequence/map display or arithmetic semantics; these now follow Jinja2 more
  closely. JSON object contexts, compact `tojson`, and trailing-newline settings
  are preserved.
- **Breaking source-build requirement:** the optional `permissions-treetop`
  feature now uses Treetop client 0.2 and requires Rust 1.93.1 or newer. Upgrade
  source toolchains before building that feature.

- **Breaking Rust storage SDK:** `AuthenticationStorage` adapters must implement
  session creation, rotation, revocation, and retention, plus credential creation
  provenance and source-history operations. Upgrade custom adapters with the SDK,
  preserving atomic refresh consumption, replay revocation, and family-wide
  access invalidation.

- **Breaking Rust storage adapter API:** `ClassRelationStorage` implementations must
  implement `update_class_relation_labels`, preserving authorization targets,
  revision preconditions, history, and transactional audit events. Class-relation
  decomposition and import DTOs now include typed optional directional labels;
  update downstream adapters and DTO construction when upgrading the storage SDK.

- **Breaking storage SDK change:** `QueryUsageStorage` adapters must implement
  `query_observation_control` and `set_query_observation_control` before upgrading.
  `WorkerNotificationProvider` callbacks now accept boxed closures and must wake
  consumers after listener registration/reconnection; providers must support the
  `QueryObservationControl` topic.
  Persist the deployment override independently of observations and portable
  backup content, and share it across instances using the same store.

- **Breaking:** full backups now use version 10 to retain shared computed-definition
  history. Upgrade the restore server before restoring new backups; retain a
  pre-upgrade backup and matching binaries for rollback. Versions 6
  through 9 remain accepted, with missing definition history starting at restore.
- **Breaking storage SDK change:** adapters must implement
  `HistoryStorage::get_computed_field_history` and the `ComputedFieldHistory`
  backup section before upgrading. Preserve complete shared definition sets,
  revision identities and half-open intervals; run the history/restore contract
  tests. Live materializations remain excluded from authoritative history.

- **Breaking storage SDK change:** `HistoryStorage` adapters must implement
  `list_relation_history(StorageRelationHistoryQuery)` before upgrading. Return
  bounded relationship versions with endpoint context from the same instant,
  preserve missing retained context, and implement half-open as-of selection.
  Application authorization filters candidates before exposing counts or cursors.

- **Breaking storage SDK change:** `HistoryStorage` adapters must implement
  `list_class_objects_as_of` using `StorageClassObjectsAsOfQuery`. Apply historical
  membership and half-open validity, current and historical visibility, revision
  filtering and bounded pagination before returning snapshots or counts.

- **Breaking storage SDK change:** `HistoryStorage` now requires
  `list_object_history_by_name(StorageObjectHistoryNameQuery)`. External adapters
  must implement exact historical class/name matching, current and historical
  collection visibility, deleted-history selection, revision filters, and stable
  cursor paging before upgrading. PostgreSQL deployments must apply the new
  concurrent class/name/history-ID index migration with the normal migrator.
- **Breaking storage SDK change:** `HistoryStorage` implementations must add
  `list_history_markers` and `get_history_entry`. Implement the metadata projection,
  resource-scoped identities, full-precision time/identity ordering and selection,
  visibility-before-pagination, and optional counts described by the history
  navigation contract. Existing HTTP history list/as-of APIs are unchanged.
- Refresh compatible runtime dependencies, including Actix Web 4.17, Tokio
  1.53.3, and HTTP compression library updates.
- **Breaking regex search change:** every backend now implements the bounded
  portable language defined by the independent `hubuum-regex` crate. Patterns
  are validated before storage access, with shared Unicode, case-folding, and
  newline semantics. Revalidate saved queries and replace native constructs
  such as backreferences, lookaround, and word-boundary assertions before
  upgrading. No database migration is required.
- **Breaking storage SDK change:** `ParsedQueryParam` now has private fields and
  a fallible `from_parts` constructor that carries validated regex patterns.
  Replace struct literals and direct field mutations with constructors,
  accessors, and `with_field`; adapter authors must implement the complete
  portable regex vocabulary and run its shared conformance cases.

### Fixed

- Class- and object-scoped tokens can read authorized history timelines and exact
  entries on PostgreSQL as well as memory. Full lists and point-in-time reads use
  the same resource authorization path.
- Deleted object history, including relationship history, verifies the requested
  class against retained object history before returning rows or empty results.

- Restore preserves resource IDs retained only in history, preventing new
  resources from reusing deleted identities and corrupting later history backups.
- Historical object navigation rejects a live object requested through the wrong
  class, including for administrators with deleted-history access.

- Invalid regex patterns consistently return a client error on every backend,
  even for empty results and independently of the database message language.
  Memory applies regex filters to class and collection strings, authorization
  group candidates (both `name` and `groupname`) and computed strings, including
  negation and null handling, before counting and pagination.
- Apply portable regex filters to memory user and group lists and related
  class/object graphs before counting and pagination.
- Apply identity-scope filters consistently when enumerating PostgreSQL groups
  for external authorization.
- Replace the yanked zip 8.x build dependency with zip 9.0.4 through a narrowly
  patched Swagger UI build script. Runtime Swagger UI
  behavior and dependency-policy enforcement are unchanged.

### Security

- Update bundled TLS roots to `webpki-root-certs` 1.0.10 for RUSTSEC-2026-0383.

- **Breaking personal computed-field authorization correction:** listings now
  require current `ReadClass` access and respect token permission and resource
  scopes, matching the individual-definition endpoint. Hidden definitions are
  excluded before pagination and totals. Restore the intended class read grants
  and use a token covering those classes to list retained definitions after
  upgrading; no database migration is required.

- **Breaking collection hierarchy authorization correction:** each returned child
  or ancestor now requires its own `ReadCollection` authorization and token
  resource scope, preventing metadata disclosure through a readable neighbor.
  Grant read access and include the desired collections in token scopes to retain
  their visibility after upgrading; no database migration is required.

- **Breaking remote invocation authorization correction:** remote templates require read
  access to every expanded resource, including endpoint object data, class schemas, class
  relations, and parent collections. Relation-read permission alone can no longer forward
  unreadable endpoint data. Submission and worker execution enforce token scopes and
  concrete resource decisions from external policies. Before upgrading, grant intended
  callers the corresponding `ReadObject`, `ReadClass`, `ReadClassRelation`, and
  `ReadCollection` permissions listed in `docs/remote_targets.md`; queued calls without
  these permissions fail. No database migration is required.

- **Breaking history authorization correction:** a live object moved to another
  class is no longer treated as deleted by name-history lookup. Name history and
  historical class populations require access to both its actual current placement
  and its historical snapshot, including for external-policy administrators. Review
  policies that relied on the former administrator exception and grant the intended
  current `ReadObject` access before upgrading. External storage adapters must test
  live existence by object ID regardless of current class; no migration is required.

- **Breaking:** outbound remote calls and webhook deliveries ignore environment
  proxy settings so every connection uses its screened, pinned destination.
  Proxies could previously resolve the host again and bypass private-address
  restrictions. Deployments that rely on `HTTP_PROXY`, `HTTPS_PROXY`, or
  `ALL_PROXY` (including lowercase variants) must allow direct HTTPS egress to
  their integration destinations before upgrading.

- **Breaking remote-target authorization change:** server-credential bindings require
  an unscoped runtime administrator. Collection grants can share invocation but cannot
  create, redirect, alter or re-enable those bindings. Binding edits disable a target
  unless the administrator explicitly approves the result with `enabled: true`.
  Credential-bearing URL templates require a literal HTTPS host and port; rendered
  URLs must remain on that origin before credentials are resolved. Stop older servers
  and workers before migrating, review and re-enable existing credential-bearing
  targets disabled by the migration, and resubmit pre-upgrade queued calls. Queued
  calls also fail if their target revision changes before execution.
- **Breaking storage SDK change:** `StorageRemoteTargetUpdate::new` now requires
  the revision used for authorization, and `into_parts` returns it. Update adapter
  callers to pass that revision and reject stale writes atomically; both bundled
  adapters enforce this independently of optional HTTP conditional headers.
- Stored export downloads enforce the requesting token's permission and resource
  boundaries against the submitting token's saved scope, including rendered
  template output. Scoped tokens can no longer read artifacts produced with a
  wider or unrestricted boundary; submit a new export with the narrower token.
- Import overwrites authorize the existing object or class identity, respecting
  external resource-specific policy and token resource boundaries instead of
  relying on collection-level permission probes.
- Reject LDAP synchronization when a different external subject presents an
  existing principal name. Username-only LDAP subjects remain supported; prevent
  username recycling in the directory. **Breaking behavior:** implicit rebinding
  after changing `subject_attribute` is no longer supported. Provision a new
  identity scope and review its permission assignments for such migrations.
- Fence login token issuance against concurrent password resets, password changes,
  anonymization, and rejected external identity refreshes in both storage backends.
  Pending logins remain invalid after a later successful external sync, including
  recovery with an unchanged profile; fresh logins continue to work. No database
  migration is required.
- Reject empty plaintext passwords at creation, update, reset, import, and login; apply
  the same 4096-character limit to plaintext password writes. **Breaking behavior:**
  reset any existing empty-password credentials before upgrading; they cannot log
  in afterward. Password whitespace and Unicode remain unchanged.
- Fail closed and revoke tokens when LDAP refresh rejects an identity or returns
  configuration/protocol errors. Cached authority is allowed only during temporary
  provider unavailability. Configure `user_filter` to exclude disabled accounts;
  account status remains directory-specific and is checked at the refresh TTL.
- Send `Cache-Control: no-store` with successful login responses and add an account
  limit across IP addresses: 20 failures per window by default, configurable through
  `HUBUUM_LOGIN_RATE_LIMIT_MAX_ATTEMPTS_PER_ACCOUNT` (`0` disables it).
- Keep distinct local accounts and identity scopes in separate login throttle
  buckets, so one account's successful login cannot clear another's failures.
- Group equivalent LDAP Unicode usernames in the same login throttle bucket,
  preventing ignored characters, Unicode case variants, or compatibility forms
  from bypassing the account-wide limit across client networks.
- Preserve the bounded LDAP stale cache for temporary `busy` and `unavailable`
  server responses instead of revoking sessions; permanent rejections still revoke.
- Preserve pending login evidence across unchanged external synchronization in
  memory storage, including overlapping logins for the same directory account.
- **Breaking storage SDK change:** login token requests require `StorageLogin`
  evidence and adapters must check it atomically against the current user under
  the same lock as credential changes. Replace `mark_external_sync_attempted` with
  `record_external_sync_failure` and implement rejection invalidation and token
  revocation. No database migration is required.

- Update the locked rustls dependency to 0.23.46, addressing
  RUSTSEC-2026-0346, RUSTSEC-2026-0347, RUSTSEC-2026-0348 and
  RUSTSEC-2026-0349.

- Update `rustls-webpki` to 0.103.16 and `webpki-roots` to 1.0.10 in the affected
  production and fuzz lockfiles to reject distrusted emSign certificate paths
  ([RUSTSEC-2026-0381](https://rustsec.org/advisories/RUSTSEC-2026-0381),
  [RUSTSEC-2026-0382](https://rustsec.org/advisories/RUSTSEC-2026-0382)).

## [0.0.19] - 2026-10-13

### Added

- Successful local and external logins emit administrator-only
  `authentication.succeeded` events atomically with token issuance. System
  subscriptions can select immutable event-time subject IDs, identity scopes,
  and administrator status for Slack or other existing notification sinks.
- Class and object audit routes, and explicitly selected classes or objects in
  `/api/v1/events`, accept `include_relations=true` to include direct relation
  activity from either endpoint, including deleted relations. Existing requests
  retain their entity-only results, and visibility and snapshot redaction still
  apply.
- A separate privileged PostgreSQL query usage executor prepares bounded shared
  hash expression indexes for text equality declarations, tracks native ownership,
  and retries preparation and cleanup across restarts. Administrative reviews
  expose ownership and progress; independently managed resources are preserved.
- Opt-in, bounded, value-free query workload observations and administrator-only
  PostgreSQL query usage reviews. Reviews distinguish unavailable analysis from
  insufficient evidence, report native coverage, and suggest undeclared text
  equality patterns without automatically adopting them.
- Class-scoped advisory query usage declarations with validated paths and scalar
  operations, revision-checked management, audit provenance, and schema
  compatibility assessments in PostgreSQL and memory storage. Declarations do
  not change filtering or object validation.

### Changed

- Refresh compatible dependencies, including Actix Web 4.16, Diesel 2.3.14,
  OpenTelemetry 0.33.1, and TLS and JSON library updates.
- **Breaking login compatibility:** empty or whitespace-only principal names
  cannot receive login tokens. Before upgrading, create replacement local
  accounts with nonblank names and reassign their group memberships; correct
  provider-managed names in the identity provider. See the
  [username requirements](docs/auth_model.md#username-requirements).
- **Breaking storage SDK change:** adapters must persist the optional login
  subject on `StorageTokenCreate` atomically with both login and token lifecycle
  events. Update exhaustive `EntityType` matches for `Authentication` and filter
  struct literals for the new subject predicates. Upgrade event readers before
  enabling the new server; older servers cannot read the new catalog entry.
  Downgrading requires a compatible reader or restoring a pre-upgrade backup.
- Corrected permission examples and release-specific deployment instructions, and separated user guides from implementation and verification notes.
- PostgreSQL object, class, and collection searches skip the separate count query
  when the first page contains every match, preserving exact totals without
  requiring `include_total=false`.
- PostgreSQL object searches requesting exact totals with multiple JSON substring
  filters share the filtering work between the count and page queries on cursor
  pages, including empty pages.
- **Breaking storage SDK change:** selectable adapters must implement
  `QueryUsageStorage`. Upgrade adapters with audited declaration management and
  the new logical backup section before adopting this storage contract. Event
  catalogue consumers with exhaustive `EntityType` matches must also handle
  `QueryUsageDeclaration`.
- Full backups include query usage declarations and their provenance. Versions
  6, 7, and 8 remain readable and restore without declarations.

### Fixed

- Memory storage now includes audit events visible through related collections
  and redacts their snapshots, matching PostgreSQL audit visibility.
- Query workload observations sample each complete logical query once, including
  external authorization batches. Timing includes authorization, and failed or
  cancelled operations leave no observation. Direct structured-search predicates
  are observed consistently for local and external authorization.
- PostgreSQL query usage cleanup locks and rechecks native index ownership before
  dropping a resource, preserving independently managed replacements during
  concurrent index changes.
- Post-restore backup verification accepts the empty query usage section added
  when restoring formats 6, 7, and 8, while still detecting unexpected declarations.
- Memory storage applies class, collection, and direct JSON object filters before
  counting and limiting results, including ordinary lists, computed-object lists,
  and aggregates. Missing values and failed scalar conversions retain their
  nonmatching behavior under negation. Ordinary `LIKE` filters require explicit
  substring wildcards, while JSON `LIKE` retains its substring behavior. Stored
  JSON timestamps containing comma-separated values do not match date filters.
  Timezone-bearing SQL timestamps compare in UTC, and numeric filters preserve
  PostgreSQL's precision and scale limits, infinities, and `NaN` behavior.
  Text filters on JSON objects and arrays now use PostgreSQL-style spacing,
  key order, escaping, and numeric formatting in the memory adapter. The query
  contract documents common scalar forms and deliberate native-backend differences.

### Security

- **Breaking HTTP/2 compatibility:** disable native HTTP/2 in every build,
  including Rustls and OpenSSL builds, to remove the affected `h2` 0.3 dependency
  and its RUSTSEC-2026-0258 advisory exception. Earlier TLS builds implicitly
  enabled HTTP/2 despite the direct feature guard; Actix Web 4.16 separates TLS
  from HTTP/2. Clients must use HTTP/1.1 to connect directly, or terminate HTTP/2
  at a reverse proxy configured with HTTP/1.1 upstream connections.

## [0.0.18] - 2026-10-06

### Added

- Collection managers with `ManageEventSubscription` and `ReadAudit` can create
  and manage collection-owned webhooks using a fixed destination URL, including
  chat-provider message templates, without provisioning a server secret alias.
  Collection sink discovery returns permitted destinations and routing
  requirements without exposing configuration, URLs, or credentials.
- Administrators can grant and revoke a global sink's use by individual
  collections. Ownership and direct grants are preserved in backups.

### Changed

- Refresh compatible transitive dependencies, including Hyper 1.12 and
  JSON Schema validation patch releases.
- **Breaking:** backups now use format 8 to preserve collection sink ownership
  and grants; formats 6 and 7 remain accepted with legacy grant backfill. Upgrade
  all API, worker, and restore processes before producing format 8 backups.
  Older servers cannot restore format 8; retain a pre-upgrade backup for rollback.
- **Breaking:** new collection subscriptions and edits require a collection-owned
  sink or an explicit administrator sink grant, plus `ReadAudit`. Existing
  collection/sink relationships are granted during migration. Grants do not
  inherit to child collections. Provision grants before creating new subscriptions
  against shared sinks. Collection-owned integrations persist after their
  creator loses access. Related-collection deliveries now redact snapshots.
- **Breaking:** webhook credentials and static headers require a fixed
  `config.destination_url` or `config.url_secret_ref`. Update existing custom
  credential-bearing webhooks to bind their destination before enabling delivery.
  Subscription routing cannot override that destination. Revocation and destination
  changes are checked again before dispatch, including queued retries.
- **Breaking upgrade requirement:** stop older API and worker processes before
  applying the collection-event-sinks migration, and restart matching binaries.
  Backups containing the new sink-grant section require this server update;
  older servers reject that section. Preserve a pre-upgrade snapshot for rollback.
  Storage adapter implementers must add sink authorization and grant operations
  and preserve configuration revisions in delivery claims.

### Fixed

- Publish the monitoring setup guide and operational runbooks within the versioned
  documentation, keeping metrics and administration links in the selected edition.
  Document how to enable monitoring when an older installed updater rejects
  `--monitoring`.
- Delivery health accepts pending deliveries scheduled in the future by pacing,
  rather than returning an internal error when none are due yet.
- Collection-owned sink audit events retain their collection scope in the memory
  storage adapter, matching PostgreSQL visibility and event subscription behavior.
- Explicitly enable the administration Compose profile for migration preflight,
  database role setup, and migrations. Single-host Podman updates and monitoring
  enablement no longer fail with `missing services [hubuum-migrate]` on providers
  that filter profiled services before resolving an explicit command target.

## [0.0.17] - 2026-10-04

### Added

- Optional single-host Prometheus and Grafana installation with authenticated
  `/prometheus/` and `/grafana/` paths, private container ports, pinned images,
  persistent data and automatic provisioning. The shared operator package
  provides seven dashboards, recording rules, SLO and operational alerts,
  runbooks, Prometheus Operator resources and external job-result recording
  for distributed installations as well. Disabling monitoring removes its
  containers and proxy routes while preserving configuration, credentials,
  Grafana's encryption key and data for later re-enabling.
- A shared Atlas example inventory for documentation, demonstrations, and client
  testing: four classes and ten connected objects, with downloadable import and
  restorable backup files, schema and permission examples, and automated checks
  against a real server.
- Configurable JSON webhooks with bounded payload templates, independent
  secret-backed URLs and bearer authentication, declarative acknowledgement and
  retry rules, administrator preview/test delivery, and durable per-sink pacing
  and HTTP cooldowns. A setup guide covers Slack, Mattermost, Discord, and
  Apprise bridge configurations of the same transport, including secrets and
  preview/test delivery. The guide is linked from the public documentation
  navigation, with executable examples checked against the API and local HTTPS
  provider-contract fixtures; legacy webhook defaults are preserved.
- Administrator system event subscriptions and task-kind filtering, including
  failed-backup notifications from existing task lifecycle events.
- A searchable Zensical documentation website, automatically published to GitHub
  Pages with immutable `/vX.Y.Z/` release snapshots, the latest release as the
  default, an explicit development edition, and on-demand older-release
  publishing. Guided paths cover users, administrators, integrators, and
  contributors, with links to the CLI, frontend, and client-library guides.

### Changed

- Refresh runtime and development dependencies, pinned GitHub Actions, CI tools,
  and container images, including Rust 1.99, Alpine 3.24.2, and PostgreSQL 18.6.
- **Breaking Treetop integration change:** the optional Treetop backend now uses
  the 0.1 protocol and checks `/readyz` at startup. Upgrade Treetop REST and its
  policy bundles to 0.1 before restarting Hubuum; migrate label targets and
  rebuild and re-sign format 2 bundles as described in the
  [Treetop upgrade guide](docs/treetop/README.md#upgrading-to-treetop-01).
- **Breaking Rust SDK integration change:** the public domain and schema-diagnostics
  crates' `openapi` features and events-core's `schema` feature now implement
  Utoipa 6 traits. Consumers composing these schemas must upgrade their Utoipa
  dependency to version 6.
- Documentation uses the shared warm Hubuum theme from the ecosystem site's
  unversioned stylesheet, including retained release editions. Future styling
  updates no longer require changes or rebuilds in this repository.
- **Breaking:** storage SDK 0.4 adds scoped subscriptions, notification testing
  and delivery admission capabilities. Upgrade all eight SDK crates together
  and implement the new adapter methods. Stop older API and worker processes
  before applying the webhook-notification migration and restart only matching application versions.
- **Breaking:** backups now use format 7; format 6 remains accepted with legacy
  defaults. Older servers cannot restore format 7. Restore resets transient
  sink scheduling while preserving configuration and terminal delivery history.
- **Breaking:** event-delivery health subscription entries now return a nullable
  `collection_id` for system subscriptions. Update clients to accept null.

### Fixed

- Migration preflight remains mandatory when updating stopped single-host
  deployments, including after application containers have been removed.
  Monitoring startup and readiness failures now fail the rollout instead of
  reporting a successful update.
- The single-host updater checks pending migrations before stopping processes.
  The webhook-notification upgrade stops both APIs, workers, and the restore
  executor; failed offline upgrades do not restart older binaries. Later updates
  without pending offline migrations retain rolling behavior.
- **Breaking upgrade and recovery requirement:** the transition from 0.0.16
  requires a maintenance window and a PostgreSQL snapshot taken after stopping
  all writers. Binary-only rollback is unsupported after the notification
  migration. Restore that snapshot with matching 0.0.16 binaries to recover;
  writes after the snapshot are lost. CI verifies recovered API reads, event
  fanout, and worker task execution.

- Managed single-host PostgreSQL explicitly uses its existing mounted data
  directory, allowing fresh PostgreSQL 18 installs without changing the layout
  of existing databases or orphaning an anonymous parent volume. The restore
  executor now uses process liveness instead
  of an inherited HTTP probe for a listener it does not provide.
- Single-host updates work with Bash 3.2 when no monitoring options are passed.
- The empty single-host authentication placeholder is readable by the non-root
  API on Linux, including after configuration refresh. Existing provider files
  keep their contents and permissions; deployment instructions now specify
  group read access for the container process.
- Reduce buffer reallocations when rendering templates by reserving a small
  initial buffer capped by the configured output limit.
- Email payload limits apply to the original event envelope before its template
  alias is added. Delivery workers skip sinks during cooldowns, and rate-policy
  changes reschedule deferred notifications while preserving provider cooldowns.
- Concurrent delivery workers recheck eligibility while locking rows, preventing
  live claims from being overwritten and completed or deferred deliveries from
  being sent again.
- Webhook-notification migration rollback rejects retained notification-test audit records
  with instructions to archive and remove them before downgrading.
- Documentation tables keep long environment-variable names readable, use wider
  reference layouts, and scroll within the table on small screens. Shared style
  fixes also reach retained release documentation.
- Documentation entry points now distinguish first-time setup from configuration
  reference. Corrected outdated source links, an incomplete Compose example,
  and the collection guide's description of token resource scopes.

## [0.0.16] - 2026-09-22

### Security

- **Breaking API change:** token creation/renewal, local user creation, password
  changes, credential-bearing imports (including dry runs), and restore
  confirmation require a fresh, operation-bound password approval. Bearer-only
  credential management is rejected with `403 reauthentication_required`.
  Update CLI/frontend/SDK flows to obtain a single-use approval and send
  `X-Hubuum-Credential-Approval`; apply migration
  `2026-09-19-000001_credential_approvals` before upgrading all API replicas
  and workers. Quiesce protected mutations until every process is upgraded.
  See [the client and rollout guide](docs/credential_approvals.md).
- Retain approval evidence after consumption/expiry and emit transactional
  `credential_approval.created` and `credential_approval.succeeded` audit events.
  Restore completion preserves local evidence and invalidates unused approvals.
  Imported password changes revoke the affected user’s existing tokens and
  invalidate their outstanding token-bound approvals.
- **Breaking storage SDK contract change:** implement approval creation/reads,
  atomic claim consumption for identity mutations and task admission, and the
  typed `StorageRestoreConfirmation` request. Handle the new
  `ReauthenticationRequired` storage error and `CredentialApproval` event entity.
  Update external adapters before upgrading application consumers.

### Added

- An initial Grafana operations dashboard and tested Prometheus alerts with
  runbooks for database saturation, task delays, worker errors, event backlog,
  backup failures and stale metrics. Deployment labels keep databases separate
  and shared inventory gauges are deduplicated across replicas. Failure counters
  expose an initial zero baseline and refresh alerts also detect sources that
  have never refreshed successfully.

- Task discovery across all six task kinds: durable explicit targets, retained
  options, schema-work result links, export outcomes and output retention state.
  Search by resources, operation options and revisions alongside comma-separated
  lifecycle states, timestamp ranges, cancellation intent and trace IDs.
  Searches authorize referenced resources before exposing matches and counts.
  Mixed task pages batch authorization facts for all resource types, including
  configuration references and relation endpoints, with bounded query counts.
  Local grant checks are batched for non-admin callers as well. Combined resource
  filters share one authorization batch without per-filter principal or grant queries.
- **Breaking storage SDK contract change:** adapters must persist validated
  `StorageTaskMetadata`, project retained schema-work and artifact state, and
  apply `StorageTaskSearch` (including `TaskDiscoverySearch`) before counting
  or pagination. `AuthorizationDataStorage::load_authorization_resources` must
  batch current names, ownership and relation endpoints without loading secrets
  or making policy decisions. Adapters must also implement
  `authorize_local_collection_batch` with ordered, equivalent single-grant
  decisions. Upgrade adapters before using the new search parameters.
- **Upgrade requirement:** apply migration `2026-09-18-000001_task_discovery`
  before starting the upgraded server. Historical coverage depends on retained
  payloads, schema work and artifacts; unavailable facts remain unknown.
  Older backups without discovery metadata remain accepted. Clients with
  exhaustive task-detail decoders must add schema-validation, rebuild and
  remote-call variants.

### Fixed

- Record credential-approval rejections, task cancellation, and execution
  deadline errors in the API error counter instead of dropping those metric
  observations.
- SMTP event delivery now trusts operator-installed system certificate
  authorities, including private CAs, while still verifying server certificates.
  Trust-store loading runs off the async executor to keep workers responsive.

- Preserve the memory backend's limit of 100 active rebuild tasks per principal.
- Recover the `false` dry-run default for historical imports whose retained
  requests contain JSON null, so `import_dry_run=false` searches include them.

## [0.0.15] - 2026-09-15

### Added

- Schema-impact analyses now retain multiple actionable diagnostics per object,
  including nested and array locations, expected constraints, redacted value
  context, inspected object revisions, and explicit diagnostic-limit notices.
  Generate, view, and download retained HTML repair reports from saved analyses,
  with absolute frontend links and reusable stored HTML layouts. Legacy sampled,
  unfinished, stale, and uninspectable analyses are clearly qualified.
- A standalone-capable `hubuum-schema-diagnostics` workspace crate for structured
  diagnostics from the Rust `jsonschema` validator. Referenced schema metadata
  is omitted when its source cannot be established, and property-name repairs
  retain their containing-object context. Publication is deferred.

- Task cancellation through `POST /api/v1/tasks/{task_id}/cancel`, with durable
  cross-replica intent, idempotent queued withdrawal, cooperative executor cleanup,
  and explicit import/reindex/remote-side-effect accounting. Owners and unscoped
  administrators can cancel authorized work; scoped tokens are limited to work
  submitted with the same token. Internal reindex and schema work require an
  unscoped administrator.
- Validated per-kind execution limits, persisted from first claim independently
  of lease expiry, plus cancellation/deadline metadata and bounded metrics.

- A ready-to-restore functional test corpus containing 3,000 objects across
  twelve classes, with schema-free, advisory and enforced policies, permission
  scenarios, relations and retained history. Rich object data and shared and
  personal computed-field examples cover aggregates, fallbacks, presence checks,
  equality and field errors, with restore verification. Download the
  corpus from the same branch or release tag as the server; see
  [Test corpus](test-corpora/README.md).

- Schema impact reports compare proposed and active policies against the same
  object snapshots, show changes in validity and validation requirements, and
  group value-redacted failures by reason. Readiness is recomputed as
  compatible, incompatible, or inconclusive against current class state.

- Deployment-configurable JSON Schema document, expansion, object-size, and
  validation-work budgets shared by API writes, imports, workers, and restore
  tools. The administrator configuration reports effective limits. Default
  object admission now allows 2 MiB and 268,435,456 estimated work units, and
  ordinary string bytes are charged for actual JSON escaping. The original
  16 KiB, 256 KiB, and 1 MiB batch fixtures pass with these defaults. Restart
  API, worker, and restore processes together when changing the settings; see
  [JSON Schema validation limits](docs/json_schema_validation.md).

- Single-host installation and updates accept `--tag` for both application
  images and `--server-tag` (alias `--backend-tag`) / `--frontend-tag` for
  independent choices. Image selections persist across updates, including
  pinned release versions, and updates can override either saved choice.
  Older installations can use either new script without converting their
  configuration; omitting tag options preserves their saved images.

- Immutable class schema revisions, staged impact analysis, explicit strict or
  pending activation, and resumable object revalidation on both storage backends.
  New schema endpoints expose authorized compliance pages and administrator
  progress reports. Schema changes and object mismatches emit durable events
  and audit entries; activation also queues dependent computed-field rebuilds.
- Revision-aware import activation, fenced object validation evidence, schema
  history, aggregate compliance metrics, and bounded large-object validation.

### Changed

- **Breaking storage SDK change:** `SchemaEvolutionStorage` adapters must implement
  `save_schema_repair_report` and `get_schema_repair_report`, preserve diagnostic
  snapshots atomically with batch findings, and retain complete report output
  under the source analysis. `get_schema_work_report` now accepts a mandatory
  `StorageSchemaReportBudget`; use the shared builder to stop reading findings
  before exceeding it and return `InputTooLarge`. The new diagnostic dependency joins the SDK's
  coordinated `0.3` train. Rebuild external adapters against the updated contract.
- **Breaking report resource limits:** JSON schema impact reports now have a
  16 MiB logical assembly budget; clients must handle `413` for larger analyses.
  HTML generation bounds finding assembly by the smaller of the configured
  output limit and 4 MiB, and template context assembly by 4 MiB. Increase
  `HUBUUM_EXPORT_MAX_OUTPUT_BYTES` for larger HTML within these ceilings. Failed
  generation preserves the previous artifact and all saved findings.
- **Worker upgrade requirement:** Drain old schema workers, apply migration
  `20260914000003`, then start upgraded API and worker processes. Older findings
  remain readable but require a fresh analysis for full diagnostics.

- **Breaking storage SDK change:** `TaskExecutionStorage` adapters must implement
  cancellation requests, deadline admission/polling, fenced stop acknowledgement,
  and remote dispatch admission. Implement all five operations and preserve typed
  task control and execution scopes before upgrading the storage SDK.
- **Worker upgrade requirement:** Drain old task workers, apply migration
  `20260914000001`, then start upgraded workers with consistent execution limits.
  Schedule a quiet period for its bounded constraint validation and index build;
  a timeout rolls back the migration so it can be retried during a quieter period.
  Treetop deployments must add the `CancelTask` action and cancellation policies;
  `ReadTask` alone does not grant this mutation. The root Rust application library
  remains an internal composition crate.

- **Breaking storage-adapter contract:** Ordinary cursor-page adapters must
  support typed internal continuations by using `QueryOptions::cursor_values`
  with the normalized execution sort instead of decoding only `cursor()`.
  Update external adapters before upgrading. Public HTTP cursor token limits
  and encoding remain unchanged.

- **Breaking storage SDK change:** `EventDeliveryWorkerStorage` implementations
  must implement `begin_event_delivery` and return a `StorageEventDeliveryLease`
  only for an unexpired, currently owned claim. External adapters must check the
  token and in-flight status using their authoritative clock and construct the
  conservative monotonic deadline from a timer started before acquiring storage
  resources. Update adapters before upgrading `hubuum-storage-core`.

- **Breaking tooling requirement:** Repository Python scripts and tests now
  require Python 3.11 or newer and use standard-library `tomllib` exclusively.
  Upgrade the interpreter selected by `python3` on `PATH` before running local
  checks; installing `tomli` no longer enables older Python versions. No Python
  packages or virtual environments are required.

- Stable server releases now also publish the `latest` container tag. Fresh
  single-host installations retain the available `main` defaults; after the
  next stable release publishes the server alias, use `--tag latest` to follow
  stable releases. Existing installations retain their configured images.

### Fixed

- PostgreSQL scale fixtures initialize active schema revisions, population state,
  and retained schema provenance when bypassing ordinary database triggers.
  Object mutation scenarios can update newly created objects after schema
  evolution migrations, and fixture backups retain the required schema state.

- Memory storage removes retained schema reports and findings when their source
  class or collection is deleted, matching PostgreSQL cleanup.

- Schema impact reports include every mismatched object ID grouped by its first
  failure reason, removing the 20-group and five-ID limits while preserving the
  response fields and diagnostic redaction. Findings are appended per batch and
  grouped when reading the report, keeping checkpoints bounded and avoiding
  quadratic database traffic as analyses grow. Rerun older analyses to obtain
  complete lists; saved reports retain their original findings.
  Drain old workers and run the new findings-table migration before starting
  matching server and administrator binaries.
- **Breaking experimental storage SDK 0.3:** adapters must implement
  `SchemaEvolutionStorage::get_schema_work_report` and atomically append the
  findings returned by `StorageSchemaWork::record_impact` with each checkpoint.
  Keep worker checkpoints bounded and assemble complete reports from a consistent
  snapshot. Update adapters and rerun conformance; see the storage adapter SDK
  upgrade guide.

- Computed-field read repair now acquires definition and class locks before
  object locks, preventing lock inversions with concurrent object and definition
  updates. Backfill and repair batches use transaction-bound lock capabilities;
  repair work is bounded per class and reloads current source data and definitions.

- External authorization pagination preserves PostgreSQL ordering for computed
  arrays and objects on locale-collated databases, preventing skipped results.
  Continued JSON-sorted pages with exact totals use a separate bounded storage
  scan to locate the response boundary.
  Internal storage continuations also preserve oversized denied sort values
  in lists and exports without applying public cursor byte limits. Sparse and
  scope-restricted lists grow candidate batches up to 128 to avoid thousands of
  tiny database and policy requests; abundant allowed pages retain their small
  initial fetch.
  Matching byte-collated name-and-ID indexes preserve indexed first pages and
  continuations, including scoped lists and descending name order. Cursor
  predicates expose index seek bounds instead of filtering earlier entries.
  Apply migration `2026-09-13-000001_byte_ordered_cursor_indexes` during a quiet
  period: the additive index builds take write locks, with a five-second lock
  wait and a sixty-second statement timeout; failure rolls back the migration.

- Event delivery workers claim at most their eight execution slots, preventing
  slow sinks from expiring leases in a local batch queue. Workers check ownership
  before sending and budget claim/dispatch delays, transport, and acknowledgment
  within the lease. The default settings remain valid; the five-second difference
  between lease and transport timeouts is reserved for acknowledgment. Delivery
  remains at least once and consumers must deduplicate by `event_id`.

- Backups enforce byte and row-work budgets during snapshot capture and bound
  final serialization. PostgreSQL fetches rows in primary-key order instead of
  sorting full JSON rows; memory capture also stops before retaining an
  oversized corpus. Failures include content-free resource accounting.
  `HUBUUM_BACKUP_MAX_CAPTURE_ROWS` defaults to 1,000,000; the existing byte
  ceiling remains 256 MiB. Administrator backups and verification recapture
  honor both configurable limits and write compact JSON. Format 6 and restore
  semantics are unchanged; see [capture limits](docs/backup-restore.md).

- Canceled login requests no longer permanently consume in-memory rate-limit
  capacity, including the local fallback used during Valkey outages. Login
  reservations expire within a bounded lifetime, and late or repeated completion
  cannot consume another request's reservation or undo an administrative reset.

- Failed best-effort memory import items roll back schema activation, queued
  work, and audit events. Preflight validation also isolates failed items.
- Staging a policy superseded by a newer active schema allocates a new revision
  that can be activated, instead of reusing an obsolete staged revision.
- Schema task progress and completion timestamps remain in UTC on non-UTC
  PostgreSQL connections, keeping tasks readable between batches and after
  cancellation following class deletion. Successful and superseded schema work
  records common task completion and duration metrics.
- Imports can activate staged schema-removal revisions without retaining the
  class's previous schema policy.
- **Breaking string-order change on locale-collated databases:** String cursor
  sorts now use byte ordering consistently in PostgreSQL and authorization
  pagination. Restart in-progress string-sorted pagination after upgrading.
  Raw computed-filter queries avoid unnecessary computed enrichment.
- Page external-authorization candidates in storage for class, object, computed
  object, direct relation, export-template, history, task, and structured-search
  lists. Skipping totals stops policy work once the response page and look-ahead are
  authorized; exact totals retain bounded candidate and response state. Sparse
  policies and token scopes preserve complete pages and stable cursors. History
  now accepts omitted totals from storage when `include_total=false`. Ranked text
  search also starts with a small policy batch and grows it for sparse results.
- Atomically throttle PostgreSQL token activity refreshes so concurrent
  authentication with the same stale token performs one `last_used_at` update
  per throttle window. Delayed observations cannot move activity timestamps
  backward, and activity-recording failures remain nonfatal to authentication.
- Memory imports resolve collection paths with the same root-relative semantics
  as PostgreSQL, including revision-checked class and object updates.
- Schema tasks expose reports only to unscoped administrators, including through
  generic task details, events, listings, and counts. Worker failures terminate
  schema checkpoints, rejected memory policies leave no persisted changes, and
  schema provenance survives cross-backend restore with non-UTC connections.
- Capture PostgreSQL backup tables row by row so large current-state and history
  sections do not fail at PostgreSQL's single JSON-array size limit.

### Security

- Update rustls to 0.23.45 to reject TLS 1.3 handshake messages received at the
  wrong encryption level (RUSTSEC-2026-0285).

- Principal credential, settings, and service-account management now honor the
  selected permission backend's administrator decision. Local admin-group
  membership no longer overrides external policy denial to access another
  principal's credentials or settings, or manage unrelated service accounts.
  External administrators can manage these resources without local admin-group
  membership; self-management and human owner-group permissions are preserved.
- Related-object and related-class endpoints now apply the selected authorization
  backend to every returned path vertex and relation before producing contents,
  totals, or pagination cursors. Graph responses also authorize their edges.
  Local administrator membership no longer bypasses external descendant policy,
  and token resource boundaries apply to intermediate vertices. Returned contents
  retain their captured authorization attributes across concurrent collection
  moves or edits.
- **Breaking query-limit change for external authorization only:** Hubuum bounds
  delegated traversal candidate loading and policy checks at 10,000 candidates.
  Narrow filters or reduce traversal depth for previously accepted larger external
  queries before upgrading. Local authorization retains its existing traversal
  limits and is not subject to this new cap.
- **Breaking storage-adapter contract change:** External adapters must apply
  `StorageRelationIdsQuery::max_results()` before materializing relation rows.
  Update class touching/between and object between queries before using delegated
  traversal. Existing query constructors and `into_parts()` remain source compatible.
- **Breaking validation change:** JSON Schema instance validation now rejects
  excessive reference/combinator expansion before compilation and enforces
  document and instance-work limits, including on cached validators. Pattern
  compilation and regex backtracking have explicit limits. This prevents small
  schemas from triggering exponentially amplified work inside object-write
  transactions; existing class locks and revision checks remain in place.
  Before upgrading, simplify schemas that use recursive/dynamic or anchored
  references, nested resource IDs, `unevaluatedProperties`, or `unevaluatedItems`;
  use acyclic local JSON Pointer references and explicit properties/items.
  Split oversized schemas or data and reduce excessive numeric precision,
  exponents, or pattern complexity. Stored schemas are rechecked when used;
  update unsupported validated class schemas before resuming object writes.
  See [JSON Schema validation limits](docs/json_schema_validation.md) for exact
  limits, migration guidance, and separate debug/release measurements.

### Breaking changes and upgrade notes

- **Breaking backup resource policy:** offline backups now enforce the configured
  byte ceiling, and all captures enforce enumerated-row limits. An individual
  PostgreSQL source row must also fit the byte ceiling before private-field
  removal. Deploy matching API, worker, and administrator settings; explicitly
  raise `HUBUUM_BACKUP_MAX_OUTPUT_BYTES` and/or `HUBUUM_BACKUP_MAX_CAPTURE_ROWS`
  after provisioning resources for workloads that exceed the defaults.
- **Breaking experimental storage SDK 0.3:** adapter implementations and callers
  of `capture_backup_snapshot` must accept/pass `StorageBackupBudget` and enforce
  it during enumeration. Update all SDK dependencies together and rerun
  conformance; see the storage adapter SDK upgrade guide.

- **Breaking schema-policy updates:** Schema PATCH and legacy import overwrites
  that change policy on a nonempty class now return a conflict. Clients must
  stage a revision, request impact, and explicitly activate it. Pending activation and aggregate reports require
  administrator authority. Imports select the staged revision with
  `schema_activation` and must provide its exact class policy.
- **Breaking backup format:** Format 6 replaces format 5 and adds schema revisions,
  state, evidence, and history. Restore older artifacts with their matching old
  release before migrating the database and creating a format 6 backup. No artifact converter
  is provided. Install matching server, administrator, and restore-executor
  binaries, drain old workers, and run migrations before starting new processes.
  Existing enforced objects start pending; request revalidation after migration.
- The storage SDK advances together from 0.2.0 to 0.3.0, with the new
  `hubuum-schema-diagnostics` crate joining the coordinated train. External adapters
  must implement `SchemaEvolutionStorage`, support the new task/event
  vocabularies and import activation input, and map the new logical backup
  sections. Update exact SDK dependencies together and rerun conformance; see
  the storage adapter SDK upgrade guide.

## [0.0.14] - 2026-09-10

### Fixed

- Memory backups preserve external membership provenance so directory sync can
  revoke memberships after a PostgreSQL restore. History-inclusive memory
  restores retain task event logs and soft deletions, order temporal history
  chronologically, and accept supported legacy correlation IDs.
- History-free restores now preserve resource revisions while establishing
  current temporal snapshots through the shared storage contract. Subsequent
  default backups remain restorable, including after further mutations.
- Backup creation now rejects snapshots that violate restore validation before
  reporting success. The memory adapter now restores the captured resource
  state and retained history atomically, following the same recovery contract
  as PostgreSQL.

### Upgrade notes

- Install the matching server, administrator, and template worker binaries
  together. Update the separately deployed `hubuum-admin --restore-executor`
  to apply these recovery fixes. Existing history-free artifacts can be restored
  directly with the fixed executor; see the backup/restore guide.
- This release retains backup format 5 and adds no database migration. The
  certified application upgrade and rollback path is `v0.0.13` to this release;
  application rollback retains the migrated database.

## [0.0.13] - 2026-09-09

### Upgrade notes

- Install the matching server, administrator, and template worker binaries
  together. Update the separately deployed `hubuum-admin --restore-executor`
  so restore execution uses these fixes.

### Fixed

- Full restores now wait for live server instances to acknowledge the current
  maintenance generation instead of failing drain-state validation while a
  heartbeat is still pending.
- PostgreSQL restores preserve JSON `null` in required JSON columns, including
  object data, instead of converting it to SQL `NULL` and failing a not-null
  constraint. Existing format 5 backups remain readable without modification.

## [0.0.12] - 2026-09-08

### Upgrade notes

- The certified application upgrade and rollback path is `v0.0.11` to this
  release. Create and verify a version 5 backup before upgrading. Installations
  on `v0.0.9` or older must first upgrade to `v0.0.10` or `v0.0.11` and create a
  version 5 backup; older backup formats are not converted in place.
- Drain old workers and quiesce backup, import, and restore operations during
  the mixed-version interval. Run `hubuum-admin --migrate` before starting
  upgraded API or worker processes. The default `single` role mode retains the
  existing database credential; adopting `split` roles is optional and requires
  the documented role and credential setup.
- Install the matching server, administrator, and `hubuum-template-worker`
  binaries together. Deploy `hubuum-admin --restore-executor` before permitting
  web restore confirmations, and update clients to poll the capability-protected
  status endpoint after confirmation returns `202 Accepted`.
- Update the Treetop schema and optional-ID policy guards before deploying with
  external authorization. Review the traversal, export, and template batch
  limits described below. Keep the existing token-hash key during a mixed-version
  rollout; rotate keys only through the staged key-ring procedure.
- Third-party storage adapters must follow the coordinated experimental SDK
  `0.2` migration. SDK package publication is separate from this server release.
- Application rollback retains the migrated database; it does not downgrade the
  schema or make newer backup/import formats readable by the previous release.
  After split-role adoption, keep old synchronous web restore confirmation
  blocked and use the new one-shot administrator restore path until this
  release is restored.

### Added

- Both server and administrator commands now accept `--secret-source` and
  `--secret-file-root`, with CLI options taking precedence over their environment
  counterparts. Mounted database credentials now cover administrator readiness,
  migrations, backups, and restores as well as the server: `database/url` is
  the runtime/shared URL, and `database/migration-url` is the privileged URL.
  `single` remains the default role mode; `split` requires the privileged URL
  for migrations and restores. The configuration guides now explain supported
  secrets, precedence, and complete single/split deployment examples.

- Added opt-in OpenTelemetry distributed tracing through OTLP/HTTP protobuf
  over verified HTTPS, with bounded batch export, root sampling controls, W3C
  request and outbound propagation, an export-time span and attribute
  allowlist, JSON log trace correlation, low-cardinality health metrics, and
  bounded graceful shutdown. Authentication provider and identity-refresh
  phases use closed provider/result categories. Task admission and audit events
  persist only a validated trace/span link so task execution, event fan-out,
  and delivery retries remain connected across worker and process boundaries
  without storing baggage or exposing trace context through public task or
  event JSON. Storage spans cover every selected backend, computed-field
  rebuild tasks retain their initiating request link, and audit trace links
  remain immutable. Version 5 backups without trace fields or with legacy
  invalid correlation IDs remain compatible with restore verification.
  Database readiness checks require both tracing migrations even when a
  newer migration from another release is already applied.
- Added opt-in deterministic large and huge operational benchmark profiles with
  skewed relational, history, computed, authorization, task, and event data;
  production API and worker workloads; standard and extended limit coverage;
  correctness-gated scale reports; resource and lifecycle evidence; and
  isolated backup/restore verification. Pull requests select the expensive
  tiers only through `ci:scale-large` or `ci:scale-huge`, while scheduled and
  manual runs retain explicit profile control. A calibrated fixed-binary growth
  matrix changes objects or object relations independently by +20%, +50%, and
  +100%, and reports exact baseline and expanded corpus sizes with absolute and
  relative search, relation, traversal, database, and index costs. The scale
  report also measures object-graph searches across calibrated depths, reports
  returned nodes and edges, and distinguishes fixed-local-graph volume cost
  from growing-density fan-out. The scale workflow leaves base/head
  code-regression detection to `rust-pr-bench`.
  Machine-readable impact reports support arbitrary controlled increments
  without treating simultaneous large-to-huge changes as causal. A shared
  benchmark frontend consumes adapter-owned scale traits, records neutral and
  backend-specific resource evidence, renders matching backends side by side,
  and publishes a consolidated, updatable pull-request report.
- Added a deterministic operational-contract snapshot and blocking
  compatibility gate for Prometheus metrics, environment configuration, event
  envelopes, backup/import/export formats, and public server/admin CLI options.
  Intentional breaks require baseline-specific expiring exceptions and matching
  migration notes; the generated metric reference replaces a duplicated manual
  inventory. Runtime metric construction and label validation, numeric bounds,
  cross-field rules, serialized document fields, and CLI dependencies now feed
  the same checked definitions used by the snapshot, including OpenTelemetry
  configuration and metrics. Relaxed CLI constraints remain additive, and
  exceptions must cite notes from the candidate release.
  Event version checks cover both base and revision-aware production events,
  including serialized field-type changes, and import section catalogs follow
  serialized graph names. Batch and traversal-depth limits track validated runtime bounds, and
  required positional arguments and custom CLI parsers no longer prevent
  compatibility classification.
- Added `hubuum-admin --verify-backup` for bounded offline validation and an
  opt-in isolated PostgreSQL restore drill with empty-target and production-
  endpoint safeguards, sanitized JSON evidence, readiness checks, and explicit
  cleanup ownership. Release and scheduled CI now restore current, adjacent-
  release, and history-free artifacts and smoke-test the restored API, worker,
  authentication recovery, history, token exclusion, and computed rebuilding.
  Existing installations on v0.0.9 or older must first upgrade to v0.0.10 or
  v0.0.11 and create a version 5 backup; version 4-or-older artifacts are not
  converted in place.
- Added an opt-in split PostgreSQL role topology. **`single` remains the
  default**, including when `HUBUUM_DATABASE_ROLE_MODE` is unset: one shared
  database login through `HUBUUM_DATABASE_URL` can serve runtime, migrations,
  and restore execution. Set `HUBUUM_DATABASE_ROLE_MODE=split` to opt into
  distinct non-login owner, dedicated migrator, and non-owning runtime roles,
  with a generated privilege manifest, catalog-backed warn/strict startup
  diagnostics, administrator SQL and JSON reporting, and Compose, single-host,
  and distributed deployment workflows that keep the migration credential out
  of API and worker containers. Both modes use a separate, non-listening
  executor process for web restores, with document-free terminal receipts for
  capability-authenticated status polling. See
  [PostgreSQL Database Roles](docs/database_roles.md) for both deployment modes.
- Added bounded online token hash key-ring rotation with versioned bearer
  tokens, active and previous verification keys, race-safe migration of legacy
  digests, strict stable-key startup enforcement, per-key retirement
  diagnostics through `hubuum-admin --token-key-status`, redacted runtime ring
  identity, and low-cardinality authentication and stored-token metrics.
- Added a common typed secret-source layer with non-printing binary values,
  validated aliases and versions, async environment and confined mounted-file
  providers, entry- and byte-bounded single-flight caching, atomic provider
  groups, explicit stale policy, health diagnostics, and low-cardinality
  metrics. PostgreSQL,
  token hashing, LDAP bind passwords, event sinks, and remote targets now use
  the shared boundary; existing environment names remain compatible, and LDAP
  supports `bind_password_ref` with ambiguous inline/reference configuration
  rejected.

### Changed

- Batch email subject/body rendering and remote-call URL/header/body rendering
  into one disposable template worker per operation, sharing context serialization
  and avoiding duplicate email syntax compilation. Remote-target syntax checks
  also use one batch. Per-template limits and outbound validation remain enforced.
  **Breaking (batch resource limits):** the five-second deadline, 16 MiB input
  allowance and 128 MiB live Rust heap budget now cover the entire batch. Reduce
  combined template size or execution work for operations that exceed these
  limits; remote targets must have at most 128 headers. Deploy the matching worker
  binary with the server and administrator. See [template worker limits](docs/template_worker.md).

- **Breaking (external authorization):** prospective resources use distinct
  identities and omit unknown endpoint IDs. Upload the updated Treetop schema
  and guard optional ID attributes with Cedar `has` checks before deployment.
- **Breaking (experimental storage SDK 0.2):** update all seven packages together,
  supply traversal budgets, and implement fenced import execution with atomic
  item receipts.
  Apply the single runtime-hardening migration before starting workers.
- **Breaking (resource limits):** graph depth is now bounded by
  `HUBUUM_MAX_TRANSITIVE_DEPTH` even when requests
  omit depth. Traversals reject excessive generated work before pagination;
  external-policy exports use bounded candidate pages and a total scan limit.
  Narrow oversized export queries and reduce traversal depth when upgrading.
- **Breaking (experimental storage SDK):** computed-field definitions, task
  execution updates, completion artifacts, computation rebuild state, and class
  schema policy now use proof-carrying types that make invalid combinations
  unconstructable. `hubuum-computed-fields` joins the lockstep storage SDK release
  train, and adapters must accept its validated `Definition`, use the new active
  and terminal task status types, match the completion payload variants, and
  migrate class builders to `StorageClassSchemaPolicy`. The HTTP response shapes
  remain compatible. The database migration normalizes any live legacy class row
  that enabled validation without a schema, version 5 restore applies the same
  compatibility normalization to current and historical class rows, and database
  constraints prevent that state from recurring.
- **Breaking (experimental `hubuum-events-core` API):** correlation IDs now use
  the validated `CorrelationId` newtype, and event provenance can carry an
  optional validated `TraceLink`. Callers must construct correlation IDs with
  `CorrelationId::new` before passing them to event context or envelope
  builders. Correlation-ID accessors retain the validated type; call `as_str()`
  when a string is needed at a serialization boundary. Public event
  serialization remains unchanged.
- **Breaking (experimental `hubuum-storage-core` API):**
  `EventFanoutStorage::process_event_fanout_batch` now returns
  `StorageEventFanoutOutcome` instead of `usize`, and task create/projection
  types carry optional trace links. Third-party adapters must return the
  processed count plus the source events' trace links and persist/project the
  nullable task trace-link fields. Apply the included task and event trace-link
  migration before starting upgraded API or worker processes.
- **Breaking (database deployment, both `single` and `split` modes):** server
  container entrypoints no longer apply migrations. Run
  `hubuum-admin --migrate` as a one-shot workload before rolling the server.
  In the default `single` mode, keep the existing `HUBUUM_DATABASE_URL`; no new
  database roles or separate migration credential are required. Migration and
  restore commands use that URL unless an optional
  `HUBUUM_MIGRATION_DATABASE_URL` override is configured.
  `--legacy-single-role-migration` remains as a deprecated compatibility alias.
- Deployments opting into `HUBUUM_DATABASE_ROLE_MODE=split` must provision the
  documented owner, migrator, and runtime roles, use `HUBUUM_DATABASE_URL` for
  the runtime login and `HUBUUM_MIGRATION_DATABASE_URL` for the migrator login,
  and complete the [split-role adoption sequence](docs/database_roles.md#adopting-an-existing-single-role-database)
  before enabling strict checks or web restore confirmation. These role and
  credential changes are optional for installations remaining in `single`
  mode. Existing users of the split-only local Compose example must also retain
  `POSTGRES_USER=hubuum_bootstrap` when reusing its database volume.
  Split-role migration serializes with
  confirmation, refuses an in-flight confirmed restore, preserves validated
  stages, and transfers table ownership before attached sequences. Rollback
  must leave old synchronous web confirmation blocked; use the new one-shot
  administrator restore path until the executor-based release is restored.
- **Breaking (full restore, both `single` and `split` modes):**
  `POST /api/v1/restores/{restore_id}/confirm` now returns `202 Accepted` after
  queuing the validated operation instead of completing the replacement
  synchronously. Deploy a separate `hubuum-admin --restore-executor` process
  before allowing web restore confirmations in either mode. In the default
  `single` mode, it uses the existing `HUBUUM_DATABASE_URL` unless the optional
  migration URL override is configured; in `split` mode, it requires
  `HUBUUM_MIGRATION_DATABASE_URL` with the migrator credential. Update clients
  in both modes to poll `GET /api/v1/restores/{restore_id}/status` with the
  restore capability until `succeeded` or `failed`. One-shot
  `hubuum-admin --restore` remains available in both modes and executes the
  restore in its own process, without requiring a separately running executor.
- Temporal history and append-only audit-event triggers now reject forged
  restore and purge session flags from the runtime role. Event retention uses
  a bounded, allowlisted security-definer function tied to an existing durable
  claim instead of granting the runtime role direct event deletion.
- **Breaking (experimental `hubuum-storage-core` API):** token creation and
  renewal now receive typed `StorageTokenDigest` values, authentication and
  hash-based revocation accept bounded credential candidates, successful
  authentication reports migration outcome, and every complete adapter must
  implement `TokenStorage::token_key_usage`. Third-party adapter authors must
  persist token format, hash algorithm, and optional key ID metadata and add
  the new aggregate diagnostic before upgrading.
- Newly issued bearer values use the opaque `hbt1.<key-id>.<secret>` format.
  Existing unversioned tokens and the single `HUBUUM_TOKEN_HASH_KEY`
  configuration remain compatible; clients that already treat bearer values
  as opaque require no change.
- **Breaking (experimental `hubuum-events-core` API):** removed
  `resolve_event_sink_secret`, `resolve_event_sink_secret_uri`, and
  `EventSinkSecretError`, which read process environment directly from the
  domain event crate. Sink adapters must now receive a resolved
  `hubuum_secrets::SecretValue` through `SinkDelivery` and use
  `hubuum_event_sinks_common::resolve_secret_uri` for URI substitution.
- Operators can set `HUBUUM_SECRET_SOURCE=file` with
  `HUBUUM_SECRET_FILE_ROOT` to use bounded regular files, including confined
  Kubernetes projected-secret symlinks. LDAP, event, and remote integrations
  observe rotation after cache refresh; PostgreSQL pools and token hashing
  load their values at startup and require process restarts after changes;
  token-key changes follow the staged key-ring rollout.

- **Breaking:** template execution requires `hubuum-template-worker` beside the
  server and administrator binaries. Containers and release archives include
  it. Rendering and validation now enforce worker heap, deadline, admission,
  protocol, and output budgets. Async worker supervision keeps request threads
  responsive, bounds waiting work, and cleans up cancelled children, with
  lifecycle logs and metrics. Remote URLs and headers and email subjects have
  smaller output caps. Existing integration and export trailing-newline
  behavior is preserved. See `docs/template_worker.md` for limits and deployment.

### Fixed

- Windows administrator backups now reset the ACL subprocess's module search
  path so inherited PowerShell 7 paths cannot prevent loading the Windows
  PowerShell ACL cmdlets. Backups retain their owner-only permissions.

- Explicit `--database-url` arguments are no longer overwritten by an inherited
  environment value during server startup. Explicit runtime and migration URL
  arguments override the selected secret source; missing required files never
  fall back to environment credentials. Container startup forwards the server's
  secret-source and database overrides to its administrator readiness probe.
  Restore verification also checks mounted database URLs before allowing a
  disposable restore target, preserving production-database safeguards.

- Best-effort imports now publish only the current item's references after
  commit, avoiding repeated copies of earlier
  imported objects and schemas.
- Queued executions refresh external identity state and apply max-stale policy
  before constructing an execution principal.
- Import effects and item results commit together under a task claim fence;
  recovery reconciles completed imports from durable results after worker loss.
  Planning and dry-run result writes also require the current claim, and backups
  omit execution claim metadata.
- Authenticated reads avoid unnecessary audit transactions, and failed bearer
  authentication is reused by handler extractors instead of repeated.
- Outbound HTTP timeouts and duration measurements now include DNS screening.
- Computed-field backfills lock classes before objects, matching object updates
  and preventing concurrent rebuilds from causing deadlocks and HTTP 500 errors.
- Restored `hubuum-admin --restore` support for FIFOs and shell process
  substitution after backup-verifier file restrictions inadvertently rejected
  those inputs. Restore still reads the complete document before validation;
  the verifier's regular-file requirement and size limit are unchanged.
- The memory storage backend now returns HTTP 400 with an actionable message
  when a class update enables schema validation without a schema.
- Recursive object-relation graph queries now expand through indexed adjacency
  lookups instead of repeatedly materializing the global relation corpus, and
  graph responses no longer execute a discarded total-count traversal.
- Production container builds now normalize `/entrypoint.sh` to mode `0755`
  so the non-root runtime user can read it even when the source checkout uses
  restrictive group-oriented permissions.
- PostgreSQL endpoint diagnostics and disposable-restore target comparisons now
  preserve explicit non-default ports instead of reporting and comparing every
  endpoint as port 5432.

## [0.0.11] - 2026-08-30

### Added

- Added an experimental process-local `memory` storage backend that implements
  the complete selectable-backend contract independently of PostgreSQL. It is
  intended for contract validation and disposable development runs; it is not
  durable and must not be used for production data. The shared conformance,
  service, transaction, readiness, import, backup, and HTTP compatibility
  scenarios now run unchanged against both registered adapters.
- The experimental public storage adapter SDK now has a closed six-crate
  crates.io graph, one lockstep `0.1.0` version, exact in-graph dependencies,
  Rust 1.88 MSRV and feature guarantees, explicit closed/non-exhaustive enum
  policy, deprecation rules, coordinated release order, and adapter upgrade
  process. `hubuum-storage-conformance` is the supported certification entry
  point; the root application and PostgreSQL adapter remain internal.

### Changed

- **Breaking (workspace storage API):** audit event bodies now use the
  validated backend-neutral `AuditDocument` construction path. It owns summary,
  snapshot, metadata, and schema-version semantics; `NewEvent::from_document`
  replaces the removed payload mutation setters. Collection snapshots are
  constructed from `StorageCollection`, and selectable-backend conformance now
  compares the exact persisted document. Adapter authors must construct and
  validate an `AuditDocument` before appending an event and keep native event
  rows as private serialization details.
- The workspace storage contract now exhaustively specifies every pageable,
  searchable, batched, and complete-collection method, including supported
  query keys, cursor/count/visibility behavior, ordering, multiplicity,
  completeness, bounds, snapshot consistency, and portable errors. Adapter
  changes that omit a method contract now fail the architecture suite.
- Storage semantic evidence is now method-aware: every contract method has one
  machine-checked effect classification and direct named evidence, and the
  context-free writer inventory is enforced exhaustively so new workflow
  writers cannot be omitted silently.
- **Breaking (workspace storage API):** authorization candidate reads now
  accept cursor-page query types and return `StorageCandidatePage<T>`, while
  unified-search reads return bounded pages of
  `StorageUnifiedSearchCandidate<T>` with adapter-owned rank cursors. Complete
  adapter implementations must apply the requested look-ahead limit, report
  `has_more`, preserve stable cursor order, and construct the rank cursor beside
  every unified-search row.
- Delegated collection lists, permission-grid group lists, and unified search
  now authorize bounded storage pages before public paging and retain only a
  response page plus look-ahead. Exact totals still scan every candidate page
  without retaining the complete set, while skipped totals stop as soon as the
  response can be finalized.
- Complete collection enumeration for delegated event and remote-target
  visibility now requires an explicit validated candidate ceiling and returns
  service unavailable above the current 10,000-candidate maximum instead of
  materializing an unbounded set.

## [0.0.10] - 2026-08-30

### Added

- Added a read-only, versioned `POST /api/v1/search` DSL for collections,
  classes, objects, audit events, users, groups, and service accounts. It
  supports typed `and`/`or`/`not`, target-specific fields, stable
  fingerprint-bound cursors, optional exact totals, audit redaction, and
  equivalent permission-aware behavior for SQL and external policy backends.
  Object searches additionally support an optional exact class selector and
  bounded existential related-object predicates.
- Added `POST /api/v1/search/stream`, which accepts the same structured-search
  DSL and emits `started`, ordered tagged `result`, and terminal `done` or
  `error` server-sent events without holding a database connection under client
  backpressure.
- `hubuum-domain`, `hubuum-events-core`, `hubuum-query`,
  `hubuum-task-core`, and `hubuum-storage-core` now have explicit compatibility,
  MSRV, error, runtime, cancellation, and security policies in preparation for
  a possible later crate split. They remain workspace-internal and unpublished
  in this release. An external-crate integration test exercises the future
  adapter-facing surface without making a crates.io support promise.
- The redacted administrator configuration now reports the selected complete
  storage backend and effective non-secret pool settings. Startup logs and
  Prometheus metrics expose the same backend identity, and storage calls have
  uniform bounded tracing plus duration and failure metrics. The server and
  administrator CLI accept the typed `HUBUUM_STORAGE_BACKEND` selector;
  `postgresql` is the sole registered value, empty selects that default, and
  other unknown values fail startup.
- Class object lists now accept up to four named `related.<alias>` filter
  groups. Each group selects one target class, normal target-object fields, and
  an optional bidirectional depth up to 10; groups are combined with `AND`, and
  graph paths remain permission-aware and resource-scoped with both SQL and
  external policy backends. External-policy graph expansion uses explicit
  target, object, and relation work limits.
- Added machine-enforced Rust package support classifications. CI prevents
  internal crates from becoming publishable and automatically adds rustdoc,
  clean-package, and crates.io-backed semantic compatibility checks when a
  crate is deliberately promoted to a supported public status.
- Storage compatibility now has a machine-checked trait-method and input-variant
  evidence inventory, runs representative service and authenticated HTTP paths
  for every registered backend, and uses adapter-private deterministic
  failpoints to verify rollback of compound collection and task-finalization
  writes.
- Breaking storage-adapter API: event envelopes now expose typed, validated
  accessors instead of public raw fields; event sink, subscription, and
  inventory and delivery-work projections now require fallible construction;
  subscription catalogs use `EntityType` and `Action`; event update requests
  use terminal builders; and
  `BackupSnapshotStorage::create_backup_snapshot` is renamed to
  `capture_backup_snapshot`. External adapter authors must migrate field reads
  to accessors, handle `try_build` or `try_new` failures as backend corruption
  when decoding persisted state, use typed subscription catalog values, and
  rename the backup snapshot method.
- Storage query documentation now defines common visibility, counting,
  snapshot, ordering, cursor, limit, and error semantics plus the exact
  identity-membership and collection-authorization filter/sort matrix. The
  remaining method-specific matrices are explicitly required before the
  boundary is promoted to a supported external adapter SDK.
- Storage backend certification now includes a reusable six-part audit
  conformance harness. Every selectable backend must prove that committed
  receipts match durable events, no-ops append nothing, failed mutations roll
  back state and events, durable outbox work reaches a recording sink, and
  logical, backend, and failure telemetry is reported, and stale writes return
  the exact current revision. Reusable retention and deterministic-fault
  runners additionally prove durable retry identity, idempotent completion,
  delivery recovery, restore-coordination rollback, and lease-loss
  finalization while adapters retain native fault injection.
- Storage backends now provide a mandatory backend-neutral unit of work for
  composing collection, class, object, and relation operations. Transactional
  mutations inherit one audit context, and shared PostgreSQL and memory-model
  tests verify whole-graph commit plus state-and-event rollback.

### Changed

- Unified search SSE responses now begin before database search work and emit
  collection, class, and object batches as each completes instead of buffering
  the entire event sequence before returning the response.
- Removed the legacy root PostgreSQL storage implementation tree and direct SQL
  from the storage compatibility harness. PostgreSQL composition is now
  confined to the storage factory, adapter-native fixtures are typed and
  feature-gated in `hubuum-storage-postgres`, and reusable
  application/service/HTTP expectations live in
  `hubuum-storage-conformance`. Deterministic storage fault coverage now
  includes delivery acknowledgement, restore coordination, lease loss, and
  connection loss; high-availability failover remains out of scope.
- Main-branch CI no longer updates a rolling GitHub Release. Native binaries
  remain available as per-run Actions artifacts, while multi-architecture GHCR
  images receive a commit-SHA tag before the movable `main` and `main-full`
  tags are advanced to the same manifest.
- Storage backends now implement one complete compile-time contract for
  catalog and lifecycle operations, authorization and identity, queries and
  history, workflows, operational behavior, and durable-worker notifications.
  Application code exchanges backend-neutral DTOs and errors through uniformly
  observed traits; PostgreSQL owns Diesel rows, SQL construction, transactions,
  native notifications, migrations, and adapter-specific failures. Opaque
  storage contexts preserve the configured backend instance. Resource services
  depend on their exact operation traits; focused adapters implement only the
  traits they support and cannot be selected as complete backends.
  PostgreSQL helpers accept concrete pools only inside the adapter tree.
  Storage-only contexts no longer carry authorization-provider selection;
  policy-aware workflows explicitly require the stronger application context,
  whose `AuthorizationContext::authorization_mode` implementation must choose
  `LocalStorage` or `Delegated` explicitly.
  PostgreSQL is the only selectable production backend, and compatibility tests
  exercise every semantic capability group for every selectable backend.
  Validated domain identifiers now live in the backend-neutral domain crate, and their OpenAPI
  schemas explicitly declare the existing positive-integer invariant. The
  deprecated administrator configuration field
  `exports.database_statement_timeout_ms` remains as an alias for
  `exports.storage_query_budget_ms`.
- **Breaking (workspace storage API):** complete storage adapters must now
  implement `TransactionStorage` in addition to the existing capability
  traits. Capability traits consistently use the `<Domain>Storage` suffix;
  operations use `get_*`, `list_*`, `resolve_*`, and `search_*`; observer hooks
  are `StorageObserver` and `PostgresObserver`; identity administration is
  split into focused bootstrap, scope, membership, service-account, and
  external-identity traits; `TransactionStorage::with_transaction` owns atomic
  callbacks; archive destinations implement async `EventArchiveSink`; and
  paginated operations use `StoragePage<T>` instead of domain-specific
  wrappers. `WorkerNotificationProvider` is now an
  optional application-composition provider rather than a required
  `StorageBackend` supertrait. Long positional parts aliases are replaced by
  named private-field types, token issuance policy construction validates its
  invariants, and retention orchestration can no longer be overridden by
  adapters. Adapter authors must update method names, await archive calls,
  provide atomic transaction-scoped lifecycle accessors, attach notification
  providers explicitly when supported, and use the named `StorageError`
  constructors. Named parts structs replace the most error-prone positional
  decompositions introduced or changed by this boundary work. Static
  application selection remains unchanged; there is no dynamic plugin
  interface.
- **Breaking (workspace storage API):** task execution now uses separate
  `StorageTaskActiveUpdate` and `StorageTaskTerminalUpdate` values. Both are
  fallible, claims require an active task with a projected lease expiry, and
  `StorageTaskCompletion::try_new` requires the task kind plus its matching
  export, backup, remote-call, or absent artifact. Task progress and task
  projections also use fallible construction. Adapter authors must replace
  `StorageTaskStateUpdate::new`, `StorageTaskCompletion::new`,
  `StorageTaskProgress::new`, and `StorageTaskBuilder::build`, map invalid
  persisted projections to `StorageErrorKind::Backend`, and verify that a
  completion's declared kind matches the claimed stored task. PostgreSQL now
  rejects negative task progress counters with database constraints. Operators
  upgrading a database containing negative values in `tasks.total_items`,
  `processed_items`, `success_items`, or `failed_items` must repair those rows
  before running migrations.
- Persisted reversed history intervals and negative computed-field revisions
  are now consistently reported as `StorageErrorKind::Backend` instead of
  `Internal`.
- **Breaking (workspace storage API):** ordinary storage mutations now require
  `EventContext`; resource lifecycle mutations return `StorageMutationOutcome` with a
  non-empty set of durable `StorageAuditReceipt` values for commits and no receipt for
  genuine no-ops. Import
  and restore implement `ImportStorage` and `RestoreStorage` directly, and
  logical/native observers are supplied explicitly by application composition.
  External
  adapter authors must remove optional audit contexts, return the new outcome
  type from resource methods, provide telemetry observers, implement the
  reusable audit fixture, and be added to the sealed certification registry.
  No database or HTTP migration is required.
- **Breaking (workspace storage API):** the backend-neutral domain, query, event,
  and storage contracts now keep database and application implementation
  details behind their crate boundaries. External adapter authors must replace
  raw lifecycle, event, principal, metadata, and revision integers with the
  matching `hubuum-domain` IDs and `ResourceRevision`; use
  `StorageRevisionTarget` instead of formatted revision-owner keys; construct
  and mutate `QueryOptions` through its bounded collection and cursor APIs;
  handle the now-fallible `QueryOptions::set_limit` method, which rejects zero
  and values outside the native signed limit range;
  replace `SQLMappedType` and the JSONB-named inference helpers with
  `QueryScalarType` and the `infer_*` helpers; use semantic event `parse`
  methods instead of `from_db`; and update matches to the semantic
  `StorageErrorKind` names. HTTP shapes, database schemas, and persisted event
  documents are unchanged by this Rust boundary cleanup.
- **Breaking (workspace storage API):** capability ownership and naming now
  align across traits, discovery modules, family bounds, and observer labels.
  Adapters must rename `AuthorizationStorage` to `AuthorizationDataStorage`,
  `CollectionAuthorizationStorage` to
  `CollectionAuthorizationQueryStorage`, `ComputedFieldLifecycleStorage` to
  `ComputedFieldStorage`, `EventSubscriptionStorage` to
  `EventConfigurationStorage`, `EventDeliveryStorage` to
  `EventDeliveryWorkerStorage`, and `BootstrapStorage` to
  `LocalIdentityCredentialStorage`. Group listing and lifecycle belong to
  `GroupStorage`; `GroupMembershipStorage` owns membership reads and mutations;
  and retained-token listing belongs to `TokenStorage`. Pageable operations use
  `list_*`, while complete policy projections use `load_*`; page-returning
  method names no longer carry a redundant `_page` suffix. Renamed operations
  otherwise use consistent `resolve_*`, `update_*`, and
  service-account-specific names. The coarse cross-cutting family is
  `OperationalStorage`, matching the other singular family bounds. Observer
  capabilities are typed `StorageCapability` values; storage metrics users
  must update label selectors such as `authorization` to
  `authorization_data`, `event_subscriptions` to `event_configuration`, and
  `event_delivery` to either `event_delivery_administration` or
  `event_delivery_worker`; the membership label is `group_membership`.
  Capability labels now uniformly use the singular trait stem, for example
  `collection`, `collection_authorization_query`, `computed_field`,
  `task_queue`, and `transaction`. Complete
  batch reads now use `load_token_metadata_by_ids` and
  `load_export_template_health` rather than `get_*` names. Authorization
  candidate enumeration is now named `load_authorization_*_candidates`, group
  candidate queries accept filters only, and the duplicate collection-grant
  methods on `CollectionAuthorizationQueryStorage` are removed in favor of
  `AuthorizationDataStorage::{list_local_collection_grants,
  get_local_collection_grant}`. Operational adapters must also rename
  `list_export_templates_for_audit` to `load_export_templates_for_audit`.
  `ExportTemplateStorage` no longer duplicates class ownership lookup; callers
  must use `ClassStorage::resolve_class`.
- **Breaking (workspace storage API):** object aggregation accepts one
  `StorageObjectAggregateAuthorization` strategy that carries a delegated authorizer
  when required. The query no longer stores a separate authorization mode, so
  callers cannot construct storage/delegated mode and callback mismatches.
  Delegated target and object authorization, computed-definition resolution,
  aggregation, and paging now share one repeatable-read snapshot. The native
  read transaction remains open while the application-owned policy backend
  evaluates bounded candidate batches.
- **Breaking (workspace storage API):** contract value names now consistently
  begin with `Storage`, while persistence ports retain the
  `<Capability>Storage` form. Adapter authors must rename authentication,
  authorization, computed-object, history, relation-query, unified-search,
  event-worker, metric, operational, mutation, and other previously unprefixed
  values. `ObjectAggregateStorageQuery` becomes
  `StorageObjectAggregateQuery`; the canonical flat class projection becomes
  `StorageClass`, while the projection embedding its collection becomes
  `StorageClassWithCollection`. `StorageTaskPageQuery` becomes
  `StorageTaskChildListQuery`, `StorageRemoteHttpMethod` becomes
  `StorageRemoteTargetHttpMethod`, `StorageObjectsByClassCount` becomes
  `StorageObjectCountByClass`, and `StorageRestoreTimestampParts` becomes
  `StorageRestoreTimestampsParts`. The fallible authentication-attempt and
  token-observation constructors now use `try_new` and return
  `StorageValidationError`; `StorageTokenIssuancePolicy::new` becomes
  `StorageTokenIssuancePolicy::try_new`; the task-create and object-aggregate
  query builders now terminate with `try_build`.
- **Breaking (workspace storage API):** storage pages now use one
  `StoragePage<T>` with an optional non-negative exact total instead of a
  negative sentinel or a second counted-page type. Persisted record metadata
  uses explicit UTC timestamps and rejects reversed creation/update order.
  Restore identities, artifact digests, lifecycle timestamps, remote-target
  transports and policies, event-delivery and computed-rebuild states, retained
  events, and backup rows validate their invariants at construction. History
  metadata, import DTOs, group membership, user details, remote transports, and
  remote-call artifact targets expose named parts where positional
  decomposition would be especially error-prone. Contract DTO timestamps use
  explicit UTC values; adapters must convert native timestamp representations
  at their private boundary. Import execution policy, identity-key scopes,
  class schema-validation state, and permission replacement behavior are now
  concrete before crossing into an adapter; adapter authors must remove native
  fallback defaults for those values.
  `StorageErrorKind::ValidationFailed` distinguishes semantically invalid
  content, and malformed persisted conflict metadata becomes an internal
  storage error instead of panicking. The complete storage contract no longer
  exposes a generic unsupported-operation result; all mandatory behavior must
  be implemented. `StorageTaskCreateRequestBuilder::try_build` now returns a
  result and rejects negative totals and zero active-task capacity; callers
  must handle that validation error. Ordinary `StorageTask` projections expose
  lease presence and expiry without exposing or prescribing a UUID claim-token
  representation. `StorageTaskClaim::try_new` rejects mismatched task and lease
  identifiers, and `StorageTaskResultCounts::try_new` centrally rejects negative
  task progress counts. Task status, lifecycle timestamp, and lease
  combinations are validated at projection construction. Restore lifecycle
  markers cannot follow the row's update timestamp, and synchronization success
  cannot follow the latest attempt. `StorageTaskGaugeLastTerminal` now requires
  a terminal timestamp instead of accepting `Option`; metric and operational
  snapshots correlate their counts and timestamps. Computed-object page
  projections must exactly match unique returned rows. Recorded-event audit
  receipt conversion is now infallible, so callers must remove result handling
  around `StorageRecordedEvent::into_audit_receipt`. Group pages now carry one
  query from which adapters
  derive an optional exact count, while computed-object requested/execution
  queries validate their shared predicate and count intent, normalized stable
  ordering, effective page limit, and one-row look-ahead. Export task artifacts
  and retained output projections require exactly one typed content variant
  and a non-negative warning count. Backup task artifacts derive their byte
  size and SHA-256 digest from their document, and retained backup projections
  validate those values. Token-scope permission lists now carry
  `StorageAuthorizationPermission` values instead of strings, and service-account
  disable outcomes carry `StorageTaskKind` values instead of task-kind strings;
  adapter authors must remove string parsing at those boundaries. Task-output
  durations reject negative phases. Shared
  projection validators now return an unclassified `StorageValidationError`:
  applications must map caller values with `into_request_error`, while adapters
  must map rejected persisted projections to `StorageErrorKind::Backend`.
  Fallible constructors consistently use `try_new` or `try_build`; adapter
  authors must update constructor names and handle these validation results.
- **Breaking (backup/restore):** full backups are version 5 and restore rejects
  version 4. Version 5 uses stable logical resource and history section names,
  semantic class/object/principal fields, permission-name arrays,
  `history_entry_id`, `create`/`update`/`delete` history operations, and
  explicit RFC 3339 UTC timestamps. PostgreSQL tables, legacy columns, trigger
  operation codes, credentials, and worker-claim fields are mapped or excluded
  privately by its adapter. Operators must create new backups after upgrading;
  adapters must project their persistence layout to the version 5 logical
  schema.
- Administrator configuration responses add `database.backend` and
  `exports.storage_query_budget_ms`; the deprecated
  `exports.database_statement_timeout_ms` alias remains with the same value.
  Database diagnostics document the backend-unavailable `404` response. The
  token-resource and remote-invocation `oneOf` variants remain JSON-compatible
  with v0.0.9, and optional provenance task IDs still accept the same
  integer-or-null values. No client migration is required because the
  token-resource and remote-invocation `oneOf` variants are schema-identical to
  v0.0.9 and optional provenance task IDs retain the same integer-or-null
  representation.
- **Breaking (storage operations):** event retention now uses durable
  claim/archive/complete batches. `HUBUUM_EVENT_RETENTION_ARCHIVE_PATH` names a
  directory, not an append-only JSONL file; operators using local archival must
  create or point to a durable directory and must not reuse the old file path.
  Each claim is atomically written as `<batch-uuid>.jsonl`. Failed archives
  retain the same claim and source events for retry, and completion deletes
  exactly the claimed IDs. The new retention-claim migration is applied
  automatically before the worker runs.
- Backend-neutral logical metrics traits and DTOs now live in
  `hubuum-storage-core`. PostgreSQL pool statistics remain adapter-owned and
  are projected by application composition into the root-owned compatibility
  shape used by the legacy database endpoint and gauges.
- Event worker and retention configuration validation now uses backend-neutral
  policy terminology, matching the storage traits and DTOs used by application
  workers instead of exposing database implementation language.
- **Breaking (Rust API support policy):** the root `hubuum` library and crates
  not explicitly classified as experimental public remain internal and
  non-publishable. Their Rust `pub` items are workspace construction details
  rather than supported third-party embedding APIs. Rust application clients
  must use `hubuum-client-rust` over the versioned HTTP/OpenAPI contract. The
  server, admin, and OpenAPI binaries call narrow internal library entrypoints,
  and the library owns API/worker/all runtime composition.

### Fixed

- Single-host rolling updates now require Caddy to report the API standby
  itself eligible before draining the primary for migrations. Unrelated web
  failure marks no longer block frontend recovery, custom API ports are
  respected, and expected replicas are checked after each rollout phase.
- `hubuum-admin --migrate` once again exits with the documented database error
  code `3` when it cannot connect or apply a migration.
- Structured search now accepts its documented dotted JSON paths, rejects
  unknown properties on every expression node, and never emits a wrapped
  cursor too large to reuse in the same compact request.
- External-policy structured class and object searches now require parent
  collection visibility in addition to the resource-specific read permission,
  matching SQL-backed search behavior. Related-object traversal applies the
  same conjunctive visibility rule to every object it examines.

### Security

- Production container builds now upgrade packages from the pinned Alpine 3.24
  repositories before installing runtime dependencies. This incorporates
  OpenSSL 3.5.8-r0, which fixes CVE-2026-14456 in the 3.24.1 base image.
- Mitigated RUSTSEC-2026-0258 by disabling Actix's optional HTTP/2 feature, so
  vulnerable `h2` 0.3 code is not compiled. HTTP/1.1, TLS, compression,
  cookies, and WebSockets remain enabled. Deployments requiring HTTP/2 must
  terminate it at a reverse proxy until Actix supports the fixed `h2` 0.4
  series; the owned advisory exception exists only because Cargo records the
  disabled optional package in `Cargo.lock`.
- Treetop authorization failures now redact transport details, response bodies,
  URL credentials, and failed batch-item diagnostics from public errors. A
  pinned, hermetic real-service conformance gate now exercises these failure
  paths and the complete shared authorization corpus before releases.

## [0.0.9] - 2026-08-07

### Added

- Principal settings PATCH endpoints now accept bounded RFC 6902 JSON Patch via
  `application/json-patch+json`, including atomic `test` with numeric-value
  equality, precise array updates, literal JSON `null`, and rollback-safe `add`,
  `remove`, `replace`, `move`, and `copy` operations. Existing `application/json`
  JSON Merge Patch behavior is unchanged, with `application/merge-patch+json`
  also accepted as an alias.
- OpenAPI validation now blocks pull requests, `main`, and tagged releases on
  generated-document drift or unaccepted compatibility breaks from the latest
  stable release. CI publishes the generated document, exact drift diff,
  baseline tag and digest, structured compatibility data, and a grouped
  Markdown report for review.
- `HUBUUM_TREETOP_CA_CERT` now loads PEM CA certificate bundles from regular
  files up to 4 MiB into the Treetop client's trust store, enabling private PKI
  without disabling TLS certificate validation.
- Token managers can inspect retained expired and revoked credentials through
  lifecycle-filtered lists and point lookups, and can renew an active or expired
  token into a fresh secret with the same descriptive metadata and exact scope.
  Token audit snapshots now retain that hash-free scope and link renewals to
  their source token.
- Token retention now writes a system-authored `token.purged` audit event with
  the exact final hash-free token and scope snapshot before deleting each token,
  including legacy rows whose earlier events predate complete scope snapshots.
- Release CI now certifies the immediately previous stable image by immutable
  digest through migration, a live mixed-version API interval, application
  rollback, and candidate restoration. Reports include migration timing and API
  availability measurements while the fixed earliest-release test remains.

### Changed

- **Breaking (Rust API):** `hubuum_events_core::Action` now includes `Purged`.
  Downstream exhaustive matches must handle the new variant. Token purge events
  use this action and identify their retention basis in event metadata.
- **Breaking (Rust API):** `PrincipalTokenMetadata` now includes the
  server-derived `active` and `expired` lifecycle fields. Downstream struct
  literals must initialize both fields; token-management clients should prefer
  them over reproducing expiry rules locally.
- Token retention now starts at the earlier of revocation and effective expiry,
  so explicitly revoked long-lived credentials are purged after the configured
  retention window instead of remaining until their original expiry.
- Added database-owned positive 64-bit revisions to authoritative resources,
  aggregate permission, membership, principal, and token state, temporal
  history, and revision-aware audit events. Revision filtering and sorting are
  available through the shared list-query contract.
- Added strong opaque ETags to canonical entity reads and mutation responses,
  with bounded `If-Match` parsing and lock-protected conditional updates and
  deletes. Stale validators return `412 Precondition Failed` with the stable
  `stale_resource` reason.
- Import v2 collection, class, and object items support `create_only`,
  unconditional `overwrite`, and numeric `if_revision` write conditions that
  are rechecked by queued workers under row locks.
- Revision indexes are built concurrently in a separate non-transactional
  migration so an adjacent-release migration does not take blocking index-build
  locks on live tables.

- **Breaking (HTTP API):** entity JSON now contains `revision`; principal
  settings return `{revision, settings}`, SQL permission reads return
  `{collection_id, revision, permissions}`, and group member lists return
  membership entities with an optional nested principal. Clients must update
  deserializers for these response shapes.
- **Breaking (HTTP API):** class point routes return the class entity by
  default. Use `include=collection` for the expanded, untagged representation.
  Raw object points are tagged; `include=computed` remains expanded and
  untagged.
- **Breaking (HTTP API):** canonical tagged group points omit directory-sync
  timestamps, and canonical tagged token points omit `last_used_at`, because
  those operational fields do not advance resource revisions. The fields
  remain available in untagged group and token lists.
- **Breaking (HTTP API):** canonical tagged user and service-account points use
  stable `identity_scope_id` values and omit independently mutable provider and
  synchronization metadata. Tagged group-membership points omit the expanded
  principal, and SQL permission-set entries expose permission rows with stable
  `group_id` values instead of expanded groups. Rich metadata remains available
  from the corresponding untagged list responses.
- Actor-expanded historical snapshots and shared computed-field mutation
  responses are intentionally untagged because their composite fields do not
  share one revision owner. Fetch the canonical point resource before a later
  conditional mutation.
- **Breaking (computed fields):** mutation bodies and delete queries no longer
  accept `expected_revision`. Obtain the opaque ETag from a computed-field
  point route and send it in `If-Match` instead.
- **Breaking (backup/restore):** full backups are version 4 and restore rejects
  version 3. Version 4 preserves authoritative, authorization-set, event, and
  temporal revisions. Operators must create a new backup before restore and
  quiesce backup, restore, and import operations during the certified adjacent
  API overlap.
- **Breaking (imports):** imports are version 2 and version 1 is rejected.
  Producers must emit the v2 version number and may attach per-item write
  conditions where supported.

- **Breaking (Rust API):** permission-controller group parameters and
  permission-backend collection and group parameters now use validated
  `CollectionID` and `GroupID` values instead of raw integers. Downstream
  callers and backend implementations must construct the newtypes at their
  input boundaries and update their method signatures.
- **Breaking (HTTP API):** token mint requests now reject expirations that are
  not in the future or exceed the new `HUBUUM_MAX_TOKEN_LIFETIME_HOURS` policy
  (default 8760 hours). The client-safe configuration endpoint exposes the
  effective maximum alongside the default lifetime. Before upgrading, clients
  that request longer expirations must shorten them, or operators must raise
  the new limit; no database migration is required.
- The public `CursorPaginated` trait no longer requires row types to implement
  `Clone`; pagination borrows or moves rows and accepts non-clone domain types.
- External identity refresh removes stale group memberships with one set-based
  database write instead of issuing one delete per stale membership.
- **Breaking (Rust API):** Encapsulated event-sink delivery and webhook settings
  fields. Workspace-crate consumers must use `SinkDelivery` accessors and the
  validating `WebhookSinkSettings` constructor and configuration methods.
- **Breaking (Rust API):** `PermissionsList` is now a permission-specific,
  non-generic domain type that canonicalizes duplicate values. Rust callers
  should replace `PermissionsList<Permissions>` with `PermissionsList`.
- **Breaking (Rust API):** event delivery, fan-out, and retention worker
  settings and low-level claim helpers are now crate-private, validated event
  subsystem APIs instead of public database-layer field bags. Downstream
  callers must migrate to the validated APIs and stop invoking the private
  claim helpers. Operators must correct zero, inconsistent, or unrepresentable
  worker-duration values before upgrading; those values now fail startup.
- **Breaking (Rust API):** task-worker settings now use a validating builder,
  and low-level task claim and lease-renewal helpers are crate-private.
  Downstream callers must migrate to the builder and stop invoking the private
  helpers. Operators must correct zero, inconsistent, or unrepresentable
  worker-duration values before upgrading; those values now fail startup.
- **Breaking (Rust API):** `UpdateUser::save`,
  `UpdateUser::save_without_events`, `UpdateGroup::save`, and
  `UpdateGroup::save_without_events` now accept validated `UserID` or
  `GroupID` values instead of raw `i32` identifiers. Library callers must
  construct the matching ID newtype before invoking these domain update
  methods.
- **Breaking Rust API:** `CanUpdate` and its adapter now declare an associated
  `Identifier` type. Built-in collection, class, object, export-template, and
  service-account updates require their validated ID newtypes instead of raw
  `i32` values. Downstream update adapters must declare the associated type,
  and callers must construct the matching ID before invoking `update` or
  `update_without_events`.
- **Breaking (Rust API):** restore confirmation and status functions now
  accept a validated `RestoreJobID` instead of a raw `i64`. Downstream callers
  must construct `RestoreJobID` at their input boundary. Versioned restore
  paths reject non-positive stage IDs at the request boundary.
- **Breaking (Rust API):** `NewCollectionWithAssignee::group_id` and
  `NewServiceAccount::owner_group_id` now use the validated `GroupID` newtype.
  Library callers must construct `GroupID` values for those fields. Collection
  and service-account creation reject non-positive group IDs at the request
  boundary.
- **Breaking (Rust API):** replaced the partial `FilterField::table_field`
  helper, which panicked for non-JSON fields, with the total
  `FilterField::json_column` mapping. Callers must handle its optional result.
- **Breaking (Rust API):** raw dynamic SQL components, bind values, and JSON SQL
  generation helpers are now crate-private. External query integrations should
  use the validated `JsonPredicateExt::as_json_predicate` API instead.
- External permission-backed list filtering now bounds in-process
  authorization working sets and avoids retaining authorized rows outside the
  requested page, reducing peak memory use for large candidate sets.
- Outbound HTTP client construction no longer holds the process-wide client
  cache lock, allowing unrelated first-time integration destinations to
  initialize concurrently.

### Security

- Stable release archives now include CycloneDX SBOMs, signed authoritative
  checksums, and SLSA provenance. Published container platforms include Rust
  and Alpine SBOM data, signed provenance, keyless manifest signatures, and
  blocking scans for fixed HIGH or CRITICAL vulnerabilities. CI also enforces
  Rust advisory, license, immutable-input, and time-bounded exception policies.
- **Breaking (Rust API):** persisted task, event, import-result, and
  export-output rows no longer implement broad Serde or `Debug` traits that
  could expose raw stored content. `TaskRecord` retains redacted debug output
  that hides request, idempotency, token-scope, and worker-lease material.
  Library callers must use the corresponding task response types for public
  payloads.
- **Breaking:** TLS certificate chains, private keys, and PostgreSQL root CA
  bundles must now be regular files and are read with explicit 4 MiB
  certificate and 1 MiB key limits; malformed rustls certificate entries are
  rejected instead of skipped. Before upgrading, replace non-regular TLS files,
  reduce oversized PEM material, and correct malformed certificate entries.
- **Breaking (HTTP API):** Login identity scopes and names are now limited to
  255 characters, and login passwords to 4096 characters. Clients must keep
  those fields within the new limits before upgrading. Oversized requests are
  rejected before rate-limit state or password workers are used, bounding
  unauthenticated limiter-key memory and password-processing work.
- **Breaking (HTTP API):** Common resource queries now reject more than 128
  parameters, 64 filters, or 8 distinct sort fields before building database
  queries. Duplicate sort fields and ambiguous repeated history `at` parameters
  are also rejected. Clients must keep queries within those limits and send one
  value for each sort field and history `at` parameter before upgrading. This
  bounds query-parser allocation and quadratic cursor-predicate growth.
- **Breaking (Unix deployments):** event retention archives now restrict
  existing files to owner-only permissions before appending and reject archive
  paths whose final component is a symbolic link or another non-regular file.
  Operators relying on group-readable archives must move that access behind an
  owner-controlled collector; no database migration is required.
- **Breaking (configuration):** auth provider configuration loading now accepts
  only regular UTF-8 files up to 1 MiB and reports TOML error locations without
  echoing credential-bearing source lines. Deployments must replace larger or
  non-regular sources with a bounded regular file; no database migration is
  required.
- **Breaking:** External identity refresh policy now rejects unrepresentable
  durations and stale windows shorter than the refresh TTL. Before upgrading,
  raise `max_stale_seconds` or lower `refresh_ttl_seconds` wherever the stale
  window is shorter. Future-dated provider sync timestamps also fail closed
  instead of extending cached authorization state.
- **Breaking (HTTP and Rust API):** Event-delivery API responses no longer
  expose the internal `claim_token` worker lease capability. API clients must
  stop deserializing or depending on this field. The persistence-only
  `EventDelivery` model no longer implements Serde or OpenAPI schema traits,
  and its claim token is crate-private.
- **Breaking:** LDAP provider URLs now reject embedded user information. Move
  service credentials into `bind_dn` and `bind_password`; configuration debug
  output now shows only the LDAP URL scheme, host, and port.
- Local password changes and administrative password resets now atomically
  revoke all active bearer tokens for the affected user.
- Redacted embedded URL credentials and common secret-header spellings from
  event sink configuration and subscription routing responses and audit
  snapshots.
- **Breaking (Rust API):** `OutboundHttpError::ClientBuild`,
  `OutboundHttpError::ResponseRead`, and `OutboundHttpError::Request` no longer
  carry low-level error strings, keeping endpoint details out of integration
  diagnostics and persisted event-delivery failures. Downstream matches and
  constructors must remove the former string payloads. Credential-resolved
  AMQP, email, and Valkey transport failures are likewise reported without
  transport-library detail. The underlying failures remain available to
  administrators in contextual server logs.
- Restore-status capability checks no longer disclose whether a restore stage
  ID exists when the supplied capability is invalid. Server logs distinguish
  missing stages from capability mismatches without recording the capability.
- Response debug logs no longer include custom HTTP header values, preventing
  pagination cursors and future secret-bearing headers from leaking into logs.
- Debug formatting now redacts authentication credentials, including raw
  logout bearer tokens and stored token digests, along with task request and
  lease data, worker claim tokens, audit-event payloads, outbound HTTP headers,
  URLs and response previews, remote-target configuration and results,
  event-sink configuration and routing, full backup contents, restore
  capabilities and errors, login-limiter connection URLs, and
  credential-bearing connection cache keys.
- Failed restore status responses now retain only public-safe error messages;
  detailed database, connection, hashing, and internal failures remain in
  server logs with the restore job identifier instead of being persisted for
  capability-authenticated clients.
- **Breaking (OpenAPI):** removed the internal `PrincipalToken` storage schema,
  which contains the persisted bearer-token HMAC, from OpenAPI and made the
  storage model non-serializable. Consumers that referenced that unbound schema
  should use the hash-free `PrincipalTokenMetadata` schema returned by token
  listing endpoints.

### Fixed

- Tagged release validation and every downstream publication job now check
  their direct prerequisites explicitly, so skipped non-release jobs do not
  suppress binaries, SBOMs, signed checksums, provenance attestations, or
  multi-architecture container publication. GitHub Release publication waits
  for the successfully attested multi-architecture manifest, and generated
  CycloneDX release SBOMs include the required RFC 4122 document serial. Release
  attestors can also persist GitHub artifact-metadata storage records.
- Conditional collection, class, object, and membership mutations now return
  `412 Precondition Failed` when their selected target vanishes, changes before
  delete validation, or produces a membership-source no-op.
- Import v2 now matches shared computed fields with their null owner, reports
  vanished `if_revision` execution targets as `stale_revision`, and exposes
  observed shared-field revisions during dry runs. Permission-scoped group
  lists now honor the documented `revision` filter.
- In-memory cursor pagination now computes every row's sort values before
  ordering and extracts each value once, so failures cannot silently leave rows
  unordered and fallible work is not repeated inside the sort comparator.
- Export, backup, and staged-restore retention horizons now reject durations or
  expiry timestamps outside the supported range instead of panicking during
  startup or artifact creation.
- Concurrent first deliveries to the same AMQP, email, or Valkey endpoint now
  share one connection initializer instead of opening duplicate connections
  and discarding all but one.
- Event-sink connection caches now retain at most 64 recently used endpoint
  configurations, bounding stale connections and credential-resolved URI keys
  after sink configuration or secret rotation.

## [0.0.8] - 2026-08-01

### Fixed

- Resource-scoped administrator tokens now list in-scope collections, classes,
  objects, and relations without requiring duplicate collection permission
  grants.

## [0.0.7] - 2026-07-31

### Added

- Authorized imports can preserve `created_at` and `updated_at` for collections,
  classes, objects, class relations, and object relations without exposing
  timestamp mutation through standard resource endpoints. Unchanged import
  overwrites do not create redundant history revisions.
- Added optional per-class-side object relation limits, allowing class
  relations to enforce one-to-one, one-to-many, or bounded object
  cardinalities.

### Changed

- Migrated deterministic benchmarks from IAI-Callgrind to Gungraun and updated
  the reusable benchmark workflow to its v2.3 migration bridge.

## [0.0.6] - 2026-07-29

### Added

- Database acquisition, failure, operation-duration, and operation-error metrics
  now include a bounded `caller` label for readiness, maintenance, task, event,
  retention, restore-coordinator, lease, and metrics-refresh work.
- Queued task transactions now wake task workers across processes with
  transactional PostgreSQL notifications.
- Added build, runtime-role, and process-start metrics so every scrape target
  can be identified and counter resets can be correlated with restarts.
- Linux, macOS, and Windows scrape targets now expose standard Prometheus
  process metrics for CPU, resident and virtual memory, file descriptors or
  handles, and process start time, with process refresh health included in the
  existing scrape-refresh diagnostics.
- Worker-only processes now expose their own metrics-only HTTP listener at the
  configured bind address, port, and path, allowing Prometheus to scrape task
  and event workers directly.
- Added scrape-refresh duration and freshness metrics, route-labelled in-flight
  requests, and per-task-kind oldest queued and active ages.
- Added database-wide last-terminal task timestamps by kind and status so
  retained task outcome counts can be distinguished from recent failures.
- Export metrics now expose aggregate phase outcomes and a per-template total
  duration histogram. A resettable database snapshot maps template IDs to
  current names, while export task details persist total, query, hydration, and
  render timings.

### Changed

- **Breaking (metrics):** database metric series now include the `caller`
  label. Update recording rules or exact label-set matches that assume the old
  unlabeled acquisition series.
- Duration histograms now use workload-specific fractional-second buckets for
  useful HTTP, database, remote-call, and background-task percentiles instead
  of OpenTelemetry's unit-agnostic defaults.
- Task, event fan-out, and event delivery safety polling now default to five
  seconds. Transactional notifications preserve prompt normal wakeups, and
  delivery workers still wake at scheduled retry deadlines below that interval.
- Single-host `/metrics` now targets the worker-enabled primary deterministically,
  and `/metrics/standby` exposes the HTTP-only standby. Prefixed routing exposes
  the equivalent `/hubuum-api/metrics` and `/hubuum-api/metrics/standby` paths.
- **Breaking (Prometheus metric contract):** configuration and cleanup metrics
  now use dimensionally typed names, event wakeups are a counter, and the HTTP
  in-flight, task-age, export-phase, and import-phase families have
  new bounded labels. Dashboard and alert owners must migrate from
  `hubuum_task_worker_config`, `hubuum_event_worker_config`,
  `hubuum_event_worker_wakeups`, and `hubuum_export_output_cleanup_*` to the
  replacement families documented in `docs/metrics.md`, and update queries for
  the changed label sets before deploying this version.

### Fixed

- Single-host updates now refresh generated Compose and Caddy configuration
  before rolling application containers, while preserving existing `.env`
  values and adding only newly introduced defaults.
- Shared-host installations using direct routing now proxy `/metrics` to the
  backend instead of letting the request fall through to the frontend.
- Reduced idle database pool checkouts by combining maintenance and claim
  queries on one transaction, combining readiness queries on one checkout,
  collapsing task-kind claims to one query, coalescing restore-coordinator
  heartbeats, and preventing metrics scrapes from running request-maintenance
  checks.
- Direct shared-host routing now uses one health-checked public backend proxy
  instead of creating an independent active checker for every backend path
  group.
- API-only processes now report zero effective event workers instead of the
  worker count configured for worker-enabled roles.
- Restore coordinators now sample guarded local activity only after observing
  the draining generation, preventing stale idle heartbeats from crossing the
  restore drain barrier.
- Worker notification listeners now use dedicated connections so task-only or
  event-only workers with a one-connection execution pool can still claim work.
- Database-backed template identity no longer retains deleted or renamed
  templates in a process, and import and export phase timings record error
  outcomes.
- Process descriptor-pressure metrics now use the live macOS soft limit and
  report the incomparable Windows handle limit as unavailable. Principal
  cleanup cancellations now persist their terminal timestamps.

## [0.0.5] - 2026-07-26

### Added

- Expired bearer-token rows are now purged automatically after a configurable
  post-expiry retention period. Cleanup is coordinated across replicas and uses
  bounded, non-blocking batches.
- The public client configuration now exposes the default token lifetime at
  `authentication.default_token_lifetime_hours`.

### Changed

- **Breaking (Rust API):** `ExternalIdentityProvider::refresh_user` now accepts
  an `ExternalUserRefreshRequest` containing validated current-username and
  expected-subject values. Provider implementations must locate the user by
  username and reject a result whose subject does not match.
- Newly issued tokens now materialize an explicit expiry when the request omits
  one, so later configuration changes cannot alter their lifetime. Login and
  token-mint responses now return that authoritative `expires_at` alongside the
  raw token.
- Token-retention purge batch sizes below 10 are now rejected so both explicit
  and legacy expiry streams make progress in every cleanup transaction.

### Fixed

- Restored permission-aware import and export submission for ordinary users and
  scoped tokens. Workers now enforce the submitting token's persisted
  permission and resource boundary against live grants; stored-template exports
  require `ReadTemplate`, and identity, template, and integration imports remain
  restricted to unscoped administrators.
- LDAP identity refresh now reuses the configured username lookup and verifies
  the returned stable subject, avoiding directory-wide subject searches that
  can exceed provider administrative limits. Provider errors are also logged
  when cached memberships have exceeded the maximum stale window.

## [0.0.4] - 2026-07-25

### Added

- Token-list responses now include each visible token's exact permission and
  resource scope dimensions in a shared `scope` object. A `null` scope
  identifies an unscoped token.
- Added durable task provenance across audit events, task lifecycle history,
  temporal resource history, event subscriptions, and all event sinks. Worker
  and system actions now retain the root task initiator and task ID, API and
  delivery responses batch-resolve actor and initiator names, legacy task
  events use their queued event as a bounded fallback, and full backups and
  event archives retain the additive nullable provenance fields.
- Service-account and human bearer tokens can now be narrowed to specific
  collections, classes, and objects in addition to permission types. Resource
  scopes compose hierarchically, filter list totals and relation endpoints, are
  preserved for asynchronous remote calls, and always intersect with live group
  grants; naming an ungranted resource never grants access.
- Extended permission-aware object aggregation with up to four ordered
  `sum`, `average`, `min`, or `max` measures over nested JSON and numeric
  computed fields, optional global aggregation without `group_by`, explicit
  contributing/skipped value counts, and backend-consistent bounded merging.

### Changed

- **Breaking (HTTP and Rust API):** Token-mint and token-metadata payloads now
  use a singular `scope` object with optional `permissions` and `resources`
  fields. Token-mint clients must replace top-level `scopes` and
  `resource_scopes` with `scope.permissions` and `scope.resources`; legacy flat
  fields are rejected with `400` to prevent accidentally minting an unscoped
  token. Token metadata consumers must replace the flat `scopes` and
  `resource_scopes` fields with `scope`, and must replace the redundant
  `scoped` boolean with a null check on `scope`. Rust callers use
  `TokenScopeDetails::permissions()` or `TokenScopeDetails::resources()`.
- **Breaking (Rust API):** Token metadata identifiers now use `TokenID` and
  `PrincipalID`; call `.id()` where a raw integer is required.
  `TokenScope::resource_scopes()` is renamed to `TokenScope::resources()`.
  The long-positional `create_principal_token`,
  `create_principal_token_with_scope`, and corresponding `_db` helpers are
  removed in favor of `PrincipalTokenCreateRequest`, and token revocation now
  requires typed `TokenID` and `PrincipalID` arguments. Construct a request with
  `PrincipalTokenCreateRequest::new(principal_id)`, set optional values through
  its builder methods, and finish with `.create(&backend, context).await?`.
- **Breaking (Rust API):** `PrincipalTokenMetadata` no longer implements
  `From<PrincipalToken>` because exact scope metadata requires a database
  lookup. Downstream callers must replace `PrincipalTokenMetadata::from(token)`
  or `token.into()` with
  `PrincipalTokenMetadata::load_for_tokens(&backend, &[token]).await?`.
- **Breaking:** Before applying the task-provenance migration, stop
  old-version worker replicas and allow their bounded graceful shutdown to
  finish or fail active tasks. Old API replicas may stay online: legacy
  actor-only writes retain direct-user attribution, and task inserts derive the
  durable initiator from `submitted_by`. The single-host updater drains its
  all-role primary automatically when the API-only standby is available.
- **Breaking (Rust API):** `DatabaseUrlComponents` now parses through `FromStr`,
  exposes a typed `DatabaseVendor`, and keeps its representation private.
  Downstream Rust callers must replace `DatabaseUrlComponents::new(url)` with
  `url.parse::<DatabaseUrlComponents>()` and read components through the new
  accessor methods.
- **Breaking (Rust API):** Pagination limit helpers now use the validated
  `PageLimits` value object instead of `(usize, usize)` tuples. Downstream Rust
  callers must use `default_limit()`, `maximum_limit()`, `resolve()`, and
  `clamp()`, and pass `PageLimits` to the config-free unified-search parser.
- **Breaking:** Export scope `class_id` and `object_id` values must now be
  positive integers. Clients sending zero or negative export scope IDs must
  replace them with valid resource IDs.
- **Breaking (Rust API):** `ExportScope::validate` now returns a
  `ValidatedExportScope`, and the raw `class_id_required` and
  `object_id_required` helpers have been removed. Integrations should validate
  once and retain the returned typed scope during execution.
- JSON filters and object-aggregate dimensions now share one typed JSON-path
  parser. Empty segments, whitespace, and characters outside ASCII letters,
  digits, `_`, and `$` are rejected consistently before SQL generation.

### Fixed

- OpenSSL TLS startup now rejects a certificate and private key that do not
  match instead of binding a server that cannot complete TLS handshakes.
- Event-retention file archives are now durably synchronized before the
  database transaction deletes the archived events.
- Group deletion now checks service-account ownership while holding the group
  row lock, so concurrent account creation returns a stable `409 Conflict`;
  conflict diagnostics also cap the number of account names they include.
- Unix admin CLI backups now synchronize the destination directory after
  atomically replacing the output file.
- Single-host rolling updates now wait for Caddy's passive upstream failure
  marks to clear between replica replacements, preserving continuous routing
  without reprovisioning an unchanged proxy configuration.
- Single-host rolling updates no longer force Caddy to reprovision an unchanged
  configuration after every replica replacement, avoiding transient public
  request failures while still applying changed Caddyfiles.
- Event-retention workers now coordinate one transaction-scoped batch across
  replicas, keep selected event rows locked through archival and deletion, and
  limit terminal-delivery cleanup to the configured batch size. A partial
  retention index is added for old `succeeded` and `dead` deliveries.
- Unified search now uses the shared form-query decoder, so `+` and percent
  escapes are interpreted consistently with other list and search endpoints.

### Security

- **Breaking:** History endpoints now reauthorize stored versions against their
  historical collection, name, and class attributes, and deleted-history admin
  checks use the configured permission backend. History lists omit versions the
  caller cannot read, with pagination totals and cursors based only on visible
  versions; as-of reads authorize the selected version. Deleted-resource
  history continues to require an unscoped configured-backend administrator
  token. Before upgrading, audit history consumers for partial result sets and
  grant access to required historical collections; configure deleted-history
  principals as unscoped administrators in the active permission backend.
- **Breaking:** Remote target header templates and API-key authentication now
  reject HTTP routing, framing, connection-specific, and proxy-authentication
  fields. Existing targets using these transport-controlled headers must remove
  them and let Hubuum's HTTP client derive them from the target URL and body.
- **Breaking:** Async task submission endpoints now require `Idempotency-Key`
  values to contain between 1 and 255 bytes. Clients using empty or longer keys
  must replace them with bounded identifiers. Oversized client-controlled keys
  are rejected before they can fail in PostgreSQL's unique task index.
- Integer list and range filters are limited to 1,024 unique expanded values,
  and oversized ranges fail during bounded parsing instead of allocating an
  attacker-controlled number of integers.

## [0.0.3] - 2026-07-21

### Added

- Added permission-aware aggregated object queries at
  `GET /api/v1/classes/{class_id}/object-aggregates` and its numeric-safe
  `/api/v1/classes/by-name/{class_name}/object-aggregates` alias, with one to
  three scalar, nested JSON, shared computed, or owned personal computed
  dimensions, typed shared and owned personal computed source filters,
  deterministic cursor pagination, explicit
  null/missing/unavailable states, aggregate-cardinality totals, byte-bounded
  source snapshots and external aggregation, and replay-safe cursor transport
  budgets.
- Added explicit, numeric-safe `by-name` aliases for current class and object
  reads, updates, deletes, class-scoped object listing and creation,
  permissions, related-resource views, and object-data patching. Name-addressed
  writes recheck the resolved ID and original natural key under their row lock
  so concurrent renames fail instead of redirecting the operation.
- Added ID- and natural-key-addressed atomic RFC 6902 JSON Patch
  endpoints for raw object data, with row-locked concurrent composition,
  conditional `test` operations, class schema validation, transactional
  computed materialization and audit events, and bounded patch operation and
  pointer depth, result size, result nesting, PostgreSQL JSONB representability,
  and cumulative application work.
- Added unauthenticated `GET /api/v1/config` client capability discovery with
  the effective default and maximum pagination limits, including values
  overridden by server configuration.
- Added database-backed filtering and cursor sorting for shared and personal
  computed object fields, including public/private query aliases, typed filter
  operators, JSON containment, null-safe ordering,
  hash-verified stale shared-cache fallback, owner-only scope-consistent
  personal evaluation, full-list-visibility-safe definition resolution,
  policy-authorized ID pushdown, two-key computed-filter and sort bounds,
  depth-bounded and backend-consistent PostgreSQL-compatible 64 KiB cursor
  validation, read-only stale-cache fallback, and at-most-one-row raw cursor
  enrichment independent of page size.

### Changed

- Class-scoped object creation now infers `hubuum_class_id` and `collection_id`
  from the path. Existing clients may still send either field, but conflicting
  values are rejected.
- **Breaking:** LDAP `group_filters` now match group names produced by
  `group_rules` instead of raw LDAP attribute values. Replace filters containing
  raw directory structure, such as distinguished-name components, with patterns
  matching the configured `name` template.
- Successful `/healthz` and `/readyz` request-completion logs now use `DEBUG`
  severity, while failed probes retain their status-derived severity.
- Pagination now clamps positive client limits above the configured maximum
  instead of returning `400 Bad Request`, and paginated responses expose the
  effective value in `X-Page-Limit`.

### Fixed

- Fixed single-host installs and updates with older `podman-compose` providers:
  service discovery no longer passes unsupported names to `compose ps`,
  migrations do not consume piped installer input, and Caddy no longer holds
  hard Podman dependencies that block rolling replica replacement. Existing
  Caddy containers with legacy dependency metadata are recreated once. Routine
  external-provider notices and successful Caddy reload logs are suppressed,
  while reload failures retain their diagnostic output.
- Fixed an unbound `BASH_SOURCE` warning when running the installer through
  `curl | bash`.
- Generated Caddyfiles now use canonical formatting, no longer emit a
  formatting warning during reload, and use valid prefixed-route redirect
  syntax.

## [0.0.2] - 2026-07-17

### Added

- Added class-bound shared and human-owned personal computed object fields with
  a typed deterministic operation catalog, preview and management APIs,
  opt-in object enrichment, transactional shared materialization, stale-read
  fallback and repair, and bounded task-backed rebuilds.
- Added a pluggable permission backend. Local SQL authorization remains the
  default and is available in every build, while opt-in Treetop support makes
  Cedar policies authoritative across point checks, list and search visibility,
  tasks, relations, templates, and reverse permission queries.
- Added consistent, versioned full-system logical backups with durable history
  by default, expiring task outputs, and an administrator CLI path.
- Added staged full restore through the API and admin CLI with document digest
  verification, a hashed recovery capability, an exact destructive
  confirmation phrase, coordinated maintenance mode, and transactional
  rollback on failure. Successful restores leave exactly the restored
  application data plus one `restore.succeeded` provenance event containing the
  backup digest and initiating administrator snapshot. Extended imports can
  merge identity and integration data for administrators and seed deterministic
  benchmark datasets.
- Added a Prometheus-compatible runtime metrics endpoint, enabled by default at
  `/metrics`, with low-cardinality metrics for HTTP traffic, database activity,
  background tasks, imports, exports, remote calls, authentication, event
  processing, and inventory.
- Added the admin-only `GET /api/v1/admin/config` endpoint for inspecting a
  deny-by-default, redacted view of the effective runtime configuration.
- Added first-class distributed deployment support with `all`, `api`, and
  `worker` runtime roles, explicit one-shot migration ownership, supervised
  background workers, and a deployment guide for scaling API and worker
  replicas independently.
- Added zero-HTTP-downtime single-host application updates with primary and
  standby API/frontend containers, readiness-aware Caddy load balancing,
  one-shot migrations, shared Valkey login throttling, and ordered rolling
  replacement. PostgreSQL, Valkey, and Caddy now remain running during ordinary
  backend and frontend updates. The distributed deployment guide now also
  defines the Kubernetes and Helm rollout contract for HTTP availability.
- Added durable PostgreSQL task leases with heartbeats, stale-worker fencing,
  terminal recovery without unsafe task replay, and lease recovery metrics.
- Added an optional Valkey/Redis login-rate-limit backend for sharing login
  attempts and lockouts across API replicas while retaining local enforcement
  during shared-backend outages.
- Added `include_total=false` to cursor-paginated API requests so
  latency-sensitive clients can skip the exact count query and omit the
  `X-Total-Count` response header.

### Changed

- **Breaking:** Existing single-host installations must rerun
  `install-single-host.sh` once to generate the redundant API/frontend topology
  before using `update-single-host.sh`; the updater now fails safely when those
  rolling-update services are absent. Ordinary application updates use the
  standby-first rollout helper, while explicit `systemctl restart` continues to
  stop and start the whole stack.
- Active task admission now uses a partial per-submitter and per-kind index so
  capacity checks remain bounded by queued, validating, and running work rather
  than scanning a submitter's completed task history.
- **Breaking:** Class JSON Schemas are now validated as schema documents before
  storage. Schemas used for object validation reject external HTTP, file,
  dynamic, or recursive references; inline those definitions and reference them
  with local `#...` fragments before enabling validation. Compiled local schemas
  are cached for object validation.
- Related-collection audit visibility now uses an indexed relational projection
  instead of generating JSON predicates for every collection visible to the
  caller.
- **Breaking:** Import and export submission now requires an unscoped runtime
  administrator. Non-admin and scoped tokens now receive `403 Forbidden`.
  Automation should use dedicated service accounts in the configured admin
  group with unscoped tokens; service accounts remain excluded from human/IAM
  administration. Workers recheck runtime-admin authority before execution, so
  queued tasks fail closed if that authority is revoked.
- **Breaking:** Backup documents are now version 3 and always represent a
  full-system disaster-recovery snapshot. Collection-scoped backup and embedded
  import representations were removed; computed-field definitions are included
  while their rebuildable state and materialization cache are excluded. Use
  export/import for selective or merge-oriented transfers, and create new
  version 3 backups before relying on the logical restore workflow. Backup
  creation and artifact access, plus restore staging and confirmation, now
  require an unscoped administrator token; history is included unless
  explicitly omitted.
- Expired export and backup artifacts now share one cleanup schedule and metric
  family. The existing export-prefixed environment variable and metric names
  are retained for compatibility.
- **Breaking:** Operational logs from the server and admin CLI are now
  newline-delimited JSON only. Update log collectors and parsers that expect the
  previous text format. Records now include request and correlation IDs,
  status-aware request completion, authenticated principal context, committed
  mutations, authorization decisions, and structured startup information.
- PostgreSQL access now uses an asynchronous connection pool with bounded
  acquisition waits. The admin database metadata endpoint exposes pool capacity,
  wait, timeout, and connection-lifecycle statistics.
- **Breaking:** The default global PostgreSQL statement timeout is now 30
  seconds. Set `HUBUUM_DB_STATEMENT_TIMEOUT_MS=0` to retain an unlimited timeout,
  or configure a deployment-appropriate bound.
- **Breaking:** Active imports are limited to 100 per user by default and unified
  search queries are limited to 256 characters. Adjust
  `HUBUUM_IMPORT_MAX_ACTIVE_TASKS_PER_USER` where needed and keep client search
  input within the new bound.
- **Breaking:** Published containers now use one unprivileged Alpine-based image
  with both TLS backends, embedded migrations, and a built-in health check. Move
  deployments using a `-rustls-only` tag to the default or `-full` tag.
- Linux, macOS, and Windows release archives are now self-contained with bundled
  PostgreSQL and TLS dependencies. The admin CLI can run embedded migrations and
  database readiness checks without external PostgreSQL or Diesel tools.
- **Breaking:** Local Docker Compose services now require an untracked `.env`
  file containing `POSTGRES_PASSWORD`; create it before starting the stack.
  Published ports now bind to loopback, root filesystems are read-only, Linux
  capabilities are dropped, and `no-new-privileges` is enabled.
- Server shutdown now cancels and joins task, event, retention, and PostgreSQL
  notification workers before dropping the database pool. Interrupted active
  tasks are marked failed instead of remaining active.
- **Breaking:** Before applying the task-lease migration, stop old-version
  worker replicas or let their active tasks drain. Then run the one-shot
  migration before starting the new workers; mixed old and new task workers are
  unsupported during this upgrade.

### Fixed

- Password hashing and verification now run through a bounded blocking-work
  pool instead of blocking asynchronous API and task-worker runtimes.
- Object audit routes now reject class/object path mismatches, and all audit
  route identifiers validate through their domain ID types.
- Event fan-out now uses the transaction-aware PostgreSQL insert trigger as its
  single wakeup source, eliminating the duplicate notification on a mismatched
  channel.
- Background task workers now use the configured permission backend for
  execution-time authorization, including worker-only replicas, rather than
  falling back to local SQL permissions when Treetop is authoritative.
- In-memory login limiting now rejects new high-cardinality scopes at its key
  cap instead of evicting active failures or lockouts, preserving both the
  default limiter and the local Valkey-outage safety state. CI now executes the
  Valkey limiter contract against a real service.
- Distributed API and worker startup, the admin database-readiness command, and
  `/readyz` now require the latest application migration instead of checking
  database connectivity alone.
- Restore coordination now registers API-only replicas in the drain barrier and
  gives live confirmations an ownership grace period before interrupted-restore
  reconciliation. Backup completion is fenced by the active task lease so a
  stale worker cannot overwrite recovered task state or publish an artifact.
- Extended imports now enforce collection ownership for class-scoped templates
  and remote targets, validate composed templates against existing and
  same-import dependencies, and apply collision policy and restored timestamps
  to group memberships and their sources. Restore uploads are also described as
  `BackupDocument` objects in OpenAPI, and the backup migration can be rolled
  back after backup tasks have been created.
- Interrupted restores are reconciled after restart, full snapshots missing the
  local identity scope or root collection are rejected before draining, import
  dry runs validate extended references and collisions, and generic task
  responses include backup output metadata.
- Restore drain coordination now keeps instance heartbeats fresh, confirmation
  cannot rewrite confirmed or terminal jobs as expired, and merge imports
  preserve restored timestamps while rejecting ambiguous extended references
  and timestamps where `updated_at` predates `created_at`.
- Task workers now renew leases through a dedicated database pool and runtime
  thread, stop side-effecting work when renewal failures outlive the confirmed
  lease, keep renewing through failure finalization, and reconstruct
  recovered-task progress from durable import results or terminal single-item
  failure accounting. Lease timestamps are anchored to UTC independently of
  the PostgreSQL session timezone.
- Initialized replicas now skip generating and hashing an unused default
  administrator password during startup.
- Shared login limiting now honors administrative releases across replicas,
  preserves active reservations and lockouts when its key index is full, and
  reuses an asynchronously multiplexed Valkey connection instead of opening a
  connection for every limiter operation.
- Container migration and health-check behavior now honors `--runtime-role`
  command-line overrides as well as `HUBUUM_RUNTIME_ROLE`, and worker processes
  exit when their supervised background workers stop unexpectedly.
- Audited mutations that leave domain state unchanged are now treated as
  no-ops, avoiding misleading lifecycle events and `updated_at` changes. This
  includes entity updates, principal settings, collection moves, permission
  grants and revocations, service-account disable, and group membership
  transitions.

### Security

- Backup files created by the admin CLI are restricted to the owning user on
  Unix and Windows, failed and expired restore jobs erase their staged
  documents, successful restores remove all staging records, and
  imported templates, remote targets, event sinks, and subscriptions receive
  the same validation as API-created rows. Downloaded backups are served as
  attachments, and backup artifacts plus restore responses use
  `Cache-Control: no-store`.
- Backup creation, output retrieval, deferred backup execution, and extended
  identity imports now authorize through the configured permission backend.
- Backup and restore dynamic SQL accepts only closed internal identifier lists;
  backup JSON and restore values remain bound parameters. Full backup artifacts
  contain password hashes, while authentication tokens and environment-backed
  secret values are intentionally excluded.
- Hardened login handling against username enumeration and concurrent
  rate-limit bypasses, and stopped exposing internal database, hashing, and
  service details in public error responses.
- **Breaking:** Remote HTTP calls now enforce their configured timeout and do
  not follow redirects, preventing redirects from bypassing target validation.
  Configure the final validated destination URL directly instead of relying on
  redirects.

## [0.0.1] - 2026-07-11

### Added

- Initial release of Hubuum.
