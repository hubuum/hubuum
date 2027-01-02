# Lifecycle delivery plan

Implementation tracking for [#503](https://github.com/hubuum/hubuum/issues/503),
starting 2026-10-27. The issue remains the design authority. The three parent
epics record the original requirements. The review below identifies where
remaining evidence is tracked after a server milestone decision.

The [lifecycle audit contract proposal](lifecycle_audit_contract.md) tracks #550's
transition matrix, exact membership evidence, safe sink views and shared
consumer fixtures. Its acceptance gates apply to the owning lifecycle features;
the proposal does not activate those features or block unrelated foundations.

The [task receipt and policy contract review](lifecycle_task_policy_contract.md)
records #545's feature-specific submission outcomes and proposed preview/apply
boundary. Its examples do not advertise unimplemented policy routes; audit and
sink contracts remain coordinated separately in #550.

The [29 December 2026 scope decision](performance/task_retention_measurement.md#29-december-2026-scope-decision)
accepts task retention for Project 3. P6 remains unqualified. The performance
sign-offs for #513 and #515 remain outstanding. [#785](https://github.com/hubuum/hubuum/issues/785)
tracks further task scaling work.

## Server acceptance review · 1 January 2027

The server milestone accepts 13 of the 18 original implementation issues
on the [project board](https://github.com/orgs/hubuum/projects/3).
Warm movement (#515) and timeline search (#519) can proceed. Cold retrieval,
erasure and migration still depend on earlier work.

For [#513](https://github.com/hubuum/hubuum/issues/513) the milestone
covers the [policy and review contract](history_retention.md#review-and-protection)
and gated hot expiry. The signed recovery tests exercise the executor
without enabling production deletion. [#796](https://github.com/hubuum/hubuum/issues/796)
retains the outstanding erasure audit events and requires fresh worker
resource, scheduling and recovery evidence before activation. This lets
[#515](https://github.com/hubuum/hubuum/issues/515) build on the executor while retaining its own read continuity and
source retirement requirements.

For [#250](https://github.com/hubuum/hubuum/issues/250), the milestone
covers [admission and accounting](task_admission.md) (#506),
[coordinated scheduling](task_scheduling.md#measurement) (#507),
[durable waits](task_admission.md#durable-waiting-foundation) (#516) and
[shared HTTP reservations](api_request_admission.md) (#521). These
mechanisms can be tested before all lifecycle producers exist. The
following two issues retain the original requirements outside that scope.

- [#793](https://github.com/hubuum/hubuum/issues/793) owns the remaining
  [H5 checks](api_request_admission.md#remaining-h5-resource-acceptance).
  Per-attempt reservations cannot establish cumulative physical cost.
  Structured audit search still needs shared admission for JSON and
  streaming requests. All H5 limits remain in force.
- [#794](https://github.com/hubuum/hubuum/issues/794) collects integration
  evidence from #513 and #515–#520. Verify overlapping manual and scheduled
  runs, original deadlines, conflicting pins and erasure, search and transfer
  accounting, and progress under contention. Include preparation costs for
  backup, remote invocation and computed rebuild submissions. Retain the
  next-day archive checks, client review (#545) and live delivery (#550)
  before claiming support for those workflows.
  For a separate contention investigation, [#798](https://github.com/hubuum/hubuum/pull/798)
  adds [checkpoint timing to the retention driver](https://github.com/hubuum/hubuum/blob/71ba8a10bc6055a825f00c67356586dbb3d37613/docs/performance/task_retention_measurement.md#measuring-checkpoint-contention).
  Compare lock waits and holds across replicas with database waits and WAL
  over the same interval. Keep detailed timing off during qualification and
  measure verified archive movement separately.

[#791](https://github.com/hubuum/hubuum/issues/791) coordinates performance
follow-up with #785. For the server prototype we accept one measured
exception. Twenty of 160 [paired retries](performance/history_archive_relocation.md)
exceeded the P2 PostgreSQL shared-read allowance, all on first-row exact
queries with cold retries. Keep the original limits and the 64 KiB default.
Hard resource and recovery requirements still apply.

Production expiry and live lifecycle delivery remain disabled. The table separates the evidence for
each feature from the checks still needed.

| Issue | Existing evidence | Next check |
| --- | --- | --- |
| [#513](https://github.com/hubuum/hubuum/issues/513) Hot expiry | [Signed recovery](history_retention.md#a-worker-killed-before-or-after-the-first-removal) covers four crash points across nine families and a separate outstanding filesystem claim. [Run audit](history_retention.md#tracing-a-hot-expiry-run) distinguishes first claims, replacement workers and cleanup tasks. | Complete #796 before production activation. |
| [#514](https://github.com/hubuum/hubuum/issues/514) Archive reads | [Grouped reads](history_archive_reads.md#sharing-a-read-allowance) share a durable 64 MiB limit. Readers and local grants are checked in one storage snapshot after the configured policy check. The [three-version diagnostic](performance/history_archive_budgets.md#combined-version-dependencies) met revision 3 P2. | Follow [cold exact retries](performance/history_archive_relocation.md) under #791. Qualify staging and worker memory across replicas under deployment load. |
| [#515](https://github.com/hubuum/hubuum/issues/515) Warm movement | [Interrupted workers](history_retention.md#interrupted-warm-transfers) preserve authorized reads through retirement and signed recovery. [Linux measurements](performance/warm_archive_movement.md) met both P5 limits on one-version claims at 5.116 MiB/s median. P6 lag failed with 10,000 eligible versions. | Address lag and qualify shared throughput and recovery cleanup. Verify mixed workloads and residual copies with #794 and #550. |
| [#516](https://github.com/hubuum/hubuum/issues/516) Durable waits | Both adapters preserve one wake, the original deadline and charges for replacement reads. The [restart cases](task_admission.md#archive-requests-across-logins) cover warm and delayed retrieval. | Run the direct-warm next-day check and repeat the delayed case on the integrated candidate under #794. |
| [#517](https://github.com/hubuum/hubuum/issues/517) Cold retrieval | The release decision permits AWS retrieval to remain disabled. | Verify original source expiry, cleanup and delayed access with the [provider cases](artifact_s3.md). Live provider verification remains separate. |
| [#518](https://github.com/hubuum/hubuum/issues/518) Erasure | [Reviewed catalog windows](deletion_recovery.md) cover selected copies. Primary-only and displaced-only versions need separate handling. | After #513 and #515, race deletion with pinned reads, retrieval and restore. Verify survivor access and keep completion blocked until every managed obligation settles. |
| [#519](https://github.com/hubuum/hubuum/issues/519) Timeline and search | Segment fixtures cover missing dependencies. The public archive service supports point lookups. | Exercise a bounded timeline across hot and archived data. Distinguish incomplete coverage from an empty result and invalidate stale cursors. |
| [#520](https://github.com/hubuum/hubuum/issues/520) Migration | Warm filesystem assignments survive restart. | Interrupt after publication and before source retirement. Check read continuity, destination withdrawal and residual copies before extending to other adapters. |
| [#521](https://github.com/hubuum/hubuum/issues/521) API admission | [Request measurements](performance/api_admission.md) cover two replicas and single-reader memory. Repeated block visits cannot establish physical bytes read. | Under #793, measure concurrent delegated reads with and without totals. Separate H5 candidate counts, scan bytes and peak memory through disconnect and retry. |
| [#545](https://github.com/hubuum/hubuum/issues/545) Public contracts | Capability discovery and task UUID checks have server and client fixtures. | Check all clients against the same build through identity reuse, interrupted downloads, a new login and revoked access. |
| [#550](https://github.com/hubuum/hubuum/issues/550) Audit and delivery | Recovery invalidates old reviews and marks earlier delivery history unknown. | Verify retry authorization, bounded catch-up and administrator status and acknowledgement under [the delivery contract](lifecycle_audit_contract.md). |

## Delivery order

| Step | Issues | Review scope and acceptance gate |
| --- | --- | --- |
| 1 | #504 | Inventory, reproducible fixtures, current measurements and numerical budgets. First implementation in this series. |
| 2 | #505 | Identity coverage matrix first, then UUID backfill, historical references and compatible backup/restore. Prove reused integers cannot associate unrelated resources. |
| 3 | #506 | Restore-isolated policy and admission accounting for existing workloads. Cross-restore identity references require #505. |
| 4 | #507 | Coordinated claiming, caps, bounded promotion and reduced-capacity fallback. Requires #506 and #504 measurements. |
| 5 | #508 | Verified PostgreSQL artifacts, producer integration, then recovery and real pipeline measurements. Can start independently; acceptance requires #504. |
| 6 | #509, #510 | S3 and filesystem adapters after #508. Consolidate common conformance fixtures when the PR stays focused; retain provider-specific tests. |
| 7 | #511 | Extend #505/#506 with deletion authority and independent checkpoints before enabling destructive guarantees. |
| 8 | #512, #513 | Receipts and hot-only expiry after #511; #513 also requires #504. Consolidate only if both use the same bounded cleanup executor. |
| 9 | #514 | Exact/as-of archive prototype after #504/#505/#508. Measure with hot copies retained. |
| 10 | #515 | Connect #513/#514/#509 into movement and verified source retirement. |
| 11 | #516 | [Durable waiting](task_admission.md#durable-waiting-foundation) after #506. Archive query workers can wait on delayed providers. Production provider activation remains gated. |
| 12 | #517 | Cold provider after #509/#515/#516, including actual provider evidence. |
| 13 | #518 | Targeted erasure after #511/#513/#515, covering all enabled adapters. |
| 14 | #519 | Bounded timeline/predicate tasks after #514/#516. |
| 15 | #520 | Destination/tier migration after #515/#510/#517. |
| 16 | #521 | Expensive API admission after #506/#504; independently deliverable from step 3 onward. |

Proceed issue by issue, revisiting independent branches as prerequisites become
available. Keep implementation prerequisites distinct from acceptance evidence.
Consolidate related changes when it avoids repeating schema/interface work;
independent foundations do not belong in one large PR just to share CI. Use a
GitHub stack only for a strict linear dependency with independently reviewable
layers. The [Project 3 upgrade](deployment.md#project-3-workload-lifecycle)
consolidates the project-only schema changes into one offline migration.
Preserve the contents and versions of all migrations on `main` or in a release.

## Crate and trait ownership

| Boundary | Ownership and constraints |
| --- | --- |
| `hubuum-domain` | Distinct private-field resource, principal and version identities. Preserve integer REST identifiers; validate once at decoding. |
| `hubuum-task-core` | Runtime-neutral task states, policy values and legal transitions. Separate occupied execution, outstanding work, resident bytes and cumulative accounting. |
| `hubuum-budget` | Reuse byte-limit and bounded-writer primitives rather than creating a competing generic implementation. |
| `hubuum-storage-core` | Complete hot-backend operation contracts with validated requests, claims and results. No SQL, pools, global configuration or Actix. |
| `hubuum-storage-postgres` | Queries, constraints, transactions, protected control state, migrations and adapter-owned errors. Convert errors at the adapter boundary. |
| Artifact contract, introduced with #508 | Small immutable byte-store interface separate from `StorageBackend`. Distinguish artifact, write attempt, destination and object version. Verification proof types accompany durable fences. Choose crate placement with a concrete consumer. |
| Provider crates, introduced with #509/#510 | Provider SDK/filesystem details stay private; expose crate-owned receipts, retrieval states and deletion outcomes. |
| `hubuum-scale-core` | Config-free workload recipes and aggregate reports; benchmark traits are separate from production capabilities. |
| `hubuum-scale-benchmark` | CLI/process orchestration; selected adapters own fixture writes and physical measurements. |

Every new interface needs a real caller. Preserve proof types across services
and storage instead of converting back to primitives and revalidating. Keep
third-party implementation types private unless they are the intended integration
surface. Maintain the existing storage SDK compatibility policy. A standalone
crate promotion requires its own dependency, packaging and compatibility review;
internal public visibility alone does not publish or stabilize a crate.

## Verification and progress

Each issue retains its acceptance matrix and #503's cross-cutting cases: restore
with reused integers, retry after task purge, late commits, closure during
provider waits, unequal-duration overload, corruption, and crashes/erasure at
every transfer boundary. Mocks cannot establish real producer/provider recovery
or resource guarantees.

Run the repository test runner, strict clippy and rustfmt. Regenerate OpenAPI
for endpoint/schema changes. Verify CI classification for new fixtures and
embedded inputs, and markdown lint for documentation. Manifest/workspace/container
changes additionally require Docker parity and production image builds. Review
the changelog in every PR; explicitly document supported API/backup/configuration
breaks and upgrade actions. Internal benchmark-only work has no user-facing
changelog entry and must say so in its PR description.

The following milestones link to the evidence for each implementation.

- #504: merged in #522 with a reproducible synthetic baseline, initial targets
  and acceptance gates. See [lifecycle budgets](performance/lifecycle_budgets.md).
- #505: durable logical identities and compatible backup/restore merged in #524.
- #506: shared admission and restore-isolated capacity accounting merged in #525.
- #507: shared scheduling merged in #527, with constrained-profile qualification
  in #556. See [scheduler measurements](task_scheduling.md#measurement) for
  the measured profiles and remaining acceptance limits.
- #508: artifact staging, backup producers and bounded outputs merged in #523,
  #528 and #539. See [artifact measurements](performance/artifact_pipeline.md)
  for the delivery boundary and remaining production acceptance work.
- #511: deletion authority, recovery, cleanup and audit protection have landed.
  See [deletion recovery](deletion_recovery.md) for activation and recovery rules.
- #512: task retention is implemented; see [task retention](task_retention.md)
  and its [measurements](performance/task_retention_measurement.md).
- #514: the [history segment prototype](performance/history_segment_prototype.md)
  and [authorized collection measurements](performance/history_archive_layouts.md)
  support keeping the default block size. The [short history measurements](performance/history_archive_budgets.md)
  show when one block can save space under the revised PostgreSQL targets.
  [Grouped retry accounting](history_archive_reads.md#sharing-a-read-allowance)
  covers direct and resumed reads. The [three-version service measurement](performance/history_archive_budgets.md#combined-version-dependencies)
  met revision 3 P2 in the tested cases. The [Linux worker diagnostic](performance/history_archive_relocation.md#peak-memory)
  stayed within H1 for two overlapping tasks. Both layouts missed P2 on
  cold exact retries of the first small row in a short history. Discovery,
  other history families and deployment qualification remain open. Track
  the cold retry cost separately in #791.
- #516: Archive query workers use the [durable wait](task_admission.md#durable-waiting-foundation)
  introduced by #538. The restart tests cover both a simulated provider
  and direct warm preparation without a provider. Live provider operation
  remains unqualified.
- #521: [Shared API reservations](api_request_admission.md) and
  [two-replica recovery checks](performance/api_admission.md) cover
  disconnects, operator settlement after a crash and restore. H5 still
  needs evidence for cumulative physical input across retries, concurrent
  delegated reads and peak memory.
- #509, #510, #515 and #517–#520: consult the delivery-order table and
  linked issues for prerequisites and remaining work. A landed foundation or
  measurement slice does not establish completion of its full issue.
