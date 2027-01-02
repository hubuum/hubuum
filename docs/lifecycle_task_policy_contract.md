# Task receipts and history policy review

Feature-specific review for [#545](https://github.com/hubuum/hubuum/issues/545),
assigned to the server implementation session on 2026-10-30. This document covers
[#512](https://github.com/hubuum/hubuum/issues/512) submission outcomes and the
preview/apply boundary for [#513](https://github.com/hubuum/hubuum/issues/513).
The audit and sink-event review remains owned by
[#550](https://github.com/hubuum/hubuum/issues/550).

The receipt section describes the project branch at `8470edb1`. The history
policy section records the original design review for #513.

## Receipt outcomes reviewed for #512

The server publishes example status codes, headers and response bodies for
changed requests, reservations after erasure and expired task details. The
fixture has SHA-256
`83acb94903336b1c77697526ce7350061a9b565eac84ca2f07fb62114848fcf4`.
[Producer fixture at 8470edb1](https://github.com/hubuum/hubuum/blob/8470edb140f15b69306a5f27482db6c06038ad56/tests/fixtures/lifecycle/task_submission_outcomes.json)

The same contract applies to keyed import, backup, export, template export,
remote invocation and schema-profile submissions.

| Outcome | Reader behavior | New work |
| --- | --- | --- |
| HTTP 202, existing task reference | Inspect the returned task; this is not proof of another execution. | None for the recognized generation. |
| HTTP 409, `idempotency_key_conflict` | Preserve the failed outcome. Do not change the key automatically. | None. |
| HTTP 409, `idempotency_key_reserved` | Keep the original key. The server erased the matching evidence and still reserves the key through its original deadline. | None. |
| HTTP 409, `legacy_request_unverifiable` | The server cannot verify an earlier submission. Check the original outcome before starting new work. | None. |
| HTTP 410, `task_details_expired` | Preserve recognition of the original submission. Explain that details are unavailable. | None. |
| HTTP 202 after protected receipt retirement | Treat the returned reference as a new generation with new effects. | Subject to normal authorization and admission. |

The 409 and 410 responses retain the standard string `error` and `message` fields,
use `Cache-Control: no-store`, and omit `Retry-After`. Machine decisions use the
HTTP status and open-ended `reason` string, never message text. A reader must
retain unknown optional fields/reasons or expose the original safe error body.
Unknown reasons fall back to status handling; they cannot imply successful work.

The 410 body contains only the safe envelope, stable task UUID, kind and nullable
receipt expiry. That expiry is a deduplication deadline, not result availability
or permission to submit again. It can remain unknown until terminal settlement.
The server still checks the current principal, permission and protected request;
an unauthorized caller cannot use this response as an existence oracle.

The terminal clock starts once at completion. Reads, retries and supported
restore preserve it. Client cache eviction, elapsed client time, HTTP 404 and
HTTP 410 do not establish protected retirement. Creating a new key must express
a new user request; it must not be an automatic way around conflict, expiry or
an ambiguous transport failure.

Archive queries require the original historical authorization before the server
can disclose a recognized request. After targeted erasure removes that evidence,
a keyed retry receives HTTP 404 and consumes no task capacity. A returning user
with current access can recover an available result by signing in and looking up
its stable task UUID. The result window starts when the worker publishes it.
During that window an available output protects the task details from purge.
After expiry, a retained task reports the result as expired and its download URL
returns HTTP 404. [Task retention](task_retention.md) ·
[Archive result availability](history_archive_reads.md)

### Reader evidence and limitations

| Consumer and source | Reviewed evidence | Remaining implementation |
| --- | --- | --- |
| Rust async/blocking, `b91628d6`, client 0.20.0 | Twelve executed public-client mock-transport checks cover both errors, envelope decoding, raw body preservation, optional fields/reasons and one request despite retry being configured. | Dedicated receipt helpers and complete workflows remain client work. |
| Frontend/BFF, `d2ce3864` | Six executed error-helper checks on pinned Node 24.22.1 preserve the safe messages and tolerate added fields/reasons. Failed submissions retain their key; only 202 completes it. | Recognized-expired presentation and durable key ownership still need implementation. The existing 30-minute/64-entry cache is not server retirement authority. |
| Python sync/async, `f65ed9db`, client 0.0.14 | Both transports call the same error mapper: 409 becomes `ConflictError`, 410 becomes `APIError`; reason and redacted body survive. Neither path automatically retries these HTTP statuses. | This is source review, not executed Python transport or workflow evidence. Typed helpers remain client work. |
| CLI, `8ae0368d` | Committed source uses Rust client 0.20.0 and propagates these errors. Its password-approval retry is restricted to the applicable 403 reason. Status/message rendering uses the standard envelope. | This is source review, not executed CLI workflow evidence. Dedicated receipt display remains CLI work. |

The original four-field 410 response failed the actual Rust reader and produced
a generic frontend message. The standard envelope corrected those demonstrated
compatibility gaps. Server HTTP fixture tests passed in the full `e6c4ffb6`
runner: 6,839 passing tests, zero failures. These facts establish the producer
contract and the listed reader behavior; they do not certify unimplemented UI,
typed helpers, all consumer workflows or consumer-maintainer approval.

Consumer tracking remains [frontend #183](https://github.com/hubuum/hubuum-frontend/issues/183),
[Rust #135](https://github.com/hubuum/hubuum-client-rust/issues/135),
[Python #82](https://github.com/hubuum/hubuum-client-python/issues/82), and
[CLI #146](https://github.com/hubuum/hubuum-cli/issues/146).

## Discovering lifecycle capabilities

Call `GET /api/v1/config/lifecycle` with the credential that will perform the
operation. The server returns HTTP 401 for an unauthenticated request and marks
responses `Cache-Control: no-store`. Each operation checks permission again.

A credential with collection-read scope on a supported HTTP/1 connection can
receive the following response.

```json
{
  "task_discovery": "available",
  "task_identity_precondition": "available",
  "archive_queries": {
    "exact_version": "available",
    "as_of": "available",
    "timeline": "unsupported",
    "predicate": "unsupported"
  }
}
```

`task_discovery` describes access to the caller's visible tasks, including
lookup by stable UUID after signing in again. See [task discovery across
sessions](task_api.md#return-to-an-export-from-another-session). The archive
query modes describe public requests for retained archive data. Exact and
as-of queries require transport support and collection-read scope. The server
checks access to the selected collection and its history on each request.
See [collection history archive reads](history_archive_reads.md). Existing
hot-history routes have their own access rules.

Unscoped runtime administrators also receive `erasure_receipt`. Unscoped human
administrators receive `history_management`, including policy and hold actions,
preview limits, whether a warm filesystem destination is configured, and the
cold retrieval mode. The current cold retrieval mode is `disabled`.

When `list_warm_filesystems` is available, call
`GET /api/v1/admin/history-lifecycle/warm-filesystems`. Each entry contains the
configured destination UUID and its role on the responding replica. An `active`
destination accepts eligible new publications and reads. A `read_only` entry
serves existing references. Read up to 100 entries per page and pass
`next_after` as the next request’s `after` on the same replica. Recheck each
replica after a configuration rollout. Physical cleanup and permission to
decommission a store require separate evidence.

| Value | Meaning for this replica and credential |
| --- | --- |
| `available` | The operation is supported and its required settings are present. The operation checks authority, capacity and service health when called. |
| `disabled` | The selected runtime or provider mode disables the operation. |
| `unconfigured` | The operation requires configuration, such as independent recovery storage. |
| `unsupported` | The operation is unavailable on this connection or to this credential, or the server has no public implementation. |
| Field omitted | This credential receives no information about the capability. |

Refresh discovery after signing in, switching credentials, or changing policy or
configuration. Older servers may return 404. Clients should treat missing
fields and unfamiliar values as unknown, preserve independently understood
fields, and enable an action only for a recognized affirmative state.

## Proposed history policy boundary for #513

Management is restricted to an unscoped administrator, including the configured
authorization backend. Authorization precedes target/preview lookup. A preview
reference is not an authorization grant, and a local wait timeout never cancels
accepted server work.

| Route | Meaning |
| --- | --- |
| `GET /api/v1/admin/history-lifecycle/policies` | Page configured bindings and immutable revisions. |
| `POST /api/v1/admin/history-lifecycle/inspect` | Bounded inspection of effective sources, original anchors, deadlines and blockers. |
| `POST /api/v1/admin/history-lifecycle/policy-previews` | Issue a bounded, revision-bound review of one exact policy change. |
| `PUT /api/v1/admin/history-lifecycle/policies` | Apply an explicit revision-bound change; retrospective changes require the issued preview. |
| `POST /api/v1/admin/history-lifecycle/runs` | Admit an explicit scoped `expire_configured_hot_history` run under configured policy. |

Human administrators can read action availability and the request size, row,
sample and preview lifetime limits through [capability discovery](#discovering-lifecycle-capabilities).

### Scope, inheritance and clocks

One policy key selects a history family and deployment, collection or class
scope. The nine families are collection, class, object, class relation, object
relation, export template, remote target, computed definitions and class schema.
They reuse the storage identity history family rather than defining another
independently maintained backend family set.

Collection history supports deployment and collection policy scopes. A class
scope cannot govern collection history; the standalone and embedded write schemas
reject that impossible family/scope combination before stateful lookup.

Durable bindings use stable UUIDs. Existing resource integer IDs remain unchanged.
An optional current integer ID is presentation/lookup information; if supplied
alongside a UUID, both must resolve to the same current resource before review.
A deleted/reused integer cannot retarget a retained policy, preview or hold.

A complete rule replaces an override; inheritance is an operation on that
binding, not a merge of individually inherited fields. Effective resolution is
class, captured historical collection, then deployment/family. Responses identify
the effective source and immutable revision for each explained record/endpoint.
If a historical scope spans several captured collections, return a bounded set
of sources and label its coverage; do not pretend there is one current parent.
Default, inherit, disabled expiry
and indefinite retention remain distinguishable. Removing an override can expose
a more destructive ancestor rule. Its prospective/retrospective mode remains
explicit; retrospective removal requires the same preview as replacement.

Prospective changes govern future closures/events. Retrospective changes bind a
stable historical scope and explicit closure cutoff. Late commits with older
anchors remain covered; a timestamp or allocated ID is not a commit watermark.
Class moves/deletion do not rewrite captured attribution or original clocks.
Open/live versions are never ordinary expiry targets. Schema event occurrence
and deletion tombstone clocks are not invented closed intervals.

Age, size, OR/AND, lower-target hysteresis and minimum guarantees remain explicit
rule components. Logical policy bytes are not physical filesystem quota. Both
relation endpoints must permit expiry; holds, dependencies, minimum guarantees,
unknown attribution and unavailable accounting remain separately visible
blockers. No rule silently converts an unresolved conflict into permission to
delete.

New timestamps use RFC 3339 UTC (`Z` or `+00:00`). New revisions and potentially large counts/byte
quantities use decimal strings, preserving integer precision in JavaScript.
Existing endpoint timestamp/number representations are not changed by this
proposal. A missing deadline is explicit, never silently replaced with now.

### Server-issued review and application

Every write binds its exact action/scope, complete rule, application mode and
expected policy revision. A retrospective write also uses a server-issued
preview. Its immutable binding contains
the principal UUID, action, exact family/scope, complete proposed binding,
prospective/retrospective mode and cutoff, effective source/revision, relevant
policy/hold/deletion authority, coverage and original issue/expiry clocks.
The default maximum lifetime is 300 seconds; the response states its actual
fixed expiry. Retrying or reading never renews that expiry.

The response carries an unpredictable `preview_id` and opaque proposal
fingerprint. A retrospective apply echoes both, the exact proposed change and
the expected policy revision.
The server validates its stored or authenticated issuance proof; recomputing a
proposal digest is not proof that a preview was issued. Caller booleans, caller
timestamps and caller assertions of eligibility are not accepted as proof.
Unknown write actions/fields are rejected.

Prospective requests can omit a preview because their complete explicit proposal
and expected revision govern future closures only. Any supplied preview is still
validated. A retrospective cutoff cannot be later than the authoritative preview
time. Its fixed scope/cutoff also covers a later commit with an older anchor.

The apply transaction rechecks the current principal and relevant authority.
Ordinary receipt settlement, polling and unrelated task activity are not policy
or hold decision revisions. A recovered server invalidates unapplied previews;
reuse across a supported restore cannot recreate old deletion authority.

| Apply outcome | HTTP and reason | Consumer action |
| --- | --- | --- |
| Applied and independently protected | 200 with the immutable applied policy reference and effective change semantics. | Display the exact applied scope/revision; do not claim all physical work is complete. |
| Relevant policy/protection changed | 409, `stale_preview`. | Inspect and review a new preview; never silently refresh and reapply old approval. |
| Review lifetime ended | 409, `preview_expired`. | Obtain a new review; an old fingerprint cannot renew authority. |
| Scope/action/proposal differs | 409, `preview_mismatch`. | Stop; reconcile the intended change. |
| Malformed request or omitted required review | 400 using the standard validation envelope. | Correct the request; never silently change retrospective application to prospective. |
| Unknown review or review issued to another principal | 404, `preview_not_found`, even after a policy update. | Do not infer hidden existence or permission. |
| Unknown target or insufficient authority | Normal authorized 404/403 behavior. | Recheck scope and permission. |
| Independent policy protection unavailable | 503, `history_policy_protection_unavailable`, with no automatic retry delay. | [Check the stored revision and protection state](history_retention.md#when-policy-protection-cannot-be-confirmed) before retrying. A write can commit before checkpoint publication fails. |

When a review is supplied, the server checks its issuer, proposal and
fixed lifetime before reporting stale revisions. A temporary hold invalidates
the review even if someone releases that hold before application. A new
session for the same authorized principal still uses the original deadline.

Errors use the existing safe `error`/`message` envelope, `no-store`, and additive
reason strings. After a lost response, retrying the identical apply cannot create
a second revision under the old precondition. A conflict is not proof the first
attempt failed: inspect the immutable policy reference/fingerprint before making
a new change. The UI/CLI must not manufacture a new preview or new approval as an
automatic transport retry.

Previewing changes neither retained data nor deletion authority, reserves no
execution capacity, and does not pin candidates. Bounded proof/audit metadata
may be persisted. It has a separate bounded lifetime/capacity; it cannot become
an unbounded retained request ledger.

### Coverage and execution

A preview declares scan/input/sample/output limits, complete versus bounded
coverage, exact versus lower-bound/unknown counts, and safe samples with stable
resource/version identities and original/derived deadlines. It contains no
retained payloads. Zero observed candidates with incomplete coverage is not a
complete empty result. Future-closure effects of a prospective rule are not an
exact prediction of future membership.

The reviewed action covers its declared scope, not just sampled IDs. Applying a
bounded retrospective preview must explicitly present that additional retained
or late-committing versions can be affected. The server binds that coverage to
the proof and rechecks protections at execution. Preview output never proves
future eligibility or physical deletion.

Periodic and manual runs use one executor with explicit scope/actions, durable
task references, progress, cancellation and restart. Approved scheduled expiry
needs no new human approval per batch. Each batch records its actual governing
authority and exact membership; policy edits and holds are checked again before
removal. Cancellation preserves already committed cleanup/recovery obligations.
No artifact provider is required for hot-only expiry.

## Review disposition and implementation gates

The #512 envelope and retry/key semantics above are the reviewed producer
contract. Dedicated consumer behavior remains explicitly tracked; source review
and focused reader tests must not be presented as full workflow qualification.

The #513 server review covers bounded inspection, fixed preview lifetimes,
principal and revision binding, hold changes, original cutoff semantics and
[protected application](history_retention.md#review-and-protection).
Production task activation and client acceptance remain separate.
The shared [examples](contracts/lifecycle-policy/examples.json) are planning fixtures,
with strict write shapes in the
[change schema](contracts/lifecycle-policy/policy-change.schema.json) and
[apply schema](contracts/lifecycle-policy/apply-request.schema.json). A preview
request uses `change`; the PUT uses `apply_request`, containing the exact
`proposal` and its `review` reference. Fingerprint values are illustrative; a
client cannot mint issuance proof from these examples.

The schemas use JSON Schema Draft 7, for which the repository validator enables
`date-time` assertions. Consumers must enable format validation as well. UUID
patterns enforce hyphenated non-nil RFC identities, including the version and
variant constraints of the existing logical identity types. UTC suffix checks
supplement calendar/time validation; a syntactically shaped but impossible date
is invalid. The embedded proposal and standalone schema must remain identical.
Executable checks cover prospective and retrospective writes, all nine storage
history families, every binding/trigger variant, required review references,
unknown nested write fields/actions/families, invalid UUIDs/timestamps/ages/IDs,
and decimal-string revision precision. Negative cases require a value-validation
failure rather than accepting an invalid schema as evidence.

These are wire-shape schemas, not the complete semantic validator. Before issuing
a preview or applying a write, the implementation must also validate supported
numeric ranges and timestamp arithmetic, a size target strictly below its upper
threshold, UUID/current-ID correspondence, and the cutoff against authoritative
preview time. The 20-digit string limit does not prove that a value fits the
implementation's integer type. Issuance, principal, revision and protection
checks require server state and cannot be established by schema validation.
For cross-client acceptance, server and consumer tests must cover stale/expired/mismatched proofs, changed
holds/policies, lost responses, unknown optional fields/reasons, incomplete
coverage, class moves/deletion and supported restore. These tests must exercise
the actual authorization, persistence and execution boundaries.

Consumer tracking is [frontend #185](https://github.com/hubuum/hubuum-frontend/issues/185),
[Rust #137](https://github.com/hubuum/hubuum-client-rust/issues/137),
[Python #84](https://github.com/hubuum/hubuum-client-python/issues/84), and
[CLI #148](https://github.com/hubuum/hubuum-cli/issues/148). Typed clients and UI
must deliberately model these new requests/results before advertising support.
This document does not accept #550's event catalog, close #545, or waive the
owning features' runtime/performance requirements.
