# Archive result contract

A successful archive task can report that the answer is unknown. Only a
verified result with `coverage: "complete"` can establish that a row exists
or that the selection is empty.

This review covers the [collection archive prototype](history_archive_reads.md)
in [#514](https://github.com/hubuum/hubuum/issues/514) and the point-query
part of [#545](https://github.com/hubuum/hubuum/issues/545). A point query
has no cursor. Timeline coverage, pagination and cursor invalidation belong
to [#519](https://github.com/hubuum/hubuum/issues/519).

## Following one request

1. Use a mode advertised to the current session. Submit `requests.exact` or
   `requests.as_of` from the [shared examples](contracts/history-archive/examples.json)
   with a fresh idempotency key. Keep that key for retries of this request.
2. The 202 body in `accepted` is a reference. Poll the integer ID from
   `Location` and verify the task UUID on each response. Follow the result
   link for that UUID. The link can remain visible after expiry. A local
   timeout leaves the accepted task running.
3. Read the whole document. Check the original byte count and SHA-256
   digest before exposing data or replacing a file. Reject an interrupted or
   truncated response, a missing or mismatched digest, or a different capture.
   The example download headers describe the server's 620-byte encoding of
   `documents.complete_row`. Reformatting the JSON changes its digest.
4. Match `capture_id` to `task_identity`. Check the captured family, resource
   UUID and point. For an exact hit the version UUID must match the request.
   Keep the capture time and original catalog generation. If an older document
   omits the generation, leave it unknown. A later catalog lookup can describe
   a different snapshot.
5. Interpret the verified document using the table below. Ignore additive
   optional fields. Never infer absence from a missing field, an unknown
   coverage value or a rejected request.

| Coverage | Row | Meaning for the caller |
| --- | --- | --- |
| `complete` | Object | Show the selected version and its validity interval. |
| `complete` | Explicit null | The captured scope proves absence, for example before collection creation. |
| `unavailable` | Null | The source cannot establish the answer. This includes an unknown exact version. |
| `expired` | Null | The required source coverage expired. This differs from a download that has expired. |
| `corrupt` | Null | Source verification failed. |
| `dependency_incomplete` | Null | A required dependency could not be established. |
| `budget_limited` | Null | The bounded operation could not establish the answer within its allowance. |
| `unsupported` | Null | This reader cannot interpret the source. |

Reject inconsistent combinations such as a row with incomplete coverage.
Treat a future coverage reason as unresolved and do not display a row.
A failure of authorization or of the authority checks stops the operation
without revealing whether an inaccessible row exists.

## Access and lifetime

The ready and expiry headers bound the result window from publication.
Disconnecting does not cancel the task or renew the deadline. On a new login,
rediscover the task and recheck access through the server. Discard stale
previews on loss of access. Respect `no-store`. The server cannot retract
a file already saved by an authorized user.

The examples distinguish a GET after access revocation (403), a GET after
result expiry (404) and a POST replay of an erased receipt (404). The last
case concerns the original idempotency key. None conveys a coverage reason.
A hold on stored bytes does not extend public download access.

## Internal collection timelines

The server can save and reopen a private collection window. HTTP discovery
continues to report timeline and predicate modes as unsupported. The point
task examples above do not accept a window or a cursor.

The window includes its start and excludes its end. Select every intersecting
version or require exact, case-sensitive equality with the name stored on
each version. Return the original validity intervals in chronological order.
A version with a hot and an archived copy appears once. Its assigned archive
must verify against the captured primary evidence. A readable hot twin cannot
replace an unavailable publication.

Capture fixes the collection UUID, principal, selector, catalog generation,
locations and source deadlines. The service rejects overlapping catalog
intervals before filtering. It consults hot history at each uncovered boundary
and advances only as far as that version proves coverage. A point with no row
cannot prove an entire empty interval. A later closure leaves the captured
open version unchanged. The captures share a generation and execution owner.
Each batch admits at most three points and ends at the first hot lookup.
PostgreSQL shares the catalog lock within a batch. The window still spans
multiple observations of primary history.

If admission or execution authorization fails before any provider or output
work is issued, the service settles that reader even when it has already
captured some versions. Other readers still delay source retirement.
Interrupted work retains its recovery obligation.

| Observation | Outcome |
| --- | --- |
| Every interval verified and no names match | Complete, empty and no continuation. |
| A source cannot cover an interval or its publication is unreadable | Incomplete with `unavailable`. |
| A frame fails verification, needs unresolved dependencies or uses an unsupported format | Incomplete with `corrupt`, `dependency_incomplete` or `unsupported`. |
| A captured source is over budget, or scanning or result encoding exhausts its allowance | Incomplete with `budget_limited`. Discard any accumulated rows. |
| A complete result has more matching rows than the page size | Return an opaque continuation. Coverage refers to the search across the whole window. |
| Invalid window, overlapping assignments, excessive admission work or a refused reservation | Fail the operation before returning a page. |
| Wrong request, changed generation, expired or lost pin, cancellation, revoked access or invalid execution fence | Refuse access. A continuation cannot repair an invalidated request. |

Incomplete results expose no rows or continuation. Omission intervals describe
the observed failure. A failed scan can withhold the entire window without
attributing damage to a particular version. An incomplete search may stop
at the first failure.

The service checks the submitting principal, current collection and historical
names at capture, execution and every page, including names excluded by the
predicate. After each policy decision the adapter checks the same principal,
groups, current collection, applicable grants, catalog and every original
capture in [one snapshot](storage_boundary/contract.md#collection-timeline-access).
Before reporting a staging limit, one policy decision must cover the live
name, every captured name and the name of the refused point.
When Treetop needs multiple batches, all responses must report the same
policy version. Each continuation is a random token for one boundary in
that immutable result. A cursor alone grants no access.

The original producer can save the prepared result once. Each source keeps
its own charge and deadline. A versioned header binds the ordered captures,
read debits, catalog, selector, coverage, cursor table and selected output.
Hot rows reuse captured input. Only matching archived rows need new payload
storage. The header fits 256 KiB and shares a 16 MiB limit with the selected
rows. A worker must still hold its task lease at commit. If the task was
cancelled or any member fails admission, the whole write rolls back.

A new runtime can reopen the result by request ID after the same principal
signs in. The service verifies the saved inputs and output, reapplies current
policy and checks all members before serving a page. It does no new provider
reads. Expiry or withdrawal of any pin invalidates all continuations.
The earliest source deadline still applies, at most 48 hours after capture.
A late save or fresh login cannot start a new retention period.

The current implementation admits at most 1,000 point captures and 10,000
candidates including dependency references. The canonical catalog, captured
inputs and verified artifact reads share 64 MiB. Each archived pin reserves
its ordinary 16 MiB attempt. The shared scan uses at most one such attempt
across all locations. Retained frames and the encoded result array each have
a 16 MiB ceiling. The existing capture store enforces its own staging limits.
Database protocol traffic for capture and access checks is measured separately.

A scan reuses verified boundary blocks within each open segment. It checks
local cancellation before each physical read and waits for any issued read
to return. Local cancellation cannot withdraw a committed checkpoint.

Public activation still requires durable task submission and discovery,
restartable and delayed retrieval, durable cancellation, a guaranteed
post-ready review period, erasure and transport settlement. Reopening a
completed private result does not resume an interrupted scan.

## Consumer review on 31 December 2026

The [server encoding tests](../src/services/history/archive/output/contract.rs)
exercise both points and all eight example documents. The following checks
used pinned Project 3 clients, synthetic responses and isolated transports.
They record compatibility and remaining work. Browser integration, live
deployment and client release acceptance remain with each consumer.

- **[Rust async and blocking](https://github.com/hubuum/hubuum-client-rust/blob/db6f713f0d8bab983443a29edb96a1c6cb11f6a8/src/types/task.rs#L478-L512).**
  Both raw clients submitted both points over loopback, preserved the
  documents and surfaced the invalidation errors. Typed polling rejected a
  changed UUID. The raw JSON path accepted a bad digest.
  [Rust #138](https://github.com/hubuum/hubuum-client-rust/issues/138)
  needs a verified archive download and typed coverage handling.
- **[Python sync and async](https://github.com/hubuum/hubuum-client-python/blob/176efab351ea0dd40cc3f9aad979f255649fa3df/src/hubuum_client/streaming.py#L149-L198).**
  Both HTTPX mock transports exercised submission, documents and errors.
  Generic requests return decoded dictionaries. Streaming preserved the
  headers and bytes but accepted a same-length alteration. The existing
  artifact verifier rejected it in a separate control.
  [Python #85](https://github.com/hubuum/hubuum-client-python/issues/85)
  needs to apply verification and interpret coverage on archive downloads.
  The checks used Pydantic 2.14.1 instead of the locked 2.14.4.
- **[Frontend and BFF](https://github.com/hubuum/hubuum-frontend/blob/c6a123e5f2a9025b3b168198dda072451a4176b1/src/lib/api/artifact-response.ts#L4-L9).**
  The in-process proxy preserved the reference body, documents, digest and
  invalidation statuses. It dropped the submission links, byte count and
  result times. A clean short stream and altered bytes passed through.
  [Frontend #186](https://github.com/hubuum/hubuum-frontend/issues/186)
  needs to preserve discovery modes, check the upstream response before
  exposing bytes, and retain the result window and links.
- **[CLI](https://github.com/hubuum/hubuum-cli/blob/5cd93516396e748ebe28878e03308e70c6e723df/Cargo.lock#L1472-L1476).**
  The CLI uses released Rust client 0.22.0. Against synthetic task responses
  it showed an unknown kind and waiting status, omitted the archive link,
  and accepted success after the UUID changed between polls. Its output
  command made no archive request. [CLI #149](https://github.com/hubuum/hubuum-cli/issues/149)
  needs a compatible released client, identity checks and distinct output
  for an empty selection and incomplete coverage.

The generic Rust, Python and proxy paths also carried a future reason,
an extra field and a document without a generation. Each consumer still
needs to enforce the interpretation rules above. Regenerate bindings from
[OpenAPI](openapi.json) if they expect PascalCase history section names.
The existing JSON spelling is `collection_history`.
Send only the declared fields in a request point. The nested collection's
`created_at` and `updated_at` use the existing UTC representation without a
suffix. The capture and version times in the examples include a UTC suffix.
