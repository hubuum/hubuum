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
