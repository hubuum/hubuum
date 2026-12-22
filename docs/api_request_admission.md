# Expensive request admission

The server reserves shared capacity for expensive requests and bounds the source population for object aggregates and import submissions. The [measured request inventory](performance/api_admission.md)
identifies the paths covered by [#521](https://github.com/hubuum/hubuum/issues/521).
Full [H5 resource qualification](performance/lifecycle_budgets.md) remains open.

## Policy and coverage

Authenticated aggregate, history and audit GET requests, and POST submissions to
`/api/v1/imports`, `/api/v1/exports` and
`/api/v1/export-templates/{template_id}/exports`, reserve shared capacity before
handler extraction and preparation. Template exports use the same request class
and limits as direct exports. The worker loads the collection's rendering
templates after it checks permission to read the selected template. Existing authorization remains in each handler.
Health/readiness, ordinary resource reads, task status/cancel/event streams and
artifact downloads are outside this request lane. Artifact producers and durable
task admission retain their own accounting. The audit class also covers
`GET /api/v1/lifecycle-receipts/{receipt_uuid}`, which reads the independent
checkpoint and current control state to verify a single erasure receipt.
`GET /api/v1/events/{event_uuid}` reserves audit capacity for the current
visibility check and the indexed event lookup.
`GET /api/v1/events/{event_uuid}/members` reserves the same shared audit
capacity before resolving the event against protected deletion or history
authority. Each continuation reserves its own capacity.

The authoritative PostgreSQL control policy initially permits 16 concurrent
expensive requests deployment-wide and two per captured principal UUID. Each
request receives 15,000 milliseconds, a 16 MiB ingress ceiling and a 16 MiB
response-publication ceiling. The publication limit for each admitted operation
is the smaller of the configured allowance and 16 MiB. JSON responses stop
serialization at the first write that exceeds this limit. These are provisional finite safety settings, not
measured production sizing recommendations. The duration accepts 1–60,000 ms;
count/byte limits are positive signed-64-bit values.

An unscoped human administrator reads `GET /api/v1/admin/api-request-capacity`
and replaces the policy with `PUT` to the same route:

```json
{
  "expected_revision": 1,
  "policy": {
    "deployment": 16,
    "principal": 2,
    "duration": 15000,
    "input_bytes": 16777216,
    "output_bytes": 16777216
  }
}
```

The response contains `revision` and `policy`. Stale updates receive 409.
Replicas use the committed policy; process restarts cannot overwrite it. A
reduction blocks new reservations while existing requests drain under their
original byte and duration allowances.

Production PostgreSQL composition limits expensive productive transactions to
`max(pool_size - 1, 1)` per process. With at least two pool connections, expensive
work leaves a connection available for ordinary/operational work. A one-connection
pool uses shared capacity and has weaker control-path progress guarantees.
Cancellation uses the existing isolated operational pool. Settlement uses a
primary-pool control transaction so waiting for an owner cannot occupy the
connection needed to cancel that owner's productive work.

## Aggregate source candidates

Both class ID and class name routes accept up to 10,000 source objects per
aggregate. The limit spans all collections that own objects of the requested
class. The server applies the token's resource scope and local permissions
on each owning collection before counting. With a delegated policy, the
server authorizes the target first and counts scoped candidates before
individual object decisions.

The limit applies before item filters, grouping or exact totals.
A restrictive name filter or a small page can still require reading
every source. A request over the ceiling returns HTTP 413 with
`api_capacity_candidates`. A query at the ceiling can return a complete empty
page when its filter matches nothing.

PostgreSQL probes for one extra object ID in the same repeatable-read
transaction used for grouping and pagination. The probe selects no object
documents. The memory adapter checks the same population before cloning
matching objects.

A computed grouping or delegated aggregate on PostgreSQL captures at most
64 MiB of compact JSON candidate projections over all batches. Every row
decoded by the adapter counts, including a lookahead row read again on the
next page and a row later denied by the policy service. Fields omitted from
the SQL projection consume no candidate bytes. The memory adapter measures
each scoped object's fields as a compact JSON array before evaluating filters
or cloning the object. Crossing the aggregate capture ceiling returns HTTP
413 with `api_capacity_source_bytes`. Narrow the source scope or use an export.

Locally authorized PostgreSQL grouping also checks its 64 MiB input allowance
before applying item filters. The database stores a conservative charge for
each current object at insertion or update. It includes 256 bytes for scalars
and field framing, the JSON-escaped name and description, and the JSONB text
before compression. The request charges all scoped candidates, including
objects later excluded by the filter. An exact total on a continuation incurs
another pass over those candidates. A computed predicate also reserves a pass
for its visibility check. The initial grouped page can count its own groups.

Narrow the token or class scope, or omit the exact total on a continuation, to
reduce the charge. Missing size evidence fails the request. Apply the grouped
migration offline and reconcile runtime grants before deploying the API. The
migration builds the measurements for existing objects. PostgreSQL buffer
activity, query-planner scans and intermediate memory are measured separately.

## Ordinary history pages

Collection, class, object, named-object, export-template and remote-target
history lists, class and object timeline markers and entries, and the as-of object population
of a class share a limit of 10,000 selected rows and 64 MiB of logical source
per authenticated request. The page includes any lookahead row. Cursor fetches
and delegated authorization batches inside the same request share the allowance.
Point-in-time lookups for collections, classes, objects, export templates and remote targets charge each selected version to the same allowance. This includes the class version read before its population is listed. An exact count independently retains its 10,000-match ceiling.

Timeline reads charge the historical name, identity evidence and other marker
fields before loading the page. They omit descriptions, object data and class
schemas. Repeated marker lookups, including anchor checks, count again even
with `include_total=false`. Exceeding the row limit returns HTTP 413 with
`api_capacity_candidates`.

An exact class or object history entry consumes one row for the authorization
marker and another for the full version, including a deletion marker. Both
draw from the same source allowance. The full version includes the description
and class schema or object data. Only an authorized entry reaches that second
read. If an entry exceeds the remaining 64 MiB allowance, request the timeline
for metadata only. Retrying the same entry cannot reduce its size.

PostgreSQL selects the ordered history IDs and their sizes under the same
repeatable-read snapshot used to fetch the selected records. Each row counts
256 bytes for scalars and framing, the UTF-8 bytes of the selected text, and the
uncompressed text representation of its JSONB fields. The memory adapter measures
the requested fields and their current history metadata before cloning them. An
oversized page returns HTTP 413 with `api_capacity_source_bytes`. Reduce the
page size or narrow the history filter. A single oversized version can exceed
the allowance on its own. Database predicate work and query-plan memory still
need separate qualification.

## Audit event totals

An exact audit count covers visible matching events before applying the page
cursor, including structured searches with an audit-event target. At 10,001 matches the server returns HTTP 413 with
`api_capacity_candidates`. Narrow the collection, time or event filters, or
request `include_total=false` to continue paging a larger result. PostgreSQL
counts a limited subquery in the page’s read snapshot. A structured search
that has already started streaming reports a terminal error event. This ceiling measures
matching rows and excludes the database work to find them.

## Saved export preparation

After checking for a protected retry, the server authorizes the saved template
by its ID, name and collection. The captured request body and stored run settings share a 64 MiB
allowance per physical attempt. An oversized template returns HTTP 413 with
`api_capacity_source_bytes` before a task is created. Reduce the saved settings
before trying again. A rename or collection move during authorization returns
HTTP 404. PostgreSQL measures existing templates during the offline upgrade and
records the new count whenever settings change. Rendering text and description
are outside this projection.

## Import preparation

One import may contain up to 10,000 candidates. Count each row in every graph
section, each membership source, each permission in a collection grant, each
related-object alias in an export template, each allowed remote-target subject
type, and each subscription entity type and action. Multiple graph sections
share the same allowance. A membership with two sources counts as three
candidates and contributes one row to task progress.

Every submission, including a dry run or retry, checks the decoded graph before
hashing, looking up a receipt, consuming credential approval, or creating a
task. Credential approval issuance checks the same limit before signing the
operation. An over-limit request returns HTTP 413 with
`api_capacity_candidates`. A rejected retry cannot establish whether an earlier
attempt committed. Use the existing task ID or task discovery to inspect it,
including for imports accepted before this limit was introduced.

A recognized protected import retry compares its original and keyed fingerprints
before validation or encryption. A fresh credential-bearing import seals its
approved request for the worker. Direct exports reuse the digest of the original
submission when persisting a fresh task. Template exports bind the legacy
digest to the resolved template ID and request.

When dividing an import, keep references within each request or use stable
keys for already committed dependencies. Each new import has its own
transaction and idempotency key. Nested JSON values and collection key paths
remain subject to byte limits. Decoding, hashing and template validation still
require separate memory and scanned-byte qualification.

## Ownership, cancellation and restore

One random request UUID owns each physical attempt; it is not a fabricated task.
Admission serializes on the shared policy row, captures the stable principal UUID
and current application incarnation, and charges the complete configured time
allowance. This counter is admitted time, not a measurement of actual CPU time.
Repeated preparation for a task duplicate is another physical attempt.
Task receipt lookup and durable task reservation semantics remain independent.

Every productive database transaction takes a shared lock on the exact owner
tuple, verifies its deadline/incarnation and retains the lock until completion.
Settlement deletes that tuple and waits for issued transactions. Repeated cleanup
cannot retire a newer owner. Expiry never releases occupancy by itself: elapsed
time, a lost socket or an unlocked database tuple cannot prove HTTP-side work has
stopped. The supervisor settles the exact owner after work ends.
Late work cannot resume through the retired tuple, including an older
repeatable-read snapshot.

A supervisor owns admission itself as well as handler/body execution, retaining
cleanup ownership when the HTTP wait is dropped. Its local
deadline starts before admission, so policy waits and response/network latency
and task scheduling cannot refresh the absolute allowance. It signals
cooperative cancellation, terminates stalled ingress reads on that original
deadline or cancellation, carries the deadline into PostgreSQL query cancellation, and retains the handler/body future through issued preparation
completion before settling occupancy. A deadline response can be delayed while
a non-cooperative template or blocking publication job drains; this work remains
charged throughout. The supervisor does not drop its awaited child/blocking jobs
as a substitute for observing completion. Timeout does
not prove an import/export task was never committed. Clients should retain their
idempotency key and inspect/retry the same submission under its existing receipt
contract after an ambiguous connection failure. Deadlines cannot preempt a
synchronous Rust computation; occupancy remains charged until it actually ends.

An abrupt replica crash can leave owner rows charged indefinitely. This reduces
available capacity and can eventually reject all expensive requests. Automatic
crash reconciliation is **not delivered** by this slice. To recover abandoned
owners, first stop/isolate all API replicas so their HTTP producers cannot resume.
Then, using migration authority, settle the remaining owners:

```sql
SELECT public.hubuum_api_request_settle(owner)
FROM hubuum_control.api_request_owners;
```

Each call still waits for outstanding database locks. Restart API replicas only
after settlement completes. Never infer safe recovery from row age or lock
availability while HTTP producers may still run.

The control policy and monotonic attempt/time charges survive logical restore.
Owner incarnation checks fence pre-restore requests. Old occupancy is reclaimed
only when its database work has settled; principal integers reused by restored
application data do not transfer reservations. No signed checkpoint function is
replaced and no new independently protected policy authority is introduced.

## Error and observability contract

All admission errors use `Cache-Control: no-store`. The standard outer tracing
middleware supplies `X-Request-ID` and echoes a valid `X-Correlation-ID`. No
other principal's identity, counts or workload appears in the body.

| HTTP status | Bounded reason | Retryable |
| --- | --- | --- |
| 429 | `api_capacity_deployment`, `api_capacity_principal` | Yes, after capacity drains |
| 503 | `api_capacity_identity_unavailable`, `api_capacity_reconciliation_required` | Yes, after recovery |
| 413 | `api_capacity_input_bytes`, `api_capacity_output_bytes`, `api_capacity_candidates`, `api_capacity_source_bytes` | No; reduce the request |
| 422 | `api_capacity_deadline_exceeded` | No; reduce the request |

```http
HTTP/1.1 429 Too Many Requests
Cache-Control: no-store
Content-Type: application/json
X-Request-ID: 2e66394a-3ec6-44e6-bf79-8a0e2a84b395
X-Correlation-ID: client-import-17

{"error":"API Request Admission","reason":"api_capacity_principal","retryable":true,"message":"Expensive request admission is temporarily unavailable; retry after capacity or control state recovers"}
```

There is no `Retry-After`: request occupancy has no reliable release-time
prediction, and reconciliation may need operator action. Consumers should use
bounded backoff for retryable outcomes and preserve idempotency keys. They should
handle unknown future reason strings using status/retryability rather than prose.

Existing `hubuum_api_errors_total` records the finite reason vocabulary.
Backend-neutral storage observations use capability `api_request_admission` and
the fixed policy/admit/settle operation names. They include cleanup success or
failure without principal, owner, path or resource IDs in metric labels.

## Remaining H5 resource acceptance

The ingress wrapper counts HTTP payload chunks before forwarding them to JSON
extraction. The JSON extractor also retains its existing decompression limits.
The shared JSON responder serializes admitted output through the byte limit and
discards an oversized result before publishing headers or any partial document.
The response wrapper also checks other body producers. A fixed admission-error
envelope keeps its original reason even when the configured result allowance
is smaller than the error message. Storage queries may
already have allocated their input rows before serialization. The memory adapter
constructs ordinary history rows and audit envelopes only for the returned page.
Resource history lists, class and object timeline markers, relationship history
and the as-of class object population share a ceiling of 10,000 visible matches
when an exact total is requested. Local PostgreSQL counts at most 10,001 matches
in its page snapshot. Delegated readers apply the permission and token checks
to each batch before counting. An excess match returns HTTP 413 with
`api_capacity_candidates`. Continue with `include_total=false` or narrow the
query. Retention gaps remain subject to the route's regular availability checks.
Time occupancy is charged against the configured execution allowance.
Scanned-byte qualification is still open.

| Path | Current estimate/charging | Allocation before checks | Required remaining evidence/enforcement |
| --- | --- | --- | --- |
| Aggregates | Shared occupancy/time; up to 10,000 scoped source objects before item filters; 500-candidate, 8 MiB intermediate batches | PostgreSQL aggregate state, one decoded batch and serialized values | 64 MiB cumulative adapter captures or conservative SQL input per source pass; qualify physical work and intermediate memory against H5 |
| Ordinary history lists | Shared occupancy/time, up to 10,000 fetched rows and 64 MiB across authorization batches | Ordered source measurements precede payload transfer or cloning | Qualify database predicate scans and query-plan memory |
| History population and navigation | Shared history row and byte allowance for as-of object versions, timeline markers and exact entries, with separate exact totals | Adapters measure selected versions or marker fields before copying them | Qualify expiry evidence, as-of selection, predicate scans and remaining navigation allocations |
| Audit | Shared occupancy/time, 10,000 visible matches for exact totals, 64 MiB of authorized source per page including lookahead | PostgreSQL measures projected fields before fetching them and omits hidden snapshots | Qualify predicate scan cost and visibility work under load |
| Import submission | Actual ingress chunks, shared time allowance and 10,000 graph preparation candidates per attempt | JSON decoding precedes the candidate check | Measure and bound scanned bytes and intermediate allocations, including duplicate preparation |
| Export submission | Direct and template submissions share ingress, time and occupancy limits | Saved export submission authorizes the template name and collection before reading stored settings. The actual body and saved settings share a 64 MiB allowance. The worker loads rendering text | Qualify cumulative preparation bytes across repeated physical attempts |

Five fresh API processes per shape measured 10,000-row reads and task submission.
The six small-page reads reached a maximum sampled process RSS increase of
5.73 MiB. A 10,000-collection import reached 36.88 MiB on a matching retry
even though it reused the original task. See the
[per-shape measurements and procedure](performance/api_admission.md#authenticated-request-memory-in-a-fresh-api-process).

H5 remains 10,000 candidates, 64 MiB captured/scanned input and 16 MiB results.
SQL statement counts, response sizes and planner estimates cannot substitute for
actual source accounting. Unsupported or unknown-cost shapes must fail or use an
explicit finite conservative bound in the remaining implementation. Physical
retries remain chargeable. Partial work must never become a complete empty result.

### Packaged replica and recovery test

Run the shared-capacity check against a built server image.

```bash
python3 -I -S tests/python/run.py integration api-admission --image hubuum-server:verify
```

The fixture starts two API replicas on a private PostgreSQL database and gives
one principal the only slot. A database transaction holds the first replica's
history read while the other replica serves readiness and an ordinary collection
read. History requests on the second replica receive the per-principal or
deployment rejection according to their authenticated owner. Releasing the
transaction lets the original read finish and the second replica reuse the slot.
The fixture also disconnects a client during an admitted read and checks that
the slot becomes available after the database work drains.

In a separate read the fixture stops the owning process abruptly. Its charge
survives on the second replica. The fixture stops that replica, applies the
documented operator settlement, and verifies the retained attempt count and a
successful read from a restarted replica.

The fixture takes a history-inclusive backup before changing the policy. After
the crash drill it stops the last replica and restores that older backup into
the same disposable database using the packaged administrator. It checks that
the application incarnation changed and both cumulative charges survived. A
fresh login reads the retained policy revision and original history. That read
adds one attempt and the duration from the retained policy.

Large-row and exact-boundary resource tests, consumer contract qualification
and final integration checks remain open for #521.

## Upgrade

Run migration `2026-11-03-000002_api_request_admission` with migration authority
and refresh runtime function grants before deploying this slice. The migration
creates only control tables/functions; it does not rewrite retained application
data. Rollback requires draining request owners and stopping producers first.
The required storage capability is an incompatible storage-SDK 0.18 change;
update all ten exact SDK dependencies and implement the
[adapter upgrade contract](storage_adapter_sdk.md#upgrading-from-017-to-018).
The integer REST resource IDs and task idempotency contract remain unchanged.
