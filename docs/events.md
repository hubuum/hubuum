# Event And Audit

Hubuum stores one canonical event stream in `events`. Audit reads query that
stream directly, while external delivery fans matching events out through
`event_subscriptions` and `event_deliveries`.

The [lifecycle audit proposal](lifecycle_audit_contract.md) specifies future
tier movement, retrieval and deletion evidence and their separate safe sink
projections. Its catalog entries and routes are not enabled by the proposal.

The event stream is append-only during normal application operation. Domain
changes emit events in the same database transaction as the state change, so an
event exists only if the change commits.

New events can also carry an internal validated OpenTelemetry trace link. It is
not serialized in audit API responses. Fan-out and delivery workers use it as a
span link so delayed work remains connected without persisting baggage or raw
headers. See [Distributed Tracing](tracing.md#propagation-and-crate-boundaries).

New event bodies are constructed as backend-neutral `AuditDocument` values.
The type validates object-shaped snapshots and metadata and owns schema-version
selection: version 1 has no numeric resource revision, while version 2 carries
a positive `revision` in at least one snapshot. Storage adapters add entity and
actor coordinates but do not define a separate document shape.

At the storage boundary, ordinary audited mutations require an explicit actor
context and return a committed receipt identifying that durable event. A
receipt is non-sensitive proof of persistence, not an audit projection; event
snapshots and provenance remain permission-scoped reads. The normative adapter
guarantees and their reusable certification are documented in the
[storage contract](storage_boundary/contract.md).

Audited mutation paths compare the requested state with the stored state before
writing. Requests that would leave domain state unchanged are no-ops: they do
not advance `updated_at` or append lifecycle events. This includes identical
entity updates, moves to the current parent, repeated permission grants or
revocations, repeated service-account disable requests, and membership changes
that do not change effective membership.

The offline deletion-recovery commands emit `lifecycle` audit events for intent,
access restriction, recovery protection, exact hot-copy removal and completion.
These system-only events require an unscoped administrator. They are unavailable
to notification subscriptions, previews, tests and transports. Minimum original
event references and membership survive ordinary audit expiry in protected control
evidence; `hubuum-admin --control-status` exposes that bounded evidence separately.

## Audit Log

Audit readers query the canonical stream with `GET /api/v1/events`. The
endpoint is cursor-paginated and supports the normal pagination headers:

```http
GET /api/v1/events?entity_type=collection&action=created&limit=50&sort=-occurred_at
Authorization: Bearer <token>
```

Use `GET /api/v1/events/{event_uuid}` to open a retained event directly.
It returns the same fields and snapshot redaction as the caller's event list.
The route returns HTTP 404 when the event has expired or the caller lacks
access. Protected lifecycle membership has its own retention window at
`GET /api/v1/events/{event_uuid}/members`.

Supported audit filters are:

| Filter | Meaning |
| ------ | ------- |
| `entity_type` | Event entity type, such as `collection`, `class`, `object`, or `task` |
| `entity_id` | Integer id of the affected entity |
| `lifecycle_name` | Exact lifecycle transition name |
| `operation_id` | Stable lifecycle operation UUID |
| `resource_uuid` | Stable historical resource in committed lifecycle membership |
| `version_uuid` | Stable historical version in committed lifecycle membership |
| `include_relations` | Include direct relation events for a class or object selected by type and id; defaults to `false` |
| `action` | Event action for the entity type, such as `created`, `updated`, or `deleted` |
| `actor_kind` | Immediate actor class: `user`, `worker`, or `system` |
| `actor_user_id` | Principal id for user actors, including service accounts |
| `initiator_user_id` | Root task initiator principal id; legacy task events derive this from their queued event |
| `collection_id` | Collection directly attached to the event |
| `occurred_after` | Lower `occurred_at` bound; accepts RFC 3339 or `YYYY-MM-DD` |
| `occurred_before` | Upper `occurred_at` bound; accepts RFC 3339 or `YYYY-MM-DD` |
| `before_revision` | Positive revision from the pre-mutation entity snapshot |
| `after_revision` | Positive revision from the post-mutation entity snapshot |

On the global event list, supply both historical UUIDs to match a single
resource/version pair. They can identify a removed resource or a purged task's
source. Results include visible canonical events still within ordinary event
retention. The index covers collection warm movement, online expiry and
offline erasure. Online expiry records the historical collection UUID in its
evidence. Its canonical events retain system-only visibility. An unscoped
administrator can filter them even after the collection disappears. A grant on
the original collection alone does not expose them. An online removal with the older batch encoding
matches the original scoped batch. A canonical v1 removal matches the one
version it removed. Copies of unrelated members cannot satisfy a paired filter.

Supported sorts are `id` and `occurred_at`, with `-` for descending order.
For example, `sort=-occurred_at` returns the newest visible events first.

Audit lists, event details and structured audit searches allow 64 MiB of
authorized source data per page, including cursor lookahead. The allowance
covers event fields, identity evidence, principal names and visible snapshots.
A reader who reaches an event through a related collection sees redacted
snapshots. The hidden snapshots consume none of that reader's allowance.
HTTP 413 with `api_capacity_source_bytes` means the selected page exceeded the
allowance. Request fewer events or narrow the filter. A single oversized
visible event can exceed the allowance on its own.

Stop all event writers before applying the audit lookup migration. PostgreSQL
measures existing event fields and snapshots during the migration. Allow time
for that backfill, reconcile runtime grants and then start the matching API
and workers.

Every audit response retains the compatibility fields `actor_user_id` and
`actor_kind` and also includes shared mutation provenance:

```json
{
  "actor_user_id": null,
  "actor_kind": "worker",
  "provenance": {
    "actor": {
      "kind": "worker",
      "principal": null
    },
    "initiator": {
      "principal_id": 1,
      "name": "admin"
    },
    "task_id": 12
  }
}
```

The actor is the principal or server component that performed the immediate
mutation. The initiator is the principal that submitted the root task. Direct
request mutations normally have a user actor and no separate initiator.
Principal names are resolved when a page is read; durable IDs remain present
when a principal has been deleted, while an unavailable name is `null`.
Historical task events that predate stored initiator provenance derive it from
the task's queued event with one bounded query per response page.

Audit visibility is collection-scoped:

- A caller sees collection events only for collections where the caller has
  `ReadAudit`.
- Events that reference related collections in event metadata are visible to a
  caller with `ReadAudit` on one of those related collections.
  Related-collection-only visibility returns the event identity, actor, summary,
  metadata, and schema version, but redacts `before` and `after` snapshots.
  A caller sees snapshots only when they also have direct `ReadAudit` on the
  event's own collection.
- Collection-less events are visible only to unscoped admins.
- Scoped tokens are constrained by both their token scope and the caller's
  underlying permissions.

Task lifecycle history is also stored in `events`. User-facing task reads
should usually use `GET /api/v1/tasks/{task_id}/events`, which applies the task
authorization model and returns task-focused history.

Convenience audit routes are available for common resources. These routes are
thin wrappers around `GET /api/v1/events`, apply the same `ReadAudit` scoping,
and accept the same pagination, actor, initiator, action, collection, and time
filters:

```http
GET /api/v1/collections/12/events
GET /api/v1/classes/34/events
GET /api/v1/classes/34/56/events
GET /api/v1/iam/users/78/events
GET /api/v1/iam/groups/90/events
GET /api/v1/export-templates/11/events
GET /api/v1/remote-targets/22/events
```

The object convenience route verifies that the object belongs to the class in
the path. A mismatched class and object pair returns `404 Not Found` rather than
querying the object through an unrelated class URL.

Use the generic endpoint for relation, permission, token, sink, and
subscription events where the useful identity is often in event metadata rather
than a single resource path.

Class and object audit routes can include their direct relation activity with
`include_relations=true`. The generic endpoint accepts the same option when both
`entity_type=class` or `entity_type=object` and `entity_id` are provided:

```http
GET /api/v1/classes/34/events?include_relations=true
GET /api/v1/classes/34/56/events?include_relations=true
GET /api/v1/events?entity_type=object&entity_id=56&include_relations=true
```

The combined timeline includes the entity's own events and relation events whose
recorded `from` or `to` endpoint matches it, including deleted relations. Each
event retains its canonical event ID, entity type, relation ID, and action; it
appears once per response even if both endpoints match. Class timelines include
class relations, not the relations of their instances. Object timelines include
object relations, not changes to their class relations.

All visibility, snapshot redaction, action, actor, collection, time, and revision
filters still apply. Sorting, cursor pagination, and totals operate on the
combined visible result. In particular, `collection_id` still filters the event's
own collection, so it can exclude relation events scoped only through related
collections. Relation activity does not create extra entity update events or
advance the entity's revision or `updated_at`. Omit the option or set it to
`false` to retain the entity-only view. Invalid booleans, repeated options, and
`true` without a class or object selection return `400 Bad Request`.

## Sinks And Subscriptions

External delivery uses sinks and collection subscriptions:

- Administrators manage global transports through `/api/v1/event-sinks`.
- Collection managers create webhook destinations through
  `POST /api/v1/collections/{collection_id}/event-sinks`. Creation and changes
  require both `ManageEventSubscription` and `ReadAudit`. These destinations
  belong to the collection and continue operating when their creator leaves.
- `GET /api/v1/collections/{collection_id}/event-sinks` lists owned and explicitly
  granted destinations. It requires `ManageEventSubscription`, supports normal
  pagination, and returns `id`, `name`, `kind`, `enabled`, `collection_id`,
  `revision`, and `routing`. It never returns configuration, credentials, URLs,
  or secret aliases. The `routing` values are `fixed`, `webhook_url`,
  `email_recipients`, `valkey_stream`, and `amqp`.
- Managers update or delete owned destinations at
  `/api/v1/collections/{collection_id}/event-sinks/{sink_id}`. Shared destinations
  remain administrator-managed. Delete a destination's subscriptions first.
- Administrators use `PUT` or `DELETE` at
  `/api/v1/event-sinks/{sink_id}/collections/{collection_id}` to grant or revoke
  use of a global sink. `GET /api/v1/event-sinks/{sink_id}/collections` lists
  direct grants. Grants do not inherit through the collection hierarchy, and
  owned sinks cannot be shared with another collection.
- Subscriptions are managed through
  `/api/v1/collections/{collection_id}/event-subscriptions`. Listing and deletion
  require `ManageEventSubscription`; creation and editing also require `ReadAudit`
  and current authority to use the selected sink. Ordinary resource read/write
  permissions alone do not authorize exporting audit events.

For example, a delegated manager can create this collection webhook, then use
its returned ID in a subscription with empty `routing`:

```json
{
  "name": "inventory-changes",
  "kind": "webhook",
  "config": {
    "destination_url": "https://inventory.example/hubuum/events"
  },
  "enabled": true
}
```

Owned webhooks may include their own headers and message templates. They cannot
reference server secret aliases. Destination URLs are redacted in global sink
responses and audit snapshots; collection discovery omits the configuration
entirely. To change a destination, submit a new URL. Global broker and SMTP
transports still require administrator configuration and explicit collection
use grants.

Manual retry accepts only failed or dead deliveries. A revoked grant or a
disabled ordinary destination returns HTTP 403 and leaves the row unchanged.
Test deliveries retain their explicit enabled-state exception. Workers check
grants and configuration revisions again at delivery admission.
Revoked or disabled destinations are not dispatched, including queued retries;
rejected attempts become dead deliveries. Changed configurations are prepared
again. Dispatch admitted before revocation may already be in flight and cannot
be recalled. Related-collection matches retain event metadata but omit `before`
and `after` snapshots, matching audit-read visibility. Subscriptions do not
inherit their creator's personal permission lifetime.

Upgrades preserve grants for existing collection/subscription relationships.
Stop older API and worker binaries before applying the migration. Existing
custom webhooks carrying bearer credentials or static headers must set a fixed
`destination_url` or `url_secret_ref`; routing cannot redirect their credentials.
Old backups without a grant section reconstruct only their existing subscription
relationships; an explicit empty grant section preserves revocations.
Backups containing the new grant section require a server with this update;
older servers reject that section. Keep a pre-upgrade PostgreSQL snapshot for
recovery with older binaries.

A sink describes how to deliver. A subscription describes which events should
be delivered to a sink. The primary subscription filters are `entity_types` and
`actions`; Hubuum validates these against the event catalog and rejects
impossible entity/action pairs at write time. Subscriptions may also include a
`filter` object that narrows matching by stable event-envelope fields before
delivery rows are created.

Supported `filter` fields are:

| Field | Meaning |
| ----- | ------- |
| `collection_ids` | Match events directly attached to one of these collections |
| `related_collection_ids` | Match events whose metadata references one of these related collections |
| `entity_ids` | Match affected entity ids |
| `entity_names` | Match affected entity names exactly |
| `actor_kinds` | Match actor kinds: `user`, `system`, or `worker` |
| `actor_user_ids` | Match actor principal ids |
| `initiator_user_ids` | Match root task initiator principal ids |
| `request_ids` | Match request UUIDs |
| `correlation_ids` | Match correlation ids exactly |
| `task_kinds` | Match recognized task kinds in task-event metadata; missing metadata does not match |
| `subject_principal_ids` | Match affected principal IDs from the event-time subject snapshot |
| `subject_identity_scopes` | Match exact identity scope names from the event-time subject snapshot |
| `subject_is_admin` | Require the recorded administrator status, `true` or `false` |

Each field is optional. Empty and omitted fields match all events for that
dimension. Multiple populated fields are combined with AND; values inside one
field are combined with OR. The filter can only narrow the subscription's
collection-scoped visibility. It cannot deliver unrelated collection events to a
subscription.

An explicit subject predicate requires a recorded subject. Historical events
without subject context do not match, including `subject_is_admin: false`.
Subject ID lists require positive integers; duplicate list values and empty
identity scope names are rejected.

### Successful Login Notifications

`authentication.succeeded` records a completed local or configured external
login. The event and the issued token commit in one transaction, alongside the
existing `token.created` event. Both events attribute the actor to the
authenticated principal. Login does not wait for webhook delivery.

The event has no collection. Audit visibility and system-subscription management
require an unscoped administrator. Its `entity_id` is the principal ID, and
`entity_name` and `metadata.subject` retain the identity at login time:

```json
{
  "subject": {
    "principal_id": 42,
    "name": "alice",
    "kind": "human",
    "identity_scope": "company-directory",
    "authentication_provider_kind": "ldap",
    "is_admin": true
  }
}
```

The actor performs an operation; the subject is the affected principal. They
coincide for login, but subject filters never fall back to actor fields. The
server evaluates administrator status through its configured authorization
backend after authentication and external identity synchronization. This is a
durable snapshot: later promotions, demotions, renames, deletions, or group
changes cannot change matching during delayed fan-out or retries. Provenance
actor names, in contrast, remain resolved at read time.

To notify an existing Slack webhook sink when an administrator logs in:

```http
POST /api/v1/system-event-subscriptions
Content-Type: application/json
```

```json
{
  "name": "admin-logins",
  "sink_id": 123,
  "entity_types": ["authentication"],
  "actions": ["succeeded"],
  "filter": {"subject_is_admin": true},
  "enabled": true
}
```

The existing Slack template can use `summary`, which identifies the principal,
scope, provider, and administrator status. Templates can also use
`event.metadata.subject`. Passwords, credential hashes, bearer tokens, and raw
provider authentication responses are never included. Failed authentication,
failed or rolled-back token issuance, explicit token creation, renewal,
credential reauthentication, bearer validation, and background identity refresh
do not emit successful-login events. An authorization-policy lookup failure
fails token issuance rather than recording an unknown administrator status.

Preview and queued test delivery use the existing sink endpoints; see
[Preview And Test](#preview-and-test). Normal delivery retains the existing
[at-least-once behavior](#delivery-semantics): consumers must deduplicate by
`event_id`. A retry reuses the original event snapshot.

No database migration or historical backfill is needed. The envelope shape and
schema version are unchanged; the catalog and optional filter fields expand.
Upgrade event consumers that reject unknown catalog entries before deploying
this server. **Storage SDK compatibility:** adapters must implement the login
issuance contract, exhaustive catalog matches must handle `Authentication`, and
filter struct literals must include the new fields or use `Default`. Older
servers cannot deserialize the new catalog entry; downgrade only with a
compatible reader or by restoring a pre-upgrade backup. CLI commands for system
subscriptions and subject filters are client follow-up work; the server endpoint
already exists.

Example sink:

```json
{
  "name": "inventory-webhook",
  "kind": "webhook",
  "config": {
    "destination_url": "https://inventory.example/hubuum/events",
    "headers": {
      "X-Integration": "inventory"
    }
  },
  "secret_ref": "inventory_webhook",
  "enabled": true
}
```

Example collection subscription:

```json
{
  "sink_id": 1,
  "name": "collection-lifecycle-to-inventory",
  "description": "Send collection lifecycle events to inventory",
  "entity_types": ["collection"],
  "actions": ["created", "updated", "deleted"],
  "filter": {
    "actor_kinds": ["user"]
  },
  "routing": {
    "url": "https://inventory.example/hubuum/events"
  },
  "enabled": true
}
```

For email sinks, create narrow subscriptions rather than sending every audit
event to human recipients. For example, this subscription sends only failed
task lifecycle events to the configured mailbox. Create it through
`POST /api/v1/system-event-subscriptions`:

```json
{
  "sink_id": 2,
  "name": "task-failures-to-ops",
  "description": "Email ops when tasks fail",
  "entity_types": ["task"],
  "actions": ["failed"],
  "filter": {
    "actor_kinds": ["worker"]
  },
  "routing": {
    "recipients": ["Ops <ops@example.com>"]
  },
  "enabled": true
}
```

Both the sink and the subscription must be enabled for matching events to fan
out to delivery rows. Disabling either one stops new matching deliveries
without deleting historical events or existing delivery rows.

## Webhook Sinks

Webhook delivery is the reference concrete sink. For a setup walkthrough, see
[chat and notification webhooks](webhook_notifications.md). By default, a webhook
subscription posts the event envelope as JSON to the URL in its `routing` object:

```json
{
  "routing": {
    "url": "https://example.com/hubuum/events"
  }
}
```

The request method is always `POST`. Hubuum sends the event UUID in both
`Idempotency-Key` and `X-Hubuum-Event-Id`, and the JSON body includes the same
`event_id` field. Consumers should deduplicate by `event_id`.

Webhook, AMQP, Valkey, and email deliveries all receive the same `provenance`
object shown above. Actor and initiator names are resolved once for each
claimed delivery batch. A deleted principal keeps its durable ID and has a
`null` name when no current or tombstoned principal record can be resolved.

Webhook sink `config` may include static string headers and optional local
delivery limits:

```json
{
  "config": {
    "destination_url": "https://inventory.example/hubuum/events",
    "headers": {
      "X-Integration": "inventory-sync"
    },
    "timeout_ms": 5000,
    "max_response_bytes": 65536,
    "max_request_bytes": 1000000
  },
  "secret_ref": "inventory_webhook"
}
```

When `secret_ref` is set, Hubuum resolves the alias through the selected
[secret source](secret_sources.md) and sends it as a bearer token. With the
default environment source, the example maps to
`HUBUUM_EVENT_SINK_SECRET_INVENTORY_WEBHOOK`.

Webhook HTTP execution uses the shared hardened outbound HTTP layer: HTTPS-only
URLs, embedded credential rejection, DNS resolution and address screening, IP
pinning, redirect refusal, timeout caps, response-size caps, and sensitive
response-header redaction.

Webhook deliveries ignore environment proxy settings (`HTTP_PROXY`, `HTTPS_PROXY`,
`ALL_PROXY`, and their lowercase variants) so proxies cannot bypass the screened
destination. Allow direct HTTPS egress to webhook destinations when configuring
the deployment.

## AMQP Sinks

AMQP delivery is available when Hubuum is built with the `amqp` feature. An
AMQP sink publishes the event envelope as JSON to the exchange in sink
`config`. AMQP event delivery requires TLS, so configure `amqps://` URLs:

```json
{
  "config": {
    "uri": "amqps://publisher:{secret}@rabbitmq.example/%2f",
    "exchange": "hubuum.events",
    "exchange_type": "topic",
    "declare_exchange": true,
    "durable": true,
    "mandatory": true,
    "max_payload_bytes": 1000000
  },
  "secret_ref": "rabbitmq_password"
}
```

When `secret_ref` is set, the AMQP URI must contain `{secret}`. Hubuum resolves
the alias through the selected [secret source](secret_sources.md),
percent-encodes the value for URI userinfo use, and substitutes it into the
URI. The default environment source maps this example to
`HUBUUM_EVENT_SINK_SECRET_RABBITMQ_PASSWORD`.
Literal credentials in sink URIs are rejected; use `{secret}` plus `secret_ref`
instead.

The routing key is always `{entity_type}.{action}`, such as
`collection.created`. Hubuum sets the AMQP `message_id` property to the event
UUID and enables publisher confirms for each delivery attempt. Consumers should
deduplicate by `event_id` or `message_id`.

## Valkey Stream Sinks

Valkey stream delivery is available when Hubuum is built with the `valkey`
feature. Hubuum uses the mature Redis protocol client for this transport, so
the connection URL uses the standard Redis protocol URL form accepted by Redis
and Valkey deployments. Event delivery requires TLS, so configure `rediss://`
URLs.

The subscription `routing` object selects the stream key:

```json
{
  "routing": {
    "stream": "hubuum:events"
  }
}
```

The sink `config` holds the Valkey connection URL and optional stream trim
settings:

```json
{
  "config": {
    "uri": "rediss://default:{secret}@valkey.example/0",
    "max_len": 100000,
    "approximate_trim": true,
    "max_payload_bytes": 1000000,
    "io_timeout_ms": 25000
  },
  "secret_ref": "valkey_password"
}
```

When `secret_ref` is set, the URI must contain `{secret}`. Hubuum resolves the
alias through the selected [secret source](secret_sources.md), percent-encodes
the value for URI userinfo use, and substitutes it into the URI. The default
environment source maps this example to
`HUBUUM_EVENT_SINK_SECRET_VALKEY_PASSWORD`.
Literal credentials in sink URIs are rejected; use `{secret}` plus `secret_ref`
instead. `io_timeout_ms` bounds the Redis protocol connection and socket I/O
for the blocking driver call and defaults to 25,000 ms.

Each `XADD` entry includes discrete fields for `event_id`, `entity_type`,
`entity_name`, `action`, and `actor_kind`, plus the full JSON envelope in the
`payload` field. Consumers should deduplicate by `event_id`.

## Email / SMTP Sinks

Email delivery is available when Hubuum is built with the `email` feature. This
transport is intended for human-facing notifications, while the canonical event
stream remains the source of truth for audit and retry state.

The subscription `routing` object holds the message recipients:

```json
{
  "routing": {
    "recipients": ["Ops <ops@example.com>"],
    "cc": ["audit@example.com"],
    "bcc": ["archive@example.com"]
  }
}
```

`to` is accepted as an alias for `recipients`.

The sink `config` holds the SMTP connection URL, sender, optional reply-to
address, and MiniJinja export templates for the subject and text body:

```json
{
  "config": {
    "uri": "smtps://hubuum:{secret}@smtp.example.com",
    "from": "Hubuum <hubuum@example.com>",
    "reply_to": "noreply@example.com",
    "max_payload_bytes": 1000000,
    "subject_template": "Hubuum {{ entity_type }} {{ action }}: {{ entity_name | default_if_empty(summary) }}",
    "body_template": "{{ summary }}\n\nEvent: {{ event_id }}\nEntity: {{ entity_type }}\nAction: {{ action }}\n"
  },
  "secret_ref": "smtp_password"
}
```

SMTP URLs must use the TLS `smtps://` scheme. Certificate verification uses the
system trust store, including operator-installed private CAs (`SSL_CERT_FILE`
and `SSL_CERT_DIR` on supported Unix platforms). When `secret_ref` is set, the URI
must contain `{secret}`. Hubuum resolves the alias through the selected
[secret source](secret_sources.md), percent-encodes the value for URI userinfo
use, and substitutes it into the URI. The default environment source maps this
example to `HUBUUM_EVENT_SINK_SECRET_SMTP_PASSWORD`.
Literal credentials in sink URIs are rejected; use `{secret}` plus `secret_ref`
instead.

Template context exposes the event envelope fields at the top level, including
`event_id`, `entity_type`, `entity_name`, `action`, `summary`, and
`occurred_at`, and `provenance`. The full envelope is also available as
`event`. Subjects must render to a single non-empty line, and bodies must
render to non-empty text. Webhook `max_request_bytes` and the transport
`max_payload_bytes` settings default to 1,000,000 bytes.

## Delivery Semantics

Delivery is at least once. A successful transport-specific acknowledgement
marks the delivery `succeeded`; transport errors or failed acknowledgements are
retried with backoff until the configured attempt limit, then marked `dead`.
By default, webhooks treat any `2xx` response as successful and retry non-`2xx`
responses. Optional [response policies](#response-and-delivery-policies) can
require an acknowledgement, classify permanent errors, or defer HTTP 429.

Hubuum does not guarantee ordering across events. Consumers that need ordering
should reconcile with `occurred_at` and the internal monotonic `id`, while still
deduplicating by `event_id`.

Operators can inspect delivery rows through `GET /api/v1/event-deliveries` and
`GET /api/v1/event-deliveries/{delivery_id}`. Admins can release a failed or
dead delivery with `POST /api/v1/event-deliveries/{delivery_id}/retry`, or move
a row to the dead-letter state with
`POST /api/v1/event-deliveries/{delivery_id}/dead`.

Delivery workers are configurable and default-disabled:

```text
HUBUUM_EVENT_FANOUT_WORKERS=1
HUBUUM_EVENT_FANOUT_BATCH_SIZE=100
HUBUUM_EVENT_FANOUT_POLL_INTERVAL_MS=5000
HUBUUM_EVENT_FANOUT_LOCK_TIMEOUT_MS=30000
HUBUUM_EVENT_DELIVERY_WORKERS=0
HUBUUM_EVENT_DELIVERY_BATCH_SIZE=100
HUBUUM_EVENT_DELIVERY_POLL_INTERVAL_MS=5000
HUBUUM_EVENT_DELIVERY_LOCK_TIMEOUT_MS=30000
HUBUUM_EVENT_DELIVERY_TRANSPORT_TIMEOUT_MS=25000
HUBUUM_EVENT_DELIVERY_RETRY_BACKOFF_BASE_MS=1000
HUBUUM_EVENT_DELIVERY_RETRY_BACKOFF_MAX_MS=300000
HUBUUM_EVENT_DELIVERY_MAX_ATTEMPTS=10
```

Keep delivery workers at `0` when the deployment uses the audit log only or
when sink credentials are not ready. Set `HUBUUM_EVENT_DELIVERY_WORKERS` above
zero once operators are ready for external transport delivery.
`HUBUUM_EVENT_DELIVERY_TRANSPORT_TIMEOUT_MS` must be less than
`HUBUUM_EVENT_DELIVERY_LOCK_TIMEOUT_MS`. Each worker claims at most
`min(HUBUUM_EVENT_DELIVERY_BATCH_SIZE, 8)` rows, starts them concurrently, and
waits for their acknowledgements before claiming more. Larger batch settings
remain valid upper bounds; claimed deliveries no longer wait through local
execution waves.

Immediately before transport, storage checks the claim token, in-flight status,
and expiry. Expired or replaced claims do not start a send. The remaining lease
is carried as a conservative monotonic deadline, including time spent waiting
for the ownership check. Claim loading, dispatch delays, and the ownership check
reduce the time available to transport. The difference between the lock and
transport timeouts is reserved for recording success or failure (5 seconds with
the defaults). Transport stops at its remaining deadline, and acknowledgment is
bounded by lease expiry. Increase the lock timeout if database latency needs a
larger acknowledgment allowance. No setting values or validation rules changed.

Claim-token fencing still rejects acknowledgments from replaced workers. A
process interruption or lost acknowledgment after a sink accepts an event can
still cause a retry; cancellation cannot undo an external side effect. Consumers
must continue to deduplicate by `event_id` under the at-least-once contract.

Workers use PostgreSQL `LISTEN`/`NOTIFY` for low-latency wakeups across
processes and fall back to the configured poll intervals for eventual progress.
Event writes notify the fan-out channel only after commit, and fan-out notifies
delivery workers when it creates delivery rows. An idle delivery worker also
wakes at the earliest scheduled retry or expired-claim deadline, so retry
backoffs shorter than the safety poll remain effective.

## Operational Health

The admin endpoint `GET /api/v1/event-deliveries/health` returns a delivery
pipeline snapshot for operators and dashboards. It includes:

- Fan-out backlog: undispatched events, in-flight fan-out claims, stale fan-out
  claims, oldest pending age, worker settings, and notification-versus-poll
  wakeup counters.
- Delivery backlog: status counts, retryable failed rows, stale delivery
  claims, oldest due age, worker settings, and notification-versus-poll wakeup
  counters.
- Per-sink and per-subscription delivery counts, stale claims, retryable rows,
  enabled flags, and oldest due age.

Use the fields together to distinguish common failure modes:

- `fanout.pending_events > 0` with rising `oldest_pending_age_seconds` means
  events are being written but fan-out is not keeping up.
- Fan-out `stale_claims > 0` means a worker claimed events but did not clear
  them before the lock expired.
- `delivery.counts.pending` or `delivery.counts.retryable` growing while
  fan-out is clear means delivery workers are not keeping up or are disabled.
- `delivery.stale_claims > 0` means a delivery worker claimed rows and did not
  finish before the lock expired.
- Per-sink `failed`, `dead`, or `retryable` growth with other sinks healthy
  usually points to a sink configuration, credential, endpoint, or broker
  problem.
- Wakeup `notifications_sent` increasing while `notification_wakeups` stays
  flat and backlog only drains on `poll_wakeups` points to worker wakeup
  trouble or missing workers.

Alert thresholds are deployment-specific, but a practical baseline is to page
when fan-out or delivery oldest due age exceeds the poll interval by several
minutes, when stale claims remain non-zero across multiple lock-timeout
windows, or when dead-letter counts grow for a production sink. First confirm
worker counts and lock/poll settings in the health response, then inspect the
affected delivery rows, fix the sink or worker condition, and use the retry
admin action for rows that should be released from `failed` or `dead`.

## Retention And Archival

Event retention purge is available as an operational worker, but is disabled by
default because it deletes audit rows. Enable it only after choosing retention
windows that match the deployment's audit requirements:

```text
HUBUUM_EVENT_RETENTION_PURGE_ENABLED=true
HUBUUM_EVENT_RETENTION_DAYS=365
HUBUUM_EVENT_DELIVERY_RETENTION_DAYS=30
HUBUUM_EVENT_RETENTION_PURGE_INTERVAL_SECONDS=3600
HUBUUM_EVENT_RETENTION_PURGE_BATCH_SIZE=1000
```

The purge path is the only application path allowed to bypass the append-only
`events` trigger. It sets the transaction-local `events.allow_purge` guard
before deleting eligible event rows. Normal `DELETE` statements against
`events` continue to fail.

Worker replicas coordinate claims with a PostgreSQL advisory lock. A claim
transaction persists an immutable batch ID, the exact selected event IDs and
documents, and the bounded terminal-delivery cutoff; it does not delete the
events. Archive I/O then runs outside the database transaction. A completion
transaction locks the same claim, deletes exactly its event IDs, performs the
bounded terminal-delivery cleanup, and records the final counts. A partial
index on terminal delivery age keeps that lookup bounded to its eligible queue.

If archival fails or the process exits, the pending claim and source events
remain durable. The next worker receives the same batch ID and documents.
Archives must therefore be idempotent by batch ID, and completion is also
idempotent. A purge-count mismatch, malformed claimed document, maintenance
transition, or busy coordinator is an error rather than a successful empty
batch.

Events become purge-eligible after `HUBUUM_EVENT_RETENTION_DAYS`, but the purge
will not delete an event while it has active `pending`, `failed`, or
`in_flight` deliveries. Deleting an eligible event cascades to its remaining
delivery rows. Terminal `succeeded` and `dead` delivery rows are also purged
independently after `HUBUUM_EVENT_DELIVERY_RETENTION_DAYS`, using their
`updated_at` timestamp so retention starts when the delivery reaches its
terminal state.

Local file archival is opt-in. Most deployments should export or consume audit
events through the database or event sinks instead of writing container-local
files. Enable local JSON Lines archival only when the configured directory is
durable and access-controlled:

```text
HUBUUM_EVENT_RETENTION_FILE_ARCHIVE_ENABLED=true
HUBUUM_EVENT_RETENTION_ARCHIVE_PATH=/var/lib/hubuum/event-archive
```

Each claim is written atomically to `<batch-uuid>.jsonl`. Every line contains
`retention_batch_id`, `archived_at`, and the full event row, including durable
`initiator_user_id` and `task_id` values. Event `schema_version` is `2` for
revision-aware mutation events; older stored events remain readable as version
`1` with null revision fields. If the final file already exists, the worker
accepts it only after validating its batch ID, line count, and exact event
documents against the claim; any mismatch is fatal.

On Unix, the archive directory is a real non-symlink directory restricted to
mode `0700`. Temporary and final batch files are regular non-symlink files with
mode `0600`. The worker flushes and synchronizes file contents before atomic
rename, then synchronizes the directory entry before acknowledging archival.

## Schema lifecycle and object validation

`class_schema` events record staging, abandonment, activation, work requests,
cancellation, and deletion. Activation metadata binds the old/new revisions,
policy, immediate population effect, revalidation task, and dependent rebuild.
`object_validation` uses `succeeded`, `failed`, and `updated` for committed
valid, mismatched, and not-required findings. Impact failures are advisory and
explicitly carry `compliance_changed: false`.

These events are also audit entries in the canonical stream. Their documents
contain schema/object identities and safe categories, without object values or
raw validator messages. They commit with evidence and checkpoint updates;
rolled-back writes and rejected leases publish neither. The activation event
records immediate pending/not-required effects; per-object findings follow in
bounded batches. See [class schema evolution](schema_evolution.md#events-audit-and-history).

## Operator monitoring

Use the [shared operator package](../observability/README.md) for Grafana dashboards,
Prometheus recording and alerting rules, SLO definitions and response runbooks.
The same assets work with the optional single-host stack, independently managed
Prometheus/Grafana installations, and Prometheus Operator. Pin the package to
your server release and scrape every process directly with deployment labels.

## Configurable Webhook Notifications

The `webhook` sink can send the original event envelope or render a custom JSON
payload. Slack, Mattermost, and notification bridges use this same transport;
there are no provider-specific sink kinds or bot API clients. Events remain raw
facts: no threshold evaluator, aggregation, or alert-state machine is added.
System subscriptions and `task_kinds` filters can select existing failed-backup
events. Metrics alerting systems remain appropriate for queue delay and database
pressure unless a component emits a corresponding raw event.

### Payload Templates And Secrets

Set `config.body_template` to a MiniJinja template that renders valid JSON.
Omitting it preserves the original event envelope. Templates expose the same
bounded event context as email: envelope fields at the top level and the full
original envelope as `event`. Use `tojson` for inserted values so quotes,
newlines, and Unicode remain valid JSON. Templates share the isolated execution
engine with fuel, recursion, context, and output limits. The rendered request
also respects `max_request_bytes` and the global outbound request limit.

The additional context fields `test` and `test_marker` identify test deliveries.
`test_marker` is `[TEST]` followed by a space for tests and an empty string for normal delivery.
Templates choose where to display it; Hubuum does not inject fields into the
receiver's payload. Test sends also carry `X-Hubuum-Delivery-Purpose: test`.

For a destination containing credentials, set `config.url_secret_ref` to an
alias in the configured [secret source](secret_sources.md). Its value must be
the **complete HTTPS URL**. This is independent of the sink's existing
`secret_ref`, which continues to supply a bearer token. Neither credential is
available to templates or previews. A secret-backed destination requires
omitting `routing.url`; subscriptions cannot override that destination.
Without `url_secret_ref`, the subscription's `routing.url` works as before.

HTTPS validation, DNS screening, private-target policy, timeouts, response caps,
and redirect refusal apply equally to literal and secret-backed URLs. Requests
remain JSON `POST`s; templates cannot change transport, headers, or credentials.

### Slack And Mattermost Incoming Webhook Example

Follow [Set Up Chat And Notification Webhooks](webhook_notifications.md) for
provider setup, secret storage, complete sink and subscription requests, and
preview/test delivery. It includes separate Slack and Mattermost instructions,
plus Discord and Apprise bridge recipes.

All examples use `kind: "webhook"`. Keep provider credentials in the secret
source, use `tojson` for dynamic payload values, and select an acknowledgement
policy matching the destination. No provider-specific sink or bot client is
required.

### Response And Delivery Policies

Without `config.response`, webhooks retain their existing behavior: every 2xx
is successful and every other HTTP status retries with backoff. Response rules
are optional and declarative:

| Field | Meaning |
| ----- | ------- |
| `success_statuses` | Explicit successful 2xx statuses; omitted or empty accepts all 2xx |
| `retry_statuses` | Non-success 3xx/4xx/5xx statuses to retry; omitted retries all failures, while an empty list makes all HTTP failures permanent |
| `rate_limit` | When true, HTTP 429 defers without consuming failure attempts, taking precedence over `retry_statuses`; defaults to false |
| `body` | Optional acknowledgement check, applied only after a successful status |

For `body`, use `{"kind":"text_equals","value":"ok"}` to compare trimmed
response text, or `{"kind":"json_equals","pointer":"/ok","value":true}`
to compare a JSON value using an RFC 6901 pointer. A missing value, invalid JSON,
or failed comparison is a permanent failure. Response bodies that reach the
configured capture limit cannot be safely checked for truncation and retry
instead. Status errors and failed acknowledgements never include response
contents or destination URLs. These rules do not interpret provider error names.

When `rate_limit` is enabled, valid `Retry-After` delta seconds or HTTP dates
control the cooldown; invalid or absent values use 60 seconds. Transport failures
remain retryable. Permanent failures dead-letter immediately. All sinks remain
unlimited unless `delivery_policy.min_interval_ms` is configured. Values range
from 1 to 86,400,000 milliseconds; `null` disables configured spacing.

The persisted schedule is shared across workers and subscriptions using a sink.
It spaces sends without dropping or aggregating events. Deferred deliveries stay
pending with `deferred_reason` (`configured_rate` or `provider_rate`) and
`next_attempt_at`, without consuming failure attempts. Separate sinks do not
share their schedules, even if they target the same external channel.

Delivery remains at least once: a received request followed by a lost
acknowledgement can produce a duplicate. Custom payloads may include `event_id`
for receiver deduplication; `X-Hubuum-Event-Id` always identifies the source event.
Normal deliveries keep the event UUID as `Idempotency-Key`. Queued tests use
`{event_uuid}-test-{delivery_id}`, stable across retries and distinct for each
test, so tests cannot suppress normal sends at receivers using that header.

### Preview And Test

Administrators can preview or enqueue a webhook test using an existing event
UUID and saved subscription. Preview resolves no secrets and performs no HTTP
request; it returns only the JSON payload and sink kind:

```http
POST /api/v1/event-sinks/3/preview
Content-Type: application/json

{"subscription_id": 7, "event_id": "00000000-0000-4000-8000-000000000001"}
```

Use `/api/v1/event-sinks/3/test` with the same body to enqueue a delivery.
Replace the example identifiers with real saved records. Both verify sink and
event scope. Tests bypass filters and enabled flags for setup but respect
throttling. Preview renders the same test context as delivery. Include
`test_marker` in templates when a visible message label is wanted.

For a collection's warm archive publication or hot-source retirement, the
preview renders a fixed summary, the direct collection UUID, scoped operation
and revision, outcome and counts. It requires the current collection grant and
the protected member recorded when that transition committed. Removing the
grant prevents another preview. The source event must still be retained.
These two lifecycle events support preview only. The test route rejects
lifecycle events and ordinary subscriptions exclude them.

The test route returns `202` with an inspectable delivery and Location header.
The request is audited as `event_sink.invoked`. Repeated tests create separate
`purpose: "test"` records without suppressing normal event delivery. Workers
render using the saved configuration at execution time.

### Upgrade And Rollback

The collection integration update also requires an offline migration:
`2026-10-05-000001_collection_event_sinks`. Stop older APIs and workers before
applying it, reconcile role grants, then start matching binaries. Existing
collection/sink pairs receive direct grants. A binary-only rollback is unsupported
because older versions do not enforce ownership, grants, or fixed destination
credentials. The schema rollback refuses to discard collection-owned sinks;
archive and remove them first. Rolling back removes all explicit grant and
revocation rules. Prefer restoring the pre-upgrade PostgreSQL snapshot and its
matching binaries when recovering the old authorization behavior.

Stop older API and worker processes, apply
`2026-10-01-000001_webhook_notifications`, reconcile database role grants, and
start matching binaries. Mixed old/new workers are unsupported because normal
and test deliveries now use purpose-aware uniqueness.

Binary-only rollback to 0.0.16 is unsupported: its event worker's insert conflict
constraint no longer exists after this migration. Before upgrading, stop all
writers and take a PostgreSQL snapshot, retaining the old binaries and
credentials. For recovery, stop the candidate, restore that snapshot, and start
matching old APIs, workers, and restore executors. Writes after the snapshot
are lost. The single-host updater selects downtime using the candidate's
`hubuum-admin --migration-mode` preflight and leaves old binaries stopped if
migration fails. The updater does not create the required snapshot for you.

Manual schema rollback is a separate, destructive operation. Its guard rejects
enhanced webhook configuration, system subscriptions, rate
policies, and test/deferred deliveries. Archive and remove retained
`event_sink.invoked` audit records and their dependent deliveries with processes
stopped before rollback. Format 7 backups preserve these settings and terminal
delivery history, while transient scheduling resets on restore. Format 6
backups restore legacy defaults. Remove enhanced webhook settings before using
older binaries, which cannot interpret their request or response rules.
