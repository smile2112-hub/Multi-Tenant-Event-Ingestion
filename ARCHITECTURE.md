# Architecture and Legacy Audit

## Request and delivery lifecycle

```mermaid
flowchart LR
    Provider -->|raw body + HMAC| API[FastAPI webhook]
    API -->|tenant lookup + signature check| API
    API -->|one transaction: lead + inbound event + QUALIFY outbox| PG[(PostgreSQL / RLS)]
    API -->|tenant ID, lead ID, correlation ID| Redis[(Redis)]
    Redis --> Worker[Celery worker]
    Worker -->|validated output| LLM[Local mock or configured LLM]
    Worker -->|qualification + CRM outbox commit| PG
    Worker -->|stable X-Delivery-ID| CRM[Mock or tenant CRM]
    Beat[Celery Beat reconciliation] -->|claims stale/pending outbox| PG
    Beat --> Redis
```

## Schema and ownership

- `tenants` stores the tenant slug, webhook secret, API-key hash, and CRM URL.
  It is the small control-plane lookup table used to authenticate a slug before
  the request can establish tenant context.
- `leads` has an explicit `tenant_id` and a database unique constraint on
  `(tenant_id, external_lead_id)`.
- `inbound_events` stores the parsed raw webhook object, correlation ID, and
  supplied idempotency key alongside the tenant and lead IDs.
- `qualification_results` has a unique `(tenant_id, lead_id)` constraint and
  database checks for the score range and tier values.
- `outbox_events` stores both `QUALIFY` and `CRM` work, attempts, availability,
  claim time, diagnostics, correlation ID, and the stable unique CRM delivery
  ID. `(tenant_id, lead_id, event_type)` prevents duplicate logical work.

Schema creation is performed by Alembic. Application startup does not call
`metadata.create_all()`. On a fresh local database, a PostgreSQL initialization
script creates separate non-superuser migration and runtime roles from
environment values, then transfers database ownership to the migration role.
The migration grants the runtime role its required access and seeds two
synthetic tenants using secrets from environment configuration.

## Tenant isolation and authorization

The application uses a configured non-superuser database role with
`NOBYPASSRLS`. PostgreSQL RLS is enabled and forced on leads, inbound events,
qualification results, and outbox events. Policies compare `tenant_id` to
`current_setting('app.current_tenant_id', true)`. Each tenant-scoped transaction
sets the value using `set_config(..., true)`, which is transaction-local and is
cleared when the transaction ends. The application sets the context before
every operational-table query, including Celery worker and reconciliation
transactions. A query with no context returns no tenant-owned rows.

Tenant APIs require `X-Tenant-Slug` and `X-Tenant-API-Key`; the supplied key is
SHA-256 hashed and constant-time compared with the stored hash. Webhooks resolve
the slug, verify HMAC-SHA256 over the exact raw body bytes using
`X-Imperion-Signature`, then validate JSON. Missing or invalid signatures
receive 401. Operational reads and replay always set the canonical tenant ID
inside a transaction, and cross-tenant IDs return 404.

Authenticated tenant API operations and correctly signed webhooks use an
atomic Redis sorted-set sliding-window limit, keyed by tenant and operation.
The default is 100 requests per 60 seconds; rejected requests return 429 with a
`Retry-After` header. If Redis is unavailable, the limiter fails closed with
503. Production ingress must additionally limit unauthenticated traffic and
network-level abuse.

`tenants` is the control-plane exception to RLS: a webhook must resolve a slug
before it knows which transaction context to set, and workers need the
tenant-configured CRM URL. Its database grant is read-only for the runtime role;
the API does not expose tenant secrets or configuration in responses or logs.

## Idempotency, state and outbox

The webhook persistence transaction inserts the lead using PostgreSQL
`ON CONFLICT DO NOTHING` against the composite unique constraint, and, only for
the winning insert, persists the inbound event and one `QUALIFY` outbox row.
The handler never calls an LLM or CRM. It enqueues the stable tenant/lead IDs
after commit; if Redis enqueue fails, the committed outbox row remains available
for reconciliation. The database constraint, not a check-then-insert, protects
concurrent duplicate requests.

Lead progression is:

```text
INGESTED -> DISPATCH_PENDING -> DISPATCHED
                         \----> DISPATCH_FAILED
INGESTED ---------------------> FAILED_PERMANENT (invalid/exhausted LLM)
```

Qualification and creation of CRM delivery intent are committed together.
The validated `qualification_results` row represents the assessment's `SCORED`
state. The lead moves directly from `INGESTED` to `DISPATCH_PENDING` in that
same transaction, so the system never commits a scored lead without its durable
CRM intent.
Qualification tasks claim rows with `SELECT ... FOR UPDATE SKIP LOCKED`, pass
only tenant/lead identifiers through Celery, and include the lead's
`source_metadata` in the qualification request. They are idempotent on a unique
qualification result. Synchronous Celery entrypoints reuse a per-process
asyncio event loop for SQLAlchemy's pooled async connections, and broker
publication from async code is moved off the event loop. CRM tasks claim the CRM outbox item in a transaction,
commit the claim before network I/O, and record success or failure in a later
transaction. The stable UUID5-based `X-Delivery-ID` is reused for every send.
This is at-least-once delivery with downstream idempotency, not exactly-once
network delivery.

Transient HTTP 429/502/503/504 responses and transport failures use capped
exponential backoff with jitter. CRM retries are bounded by
`OUTBOX_MAX_ATTEMPTS`; permanent failures are marked for authorized replay.
CRM diagnostics store the response status or transport error type, not the
exception message that could include a credential-bearing URL.
Malformed/schema-invalid LLM responses receive two total validation attempts;
the second request contains a correction instruction. If validation still
fails, safe field/type diagnostics are persisted and the lead and qualification
outbox are marked `FAILED_PERMANENT`.
Celery Beat scans due pending items and stale `PROCESSING` claims. It first
locks eligible rows with `SKIP LOCKED`, makes them immediately due, and then
enqueues outside the transaction. Repeated scheduling while a broker is delayed
is safe because worker claims are the mutual-exclusion boundary. A crash during CRM
network I/O may cause a resend, so the deterministic delivery ID is required.

To identify permanent failures, an operator can use the tenant-authenticated
`GET /v1/leads?status=DISPATCH_FAILED` endpoint to locate affected leads. For
attempt counts and diagnostics, query the outbox using the non-superuser
runtime role and set tenant context in the same transaction:

```sql
\set tenant_id '11111111-1111-4111-8111-111111111111'
BEGIN;
SELECT set_config('app.current_tenant_id', :'tenant_id', true);
SELECT lead_id, event_type, status, attempt_count, available_at, last_error
FROM outbox_events
WHERE status = 'FAILED_PERMANENT'
ORDER BY updated_at DESC;
COMMIT;
```

The UUID above is the seeded local Tenant A; use the corresponding tenant ID
when inspecting another tenant's rows.

An authorized tenant can then request replay through
`POST /v1/leads/{lead_id}/replay`. The event retains its deterministic delivery
ID so the downstream CRM can deduplicate retries.

## Logging and readiness

The JSON formatter emits timestamp, level, correlation ID, tenant ID, lead ID,
and stable event name; both FastAPI and Celery configure it. The request
correlation ID is generated when absent and propagated through the qualification
task and CRM headers. Secrets, raw payloads, and authorization headers are not
logged. `/health/ready` checks PostgreSQL, Redis, and Celery worker ping
responses; `/health` is only a liveness endpoint.

## Legacy module audit

The starter's `app/services/legacy_processor.py` was read in full and retained
as the compatibility adapter called by the webhook route.

| Original defect | Impact | Correction | Evidence |
|---|---|---|---|
| Existing-lead lookup filtered only by `external_lead_id`, not `tenant_id`. | One tenant could update another tenant's lead when IDs collided; lookups also depended on application filtering. | The adapter establishes tenant context through its caller and the database uniqueness/lookup is explicitly tenant-scoped. RLS independently filters operational rows. | The integration suite checks cross-tenant fetch/list/replay and raw queries without context. |
| The existence check followed by insert had no database conflict handling. | Concurrent duplicate webhooks could create duplicate leads or leak an integrity error. | PostgreSQL composite uniqueness plus `INSERT ... ON CONFLICT DO NOTHING`; a single inserted lead creates one inbound event and qualification outbox row. | The 50-request concurrent integration test asserts one lead and one of each logical outbox job. |
| `requests.post` ran synchronously inside an `async def` function. | Blocking I/O held the async event loop and made request latency depend on CRM availability. | The compatibility adapter only persists and records durable qualification intent; async CRM I/O moved to the Celery outbox worker. | Webhook handler has no CRM call; integration test measures webhook response latency while worker delivery proceeds separately. |
| Lead commit occurred before CRM delivery; failures were swallowed, and the return object still said `forwarded: True`. | A crash or CRM outage silently lost delivery intent and exposed a false success result. | Qualification and CRM intent are persisted in the outbox; attempts and diagnostics are durable and recovery/replay are explicit. | Mock CRM returns two 503 responses before success; the live integration test waits for eventual `DISPATCHED`. |
| Accessing `lead.notes` after commit could trigger async lazy loading outside a safe awaited ORM operation. | This can raise `MissingGreenlet` or issue unexpected database I/O during serialization. | The legacy adapter no longer traverses lazy relationships or performs network serialization. | Code review of the corrected adapter; the live webhook integration exercises its persistence path. |
| The broad CRM exception handler logged the exception text and gave no persisted delivery state. | Error messages could contain sensitive URL/provider details, while operators had no durable retry diagnostics. | Delivery exceptions are classified in the worker, stored in the tenant-scoped outbox, and logs contain identifiers and stable event names only. | The CRM recovery integration path and outbox state assertions cover retry and final status. |

`forwarded` remains in the adapter's compatibility return shape but is always
false because delivery is asynchronous; current route callers use `created` and
`lead_id`, not the legacy synchronous-forwarding result.
The original adapter also serialized `lead.notes`. The starter had a note ORM
relationship but no webhook field, note writer, or note endpoint. Notes are not
part of the required lead contract, so no unsupported note persistence was
added; the adapter's function name and core result keys remain compatible while
CRM payload construction now belongs to the worker.

## Verification scope

The project has Docker-backed integration tests, but no Docker executable was
available in the implementation environment. Therefore no container boot,
integration result, or measured latency is asserted here. Run the commands in
the README and append the real output before submission.
