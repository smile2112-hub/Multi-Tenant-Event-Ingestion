# AI-Assisted Engineering Work Log

## Architecture and constraints

Before implementing the main flow, the design selected:

- PostgreSQL as the source of truth, with tenant-owned lead, inbound event,
  qualification, and outbox records carrying explicit `tenant_id`.
- RLS driven by transaction-local `app.current_tenant_id`; Celery receives
  tenant and lead identifiers explicitly and establishes context in each
  database transaction.
- A composite unique constraint and `ON CONFLICT DO NOTHING` for webhook
  idempotency, avoiding a race-prone application-only existence check.
- One transaction for lead, raw inbound event, and qualification intent. A
  second transaction commits qualification and CRM outbox intent together.
- `FOR UPDATE SKIP LOCKED` claims, stable delivery IDs, bounded backoff, and a
  periodic reconciliation scan for stale work.
- The HTTP request verifies raw-body HMAC and persists/enqueues only; LLM and
  CRM calls remain in Celery workers.

This file is being written as the implementation work log. The architecture
notes are reconstructed from the implementation context; no separate
pre-prompt artifact or exported transcript is available here to independently
verify when the design was first recorded.

## Prompt/session record

The implementation was based on the user-provided engineering assessment
(`Pasted text #1`) and the request to implement the project in `Multi-Tenant
Event`. The relevant design constraints were translated into code, tests, and
the architecture report. This environment does not provide an export/share-link for the live assistant
transcript, so this file does not claim to contain a verbatim transcript or a
shareable session URL. Add the official transcript or link if one is available
before repository submission.

## Review findings: generated defects caught during this implementation

These are actual defects in an initial assistant-generated draft from this work,
not claims about external AI products. Corrections were made before completion.

1. **Reconciliation originally queried the RLS-protected outbox without setting
   tenant context.** With the runtime role, the scan could return no tenant rows
   and leave crashed work stuck. The reconciler now enumerates tenant IDs from
   the control plane and opens a transaction with `set_tenant_context` for each
   tenant before selecting and locking outbox rows. The raw-query RLS integration
   assertion demonstrates why an unscoped scan is insufficient; Docker runtime
   validation remains pending.
2. **The first seed draft used API-key hashes that were not derived from
   configuration.** A SHA-256 check exposed the mismatch before the app was
   treated as ready. Migrations now hash the configured tenant API keys, and
   integration helpers read credentials from environment-backed settings.
   Docker test execution remains pending.
3. **The first readiness implementation caught only a narrow set of Celery
   inspection exceptions.** Redis/Celery transport errors outside those classes
   could escape as HTTP 500 instead of reporting `celery: false` and an overall
   503 readiness response. The probe now logs the failure and leaves that check
   false. A readiness unit test injects PostgreSQL, Redis, and Celery failures
   and asserts a 503 with each check false; the live integration test separately
   asserts the healthy response.
4. **The first stale-work recovery draft moved `available_at` 30 seconds into
   the future but enqueued the task immediately.** The worker would see the row
   as not due, acknowledge the task, and the next Beat scan could push the due
   time forward again. Reconciliation now makes recovered rows due immediately
   before enqueueing; the integration test asserts the recovered row is
   immediately eligible. The Docker integration test itself remains unrun here.

The starter also omitted Uvicorn from the mock service's requirements despite
launching it in its Dockerfile. That repository defect was fixed by adding
`uvicorn[standard]`; it is documented separately rather than represented as an
AI-generated defect.

## Follow-up assessment review

The later assessment pass made these focused changes:

- Renamed the local database to `imperion_lead_db` in `.env.example`, tests and
  setup documentation so its name reflects the lead-ingestion domain.
- Rejected blank required lead fields and blank qualification intents, and
  normalized required lead strings before persistence.
- Changed JSON exception logging to include the exception type rather than the
  exception message, which might contain sensitive connection details.
- Added unit coverage for payload validation, Celery safety settings and
  exception-message redaction.
- Added a Docker integration case that leaves a CRM outbox item in a stale
  `PROCESSING` state, then verifies reconciliation eventually dispatches it
  using the same delivery ID.

The current environment has no Python or Docker command, and VS Code has no
registered test controller, so these follow-up tests and a clean Compose boot
could not be run. The project directory also has no independent `.git`
directory; Git resolves to the parent `C:\Users\Uday` repository. Do not
initialize a nested repository as a substitute for preserving the assessment
starter's history.

## Remaining evidence to add

- Export or link the actual assistant session if the assessment portal provides
  that capability.
- Run `docker compose up --build -d` and `docker compose exec api pytest -v` in
  a Docker-enabled environment; paste the unedited test summary and record
  skipped/failed tests and measured latency honestly.
- Place the project in the intended private assessment repository with the
  required starter history and incremental commits.
- Re-review every generated change and ensure you can explain and modify it
  without relying on this assistant.
