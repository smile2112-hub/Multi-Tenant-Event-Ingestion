# Code Guide

This guide maps the assessment requirements to the implementation and gives
focused commands for testing and extending each area. Run the Docker commands
from the project root.

## Project tree

```text
Multi-Tenant Event/
|-- app/
|   |-- __init__.py
|   |-- services/
|   |   |-- __init__.py
|   |   |-- legacy_processor.py
|   |   `-- qualification.py
|   |-- celery_app.py
|   |-- config.py
|   |-- db.py
|   |-- logging_config.py
|   |-- main.py
|   |-- models.py
|   |-- rate_limiting.py
|   |-- schemas.py
|   `-- tasks.py
|-- alembic/
|   |-- env.py
|   |-- script.py.mako
|   `-- versions/0001_initial_schema_rls.py
|-- db/create_db_roles.sql
|-- mock_services/
|   |-- Dockerfile
|   |-- main.py
|   `-- requirements.txt
|-- tests/
|   |-- unit/
|   |   |-- test_config.py
|   |   |-- test_logging_config.py
|   |   |-- test_qualification.py
|   |   |-- test_rate_limiting.py
|   |   |-- test_readiness.py
|   |   |-- test_schemas.py
|   |   `-- test_worker_loop.py
|   |-- __init__.py
|   |-- conftest.py
|   `-- test_integration.py
|-- .dockerignore
|-- .env.example
|-- .gitignore
|-- AI_WORKFLOW.md
|-- ARCHITECTURE.md
|-- CODE_GUIDE.md
|-- alembic.ini
|-- Dockerfile
|-- docker-compose.yml
|-- pytest.ini
|-- README.md
`-- requirements.txt
```

## Application function map

### Webhook and tenant API: `app/main.py`

| Function or route | Responsibility | Focused verification |
|---|---|---|
| `correlation_middleware` | Reuse a safe incoming correlation ID or create one; return it on the response. | `docker compose exec api pytest -v tests/test_integration.py::test_concurrent_duplicate_webhooks_are_durable_and_single_dispatch` |
| `get_tenant` | Authenticate `X-Tenant-Slug` and `X-Tenant-API-Key`, then enforce the tenant API rate limit. | `docker compose exec api pytest -v tests/unit/test_readiness.py::test_missing_tenant_credentials_are_unauthorized` |
| `get_webhook_tenant` | Resolve the tenant control-plane record before verifying the webhook signature. | `docker compose exec api pytest -v tests/test_integration.py::test_missing_signature_is_rejected` |
| `health` | Report process liveness only. | `curl.exe http://localhost:8000/health` |
| `readiness` | Check PostgreSQL, Redis and a responsive Celery worker. | `docker compose exec api pytest -v tests/test_integration.py::test_readiness_checks_live_dependencies` |
| `ingest_webhook` | Verify raw-body HMAC; validate and persist the lead plus qualification intent; enqueue after commit. | `docker compose exec api pytest -v tests/test_integration.py::test_invalid_signature_is_rejected tests/test_integration.py::test_concurrent_duplicate_webhooks_are_durable_and_single_dispatch` |
| `list_leads` | Return paginated leads, filtered by status or qualification tier, inside tenant RLS context. | `docker compose exec api pytest -v tests/test_integration.py::test_tenant_isolation_in_api_and_rls` |
| `get_lead` | Fetch a tenant-owned lead; return 404 for missing or cross-tenant IDs. | `docker compose exec api pytest -v tests/test_integration.py::test_tenant_isolation_in_api_and_rls` |
| `replay_lead` | Reset a failed CRM outbox item and enqueue it for delivery, scoped to the authenticated tenant. | `docker compose exec api pytest -v tests/test_integration.py::test_failed_crm_delivery_can_be_replayed_with_same_delivery_id` |

### Persistence, validation and configuration

| Function or type | Responsibility | Where to test or change |
|---|---|---|
| `process_legacy_lead_forward` (`app/services/legacy_processor.py`) | Preserve the legacy call shape while atomically inserting a tenant-scoped lead, inbound event and `QUALIFY` outbox item. | Change ingestion persistence here; run the webhook concurrency integration test. |
| `set_tenant_context` (`app/db.py`) | Set transaction-local PostgreSQL RLS context for API and worker queries. | Run `docker compose exec api pytest -v tests/test_integration.py::test_transaction_local_tenant_context_clears_between_transactions`. |
| `session_dependency` (`app/db.py`) | Create and close a request-scoped async database session. | Keep route session lifecycle changes here. |
| `LeadPayload`, `QualificationOutput`, `LeadResponse`, `WebhookResponse` (`app/schemas.py`) | Define validated input and API/LLM response shapes. | Change payload or LLM fields here; run `python -m pytest -q tests/unit/test_schemas.py tests/unit/test_qualification.py`. |
| `Settings.validate_secrets`, `database_url`, `migration_database_url`, `redis_url` (`app/config.py`) | Validate environment settings and build database/broker configuration. | Change configuration here and in `.env.example`; run `python -m pytest -q tests/unit/test_config.py`. |
| `Tenant`, `Lead`, `InboundEvent`, `QualificationResult`, `OutboxEvent` (`app/models.py`) | Define ORM entities, ownership and database constraints. | For schema changes, update the model and create an Alembic migration; do not use `metadata.create_all()`. |
| `upgrade`, `downgrade` (`alembic/versions/0001_initial_schema_rls.py`) | Create the schema, constraints, RLS policies, runtime grants and local tenant seeds. | Migration commands are in the change workflow below. |

### Background qualification and CRM delivery

| Function | Responsibility | Focused verification |
|---|---|---|
| `qualify` (`app/services/qualification.py`) | Call the configured LLM or local mock, validate `QualificationOutput`, and correct one invalid response. | `docker compose exec api pytest -v tests/test_integration.py::test_malformed_llm_output_is_corrected tests/test_integration.py::test_malformed_llm_output_is_bounded_and_dead_lettered` |
| `_run_worker_coroutine` (`app/tasks.py`) | Reuse the worker process event loop for async database work. | `python -m pytest -q tests/unit/test_worker_loop.py` |
| `_retry_delay` (`app/tasks.py`) | Calculate capped exponential retry delay with jitter. | Changes should be exercised through the transient LLM or CRM integration tests. |
| `qualify_lead`, `_qualify_lead` (`app/tasks.py`) | Claim qualification work, call the LLM outside the claim transaction, then commit the result and CRM intent. | `docker compose exec api pytest -v tests/test_integration.py::test_transient_llm_failures_are_retried_to_success` |
| `dispatch_lead`, `_dispatch_lead` (`app/tasks.py`) | Claim a CRM outbox item, send it with a stable delivery ID, and persist success or retry state. | `docker compose exec api pytest -v tests/test_integration.py::test_failed_crm_delivery_can_be_replayed_with_same_delivery_id tests/test_integration.py::test_concurrent_duplicate_webhooks_are_durable_and_single_dispatch` |
| `reconcile_outbox`, `_reconcile_outbox` (`app/tasks.py`) | Reset due or stale outbox work under each tenant's RLS context and enqueue it. | `docker compose exec api pytest -v tests/test_integration.py::test_reconciliation_requeues_stale_claim tests/test_integration.py::test_reconciliation_recovers_crashed_crm_delivery` |
| `get_rate_limit_client`, `close_rate_limit_client`, `enforce_tenant_rate_limit` (`app/rate_limiting.py`) | Reuse Redis connections and enforce a fail-closed sliding-window tenant limit. | `python -m pytest -q tests/unit/test_rate_limiting.py`; live Redis test: `docker compose exec api pytest -v tests/test_integration.py::test_tenant_rate_limit_uses_live_redis_and_returns_retry_after`. |
| `configure_logging`, `JsonFormatter.format` (`app/logging_config.py`) | Emit JSON logs with stable trace fields and exception type only, not exception messages that could contain secrets. | `python -m pytest -q tests/unit/test_logging_config.py` |
| `configure_celery_logging` and Celery configuration (`app/celery_app.py`) | Apply shared JSON logging, JSON-only task serialization, late acknowledgements, explicit task limits and Beat schedule. | `python -m pytest -q tests/unit/test_worker_loop.py`; inspect `docker compose logs worker beat` for runtime checks. |

## Common change workflow

### Add or change a webhook field

1. Update `LeadPayload` in `app/schemas.py`.
2. Update persistence in `app/services/legacy_processor.py` and the `Lead`
   model if the field is stored.
3. If the database shape changes, add an Alembic migration and update
   `ARCHITECTURE.md`.
4. Add or adjust a focused test, then run:

```powershell
python -m pytest -q tests/unit
docker compose exec api pytest -v tests/test_integration.py::test_concurrent_duplicate_webhooks_are_durable_and_single_dispatch
```

### Change qualification or retry behavior

Update `QualificationOutput` or `qualify` for LLM contract changes. Update
`_qualify_lead` and `_retry_delay` in `app/tasks.py` only when changing durable
task state or retry scheduling. Run:

```powershell
python -m pytest -q tests/unit/test_schemas.py tests/unit/test_qualification.py tests/unit/test_worker_loop.py
docker compose exec api pytest -v tests/test_integration.py::test_malformed_llm_output_is_corrected tests/test_integration.py::test_transient_llm_failures_are_retried_to_success
```

### Change database schema or tenant isolation

Update the ORM model, add a new revision, review the generated migration, and
apply it using the migration role:

```powershell
docker compose exec api alembic revision --autogenerate -m "describe the schema change"
docker compose exec api alembic upgrade head
docker compose exec api pytest -v tests/test_integration.py::test_tenant_isolation_in_api_and_rls tests/test_integration.py::test_transaction_local_tenant_context_clears_between_transactions
```

Do not edit an already-applied migration to change a deployed schema. Keep RLS
enabled for operational tables and set tenant context inside the same
transaction as each tenant-scoped query.

### Change CRM delivery or recovery

Update `_dispatch_lead` for delivery behavior and `_reconcile_outbox` for
recovery behavior. Keep the delivery ID stable for retries and replay. Run:

```powershell
docker compose exec api pytest -v tests/test_integration.py::test_failed_crm_delivery_can_be_replayed_with_same_delivery_id tests/test_integration.py::test_reconciliation_requeues_stale_claim
docker compose exec api pytest -v tests/test_integration.py::test_reconciliation_recovers_crashed_crm_delivery
```

### Run the complete local checks

```powershell
python -m pytest -q tests/unit
docker compose up --build -d
docker compose exec api pytest -v
docker compose logs api worker beat
```

The unit tests do not require the Docker services. Integration tests require the
running PostgreSQL, Redis, API, Celery worker, Beat and mock services. Record the
actual output and any skipped tests when reporting validation; collection alone
does not prove an integration test passed.
