# Multi-Tenant Event Ingestion and CRM Sync

FastAPI receives authenticated lead webhooks, PostgreSQL stores the lead and
qualification intent in one transaction, Celery/Redis runs qualification and CRM
delivery, and PostgreSQL RLS applies tenant isolation to operational records.
The default integrations are local mock services; no external LLM credential is
required.

## Prerequisites

- Docker Desktop with the Compose plugin.
- Python 3.11+ for host-side tooling or tests.
- Ports 5432, 6379, 8000, and 8001 available.

## Local environment setup

The example supplies conspicuously local-only credentials so a clean local
stack needs no manual database edits or paid service credentials. These values
are not production secrets and must never be reused outside loopback-only local
development. For any shared or deployed environment, replace them with
independently generated secrets held in the platform's secret manager.

PowerShell:

```powershell
Copy-Item .env.example .env
```

Bash:

```sh
cp .env.example .env
```

`.env` is ignored by Git. `.env.example` contains only safe, explicitly
local-development values. Do not copy production credentials into this local
file or commit `.env`.

The included Compose stack creates and uses its own local PostgreSQL database
named `imperion_lead_db`; it does not reuse credentials from a separately
installed PostgreSQL server. Inside Compose, the API connects to the database
at `postgres:5432`. `localhost:5432` is the published address for tools running
on the host. The example uses separate bootstrap, migration, and runtime roles;
replace these local-only values before using any shared environment.

## Build and boot the local stack

```powershell
docker compose up --build -d
docker compose ps
docker compose logs -f api worker beat
```

The published ports bind to `127.0.0.1`; do not expose this development stack
directly to an untrusted network.

On a fresh data volume, PostgreSQL's initialization script creates separate
non-superuser migration and runtime roles from environment values, then
transfers database ownership to the migration role. Alembic creates the schema,
enables RLS, seeds the configured synthetic local tenants, and grants the
runtime role its required privileges. Application startup does not call
`metadata.create_all()`.

To apply pending migrations later:

```powershell
docker compose exec api alembic upgrade head
```

If upgrading a previously initialized local database that predates the role
bootstrap, provision the migration and runtime roles and required ownership
using the database administrator and your `.env` values. Do not delete or reset
a data volume to work around a role or migration issue.

## Install dependencies and run tests

For host-side development:

```powershell
python -m pip install -r requirements.txt
```

The integration tests call the running API over local HTTP and use live
PostgreSQL, Redis, Celery, and mock HTTP services. They do not mock the API,
PostgreSQL, or Redis.

```powershell
docker compose exec api pytest -v
```

To also print the measured mean webhook-edge latency:

```powershell
docker compose exec api pytest -v -s
```

The suite covers missing/invalid signatures, 50 concurrent duplicate webhooks
started within 200 ms, tenant-scoped reads/replay and RLS context cleanup,
malformed LLM correction and permanent failure, transient LLM retry, stale
outbox recovery including a crashed CRM claim, tenant rate limiting, dependency
readiness, CRM retry and measured local HTTP webhook latency from the API
container to its loopback interface. The concurrency test asserts one lead, one
qualification outbox item, one LLM call and one accepted CRM delivery. Tests use
synthetic data and can leave rows in the local database.

The clean-start verification sequence is:

```sh
cp .env.example .env
docker compose up --build -d
docker compose exec api pytest -v
```

On Windows PowerShell, use `Copy-Item .env.example .env` for the first command.
The API container applies Alembic migrations before starting.

**Previously recorded validation:** on Windows with Python 3.15.2,
`python -m pytest -q tests/unit` passed 16 unit tests, and
`python -m pytest --collect-only -q` collected 28 tests (16 unit, 12 Docker
integration). Python compilation, offline Alembic SQL rendering, and
`git diff --check` also passed at that time. These results predate the added
Celery configuration unit test, payload validation tests and stale CRM recovery
integration test. Docker and Python were unavailable in the
current environment, so that test and the updated suite were not run here.
Container startup and webhook latency are not claimed as passing; record the
live-service output and measured latency before submission.

If you already initialized a local PostgreSQL volume using an earlier database
name, changing `POSTGRES_DB` in `.env` does not rename or create a database in
that existing volume. Provision the new database and roles using the
administrator before running migrations; do not delete the volume to work
around the mismatch.

## Send a sample webhook

After copying `.env.example` to `.env`, this PowerShell snippet signs the exact
bytes it sends.
It reads secrets from the ignored local file and does not print them:

```powershell
@'
import hashlib
import hmac
import json
import os

import httpx
from dotenv import load_dotenv

load_dotenv()
payload = {
    "external_lead_id": "sample-001",
    "name": "Example Lead",
    "company": "Example Co",
    "email": "lead@example.invalid",
    "message": "Please send product pricing.",
    "source_metadata": {"source": "manual"},
}
body = json.dumps(payload, separators=(",", ":")).encode()
signature = hmac.new(
    os.environ["TENANT_A_WEBHOOK_SECRET"].encode(), body, hashlib.sha256
).hexdigest()
response = httpx.post(
    f"http://localhost:8000/v1/webhooks/{os.environ['TENANT_A_SLUG']}/leads",
    content=body,
    headers={
        "X-Imperion-Signature": signature,
        "X-Idempotency-Key": "sample-001",
        "X-Correlation-ID": "sample-correlation-001",
    },
    timeout=10,
)
print(response.status_code, response.json())
'@ | python -
```

The first request returns `202 Accepted`; a duplicate returns `200 OK`.
Qualification and CRM delivery happen asynchronously. The CRM mock returns two
`503` responses for each new delivery ID, injects occasional random latency
spikes, and then acknowledges the same ID. Outbound requests use stable
`X-Delivery-ID` and propagated `X-Correlation-ID` headers.

Tenant API requests use `X-Tenant-Slug` and `X-Tenant-API-Key`, read from `.env`.
The key is never included in example source or logs. Failed CRM delivery replay
is available at `POST /v1/leads/{lead_id}/replay`.

## Configuration

Required local values and optional integrations are listed in `.env.example`.
Settings are validated at startup; placeholder secrets and undersized tenant or
database secrets are rejected without printing their values. Database URLs are
assembled from individual environment variables using SQLAlchemy's URL builder.
The runtime role is non-superuser and has `NOBYPASSRLS`; migrations use the
separate database owner account.

Set both `LLM_API_URL` and `OPENAI_API_KEY` to use a compatible structured-output
endpoint. If neither is configured, the deterministic local LLM mock is used.
Do not put credentials inside service URLs.

## Platform-neutral production deployment

No hosting platform was specified, so no provider-specific deployment files are
included. Before deployment:

1. Use managed PostgreSQL and Redis on private networks, and provision separate
   migration and non-superuser runtime roles. Keep RLS enabled and do not grant
   `BYPASSRLS` to the application role.
2. Set the required variables through the platform's secret manager or protected
   environment settings. Do not deploy the example's local-only values or
   depend on a local `.env` file.
3. Build the image with `docker compose build` or the platform's container
   builder. Apply Alembic migrations as a release step using the migration
   identity.
4. Run the API, Celery worker, and Celery Beat as separate processes/services.
   The API command is `uvicorn app.main:app --host 0.0.0.0 --port 8000`; do not
   enable reload mode in production.
5. Terminate HTTPS at the ingress and apply IP/network-level rate limiting
   there as well as the application's Redis-backed per-tenant limit. This API
   has no browser frontend or CORS configuration.
6. After deployment, verify `GET /health/ready`, inspect worker/Beat logs, and
   run a synthetic signed webhook through the deployed ingress.

The application defaults to a Redis-backed limit of 100 authenticated requests
per tenant per 60-second sliding window. Configure
`TENANT_RATE_LIMIT_REQUESTS` and `TENANT_RATE_LIMIT_WINDOW_SECONDS` for the
service's expected traffic. Ingress rate limiting is still needed for
unauthenticated traffic and network-level abuse.

**Readiness label:** the project has local-development configuration, but its
clean Docker startup and integration suite have not been verified here. It is
**not deployment-ready or deployment-verified** until the clean-start flow,
production secret provisioning, ingress/network controls and a target-platform
deployment have been completed and verified.

See [ARCHITECTURE.md](./ARCHITECTURE.md) for tenant isolation, transaction
boundaries, recovery, and the legacy audit. See [AI_WORKFLOW.md](./AI_WORKFLOW.md)
for the implementation work log and review findings.
See [CODE_GUIDE.md](./CODE_GUIDE.md) for the function map, focused test commands,
and steps for safely extending the implementation.
