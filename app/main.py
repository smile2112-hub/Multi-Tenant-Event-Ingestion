import asyncio
import hashlib
import hmac
import json
import logging
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated
from uuid import UUID

import redis.asyncio as redis
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, Response
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.celery_app import celery
from app.config import settings
from app.db import SessionFactory, session_dependency, set_tenant_context
from app.logging_config import configure_logging
from app.models import Lead, OutboxEvent, QualificationResult, Tenant
from app.rate_limiting import close_rate_limit_client, enforce_tenant_rate_limit
from app.schemas import LeadPayload, LeadResponse, WebhookResponse
from app.services.legacy_processor import process_legacy_lead_forward
from app.tasks import qualify_lead, dispatch_lead

configure_logging()
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    """Release the shared rate-limit Redis pool when the API process exits."""
    try:
        yield
    finally:
        await close_rate_limit_client()


app = FastAPI(
    title="Imperion Lead Ingestion & Qualification API",
    version="1.0.0",
    lifespan=lifespan,
)


@app.middleware("http")
async def correlation_middleware(request: Request, call_next):
    """Bound caller-provided trace IDs and create one when the header is unusable."""
    supplied = request.headers.get("X-Correlation-ID", "")
    correlation_id = supplied[:128] if supplied and supplied.isprintable() else str(uuid.uuid4())
    request.state.correlation_id = correlation_id
    response = await call_next(request)
    response.headers["X-Correlation-ID"] = correlation_id
    return response


async def get_tenant(
    request: Request,
    x_tenant_slug: Annotated[str | None, Header(alias="X-Tenant-Slug")] = None,
    x_tenant_api_key: Annotated[str | None, Header(alias="X-Tenant-API-Key")] = None,
) -> Tenant:
    """Authenticate tenant API access using a constant-time comparison of key hashes."""
    if not x_tenant_slug or not x_tenant_api_key:
        raise HTTPException(status_code=401, detail="Invalid tenant credentials")
    async with SessionFactory() as session:
        tenant = await session.scalar(select(Tenant).where(Tenant.slug == x_tenant_slug))
    if tenant is None:
        raise HTTPException(status_code=401, detail="Invalid tenant credentials")
    supplied_hash = hashlib.sha256(x_tenant_api_key.encode()).hexdigest()
    if not hmac.compare_digest(supplied_hash, tenant.api_key_hash):
        raise HTTPException(status_code=401, detail="Invalid tenant credentials")
    await enforce_tenant_rate_limit(
        tenant.id,
        "tenant-api",
        correlation_id=getattr(request.state, "correlation_id", None),
    )
    return tenant


async def get_webhook_tenant(tenant_slug: str) -> Tenant:
    """Resolve the control-plane tenant before tenant-scoped RLS context is available."""
    async with SessionFactory() as session:
        tenant = await session.scalar(select(Tenant).where(Tenant.slug == tenant_slug))
    if tenant is None:
        raise HTTPException(status_code=404, detail="Unknown tenant")
    return tenant


@app.get("/health")
async def health() -> dict[str, str]:
    """Report process liveness without checking external dependencies."""
    return {"status": "alive"}


@app.get("/health/ready")
async def readiness() -> dict[str, str]:
    """Probe PostgreSQL, Redis, and at least one responsive Celery worker."""
    checks: dict[str, bool] = {"postgres": False, "redis": False, "celery": False}
    try:
        async with SessionFactory() as session:
            await session.execute(select(1))
        checks["postgres"] = True
    except Exception:
        logger.exception("PostgreSQL readiness check failed", extra={"event": "readiness_failed"})
    redis_client = redis.from_url(settings.redis_url)
    try:
        checks["redis"] = bool(await redis_client.ping())
    except Exception:
        logger.exception("Redis readiness check failed", extra={"event": "readiness_failed"})
    finally:
        await redis_client.aclose()
    try:
        replies = await asyncio.to_thread(celery.control.inspect(timeout=1).ping)
        checks["celery"] = bool(replies)
    except Exception:
        logger.exception("Celery readiness check failed", extra={"event": "readiness_failed"})
    if not all(checks.values()):
        raise HTTPException(status_code=503, detail={"status": "not_ready", "checks": checks})
    return {"status": "ready", **{key: "ok" for key in checks}}


@app.post(
    "/v1/webhooks/{tenant_slug}/leads",
    response_model=WebhookResponse,
    status_code=202,
)
async def ingest_webhook(
    tenant_slug: str,
    request: Request,
    response: Response,
    x_imperion_signature: Annotated[
        str | None, Header(alias="X-Imperion-Signature")
    ] = None,
    x_idempotency_key: Annotated[
        str | None, Header(alias="X-Idempotency-Key")
    ] = None,
) -> WebhookResponse:
    """Verify raw-body HMAC, persist lead plus outbox intent, then enqueue after commit."""
    tenant = await get_webhook_tenant(tenant_slug)
    raw_body = await request.body()
    if not x_imperion_signature:
        raise HTTPException(status_code=401, detail="Invalid signature")
    supplied_signature = x_imperion_signature.removeprefix("sha256=")
    expected_signature = hmac.new(
        tenant.webhook_secret.encode(), raw_body, hashlib.sha256
    ).hexdigest()
    if not hmac.compare_digest(expected_signature, supplied_signature):
        raise HTTPException(status_code=401, detail="Invalid signature")
    await enforce_tenant_rate_limit(
        tenant.id,
        "webhook",
        correlation_id=request.state.correlation_id,
    )
    idempotency_key = (x_idempotency_key or "").strip()
    if not idempotency_key or len(idempotency_key) > 255:
        raise HTTPException(status_code=400, detail="X-Idempotency-Key is required")
    try:
        raw_payload = json.loads(raw_body)
        payload = LeadPayload.model_validate(raw_payload)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail="Invalid lead payload") from exc

    correlation_id = request.state.correlation_id
    async with SessionFactory() as session:
        async with session.begin():
            await set_tenant_context(session, tenant.id)
            try:
                result = await process_legacy_lead_forward(
                    session,
                    tenant.id,
                    payload.model_dump(),
                    correlation_id=correlation_id,
                    idempotency_key=idempotency_key,
                )
            except ValueError as exc:
                raise HTTPException(status_code=422, detail=str(exc)) from exc

    if result["created"]:
        try:
            await asyncio.to_thread(
                qualify_lead.apply_async,
                args=[str(tenant.id), result["lead_id"], correlation_id],
                headers={"correlation_id": correlation_id},
            )
        except Exception:
            logger.exception(
                "Qualification enqueue deferred to outbox reconciliation",
                extra={
                    "event": "qualification_enqueue_deferred",
                    "correlation_id": correlation_id,
                    "tenant_id": str(tenant.id),
                    "lead_id": result["lead_id"],
                },
            )
    else:
        response.status_code = 200
    logger.info(
        "Webhook accepted",
        extra={
            "event": "webhook_accepted",
            "correlation_id": correlation_id,
            "tenant_id": str(tenant.id),
            "lead_id": result["lead_id"],
        },
    )
    return WebhookResponse(
        lead_id=UUID(result["lead_id"]),
        status="INGESTED",
        duplicate=not result["created"],
        correlation_id=correlation_id,
    )


@app.get("/v1/leads", response_model=list[LeadResponse])
async def list_leads(
    tenant: Annotated[Tenant, Depends(get_tenant)],
    session: Annotated[AsyncSession, Depends(session_dependency)],
    status: str | None = None,
    tier: str | None = None,
    offset: int = Query(default=0, ge=0),
    limit: int = Query(default=50, ge=1, le=100),
) -> list[LeadResponse]:
    """List only the authenticated tenant's leads under transaction-local RLS scope."""
    async with session.begin():
        await set_tenant_context(session, tenant.id)
        statement = (
            select(Lead, QualificationResult)
            .outerjoin(
                QualificationResult,
                (QualificationResult.lead_id == Lead.id)
                & (QualificationResult.tenant_id == tenant.id),
            )
            .where(Lead.tenant_id == tenant.id)
        )
        if status:
            statement = statement.where(Lead.status == status)
        if tier:
            statement = statement.where(QualificationResult.tier == tier.upper())
        rows = (
            await session.execute(
                statement.order_by(Lead.created_at.desc(), Lead.id).offset(offset).limit(limit)
            )
        ).all()
    return [
        LeadResponse(
            id=lead.id,
            external_lead_id=lead.external_lead_id,
            name=lead.name,
            company=lead.company,
            email=lead.email,
            message=lead.message,
            status=lead.status,
            tier=qualification.tier if qualification else None,
            score=qualification.score if qualification else None,
        )
        for lead, qualification in rows
    ]


@app.get("/v1/leads/{lead_id}", response_model=LeadResponse)
async def get_lead(
    lead_id: UUID,
    tenant: Annotated[Tenant, Depends(get_tenant)],
    session: Annotated[AsyncSession, Depends(session_dependency)],
) -> LeadResponse:
    """Return a lead only when it belongs to the authenticated tenant."""
    async with session.begin():
        await set_tenant_context(session, tenant.id)
        row = (
            await session.execute(
                select(Lead, QualificationResult)
                .outerjoin(
                    QualificationResult,
                    (QualificationResult.lead_id == Lead.id)
                    & (QualificationResult.tenant_id == tenant.id),
                )
                .where(Lead.id == lead_id, Lead.tenant_id == tenant.id)
            )
        ).one_or_none()
    if row is None:
        raise HTTPException(status_code=404, detail="Lead not found")
    lead, qualification = row
    return LeadResponse(
        id=lead.id,
        external_lead_id=lead.external_lead_id,
        name=lead.name,
        company=lead.company,
        email=lead.email,
        message=lead.message,
        status=lead.status,
        tier=qualification.tier if qualification else None,
        score=qualification.score if qualification else None,
    )


@app.post("/v1/leads/{lead_id}/replay", status_code=202)
async def replay_lead(
    lead_id: UUID,
    tenant: Annotated[Tenant, Depends(get_tenant)],
    session: Annotated[AsyncSession, Depends(session_dependency)],
) -> dict[str, str]:
    """Requeue a failed CRM delivery while holding its tenant-scoped row lock."""
    async with session.begin():
        await set_tenant_context(session, tenant.id)
        lead = await session.scalar(
            select(Lead).where(Lead.id == lead_id, Lead.tenant_id == tenant.id)
        )
        if lead is None:
            raise HTTPException(status_code=404, detail="Lead not found")
        event = await session.scalar(
            select(OutboxEvent)
            .where(
                OutboxEvent.tenant_id == tenant.id,
                OutboxEvent.lead_id == lead_id,
                OutboxEvent.event_type == "CRM",
            )
            .with_for_update()
        )
        if event is None or event.status not in {"FAILED_PERMANENT", "DISPATCH_FAILED"}:
            raise HTTPException(status_code=409, detail="Lead has no failed CRM delivery")
        correlation_id = event.correlation_id
        event.status = "PENDING"
        event.attempt_count = 0
        event.available_at = event.created_at
        event.locked_at = None
        event.last_error = None
        lead.status = "DISPATCH_PENDING"
    try:
        await asyncio.to_thread(
            dispatch_lead.apply_async,
            args=[str(tenant.id), str(lead_id)],
            headers={"correlation_id": correlation_id},
        )
    except Exception:
        logger.exception(
            "Replay enqueue deferred to reconciliation",
            extra={
                "event": "crm_replay_enqueue_deferred",
                "correlation_id": correlation_id,
                "tenant_id": str(tenant.id),
                "lead_id": str(lead_id),
            },
        )
    return {"status": "replay_queued", "lead_id": str(lead_id)}
