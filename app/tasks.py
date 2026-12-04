import asyncio
import logging
import random
import threading
from collections.abc import Coroutine
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID, uuid5, NAMESPACE_URL

import httpx
from celery import shared_task
from celery.signals import worker_process_shutdown, worker_shutdown
from sqlalchemy import or_, select

from app.config import settings
from app.db import SessionFactory, engine, set_tenant_context
from app.models import Lead, OutboxEvent, QualificationResult, Tenant
from app.services.qualification import InvalidLLMOutput, TransientLLMError, qualify

logger = logging.getLogger(__name__)
_worker_loop: asyncio.AbstractEventLoop | None = None
_worker_loop_lock = threading.Lock()


def _run_worker_coroutine(coroutine: Coroutine[Any, Any, Any]) -> Any:
    """Reuse a worker-process loop because pooled async DB connections are loop-bound."""
    global _worker_loop
    with _worker_loop_lock:
        if _worker_loop is None or _worker_loop.is_closed():
            _worker_loop = asyncio.new_event_loop()
        return _worker_loop.run_until_complete(coroutine)


def _close_worker_loop(**kwargs: Any) -> None:
    """Dispose pooled async connections on their owning loop before worker shutdown."""
    global _worker_loop
    with _worker_loop_lock:
        if _worker_loop is None:
            return
        try:
            if not _worker_loop.is_closed():
                _worker_loop.run_until_complete(engine.dispose())
                _worker_loop.close()
        finally:
            _worker_loop = None


worker_process_shutdown.connect(_close_worker_loop, weak=False)
worker_shutdown.connect(_close_worker_loop, weak=False)


def _retry_delay(attempt: int) -> int:
    """Apply capped exponential backoff with a small random spread."""
    return min(300, 2 ** min(attempt, 8)) + random.randint(0, 3)


@shared_task(name="app.tasks.qualify_lead")
def qualify_lead(tenant_id: str, lead_id: str, correlation_id: str) -> None:
    """Celery entrypoint carrying identifiers instead of ORM objects or payloads."""
    _run_worker_coroutine(_qualify_lead(UUID(tenant_id), UUID(lead_id), correlation_id))


async def _qualify_lead(tenant_id: UUID, lead_id: UUID, correlation_id: str) -> None:
    """Claim work, call the LLM outside the claim transaction, then commit results."""
    async with SessionFactory() as session:
        async with session.begin():
            await set_tenant_context(session, tenant_id)
            job = await session.scalar(
                select(OutboxEvent)
                .where(
                    OutboxEvent.tenant_id == tenant_id,
                    OutboxEvent.lead_id == lead_id,
                    OutboxEvent.event_type == "QUALIFY",
                    OutboxEvent.status == "PENDING",
                    OutboxEvent.available_at <= datetime.now(timezone.utc),
                )
                .with_for_update(skip_locked=True)
            )
            if job is None:
                return
            job.status = "PROCESSING"
            job.locked_at = datetime.now(timezone.utc)
            job.attempt_count += 1
            lead = await session.scalar(
                select(Lead).where(Lead.id == lead_id, Lead.tenant_id == tenant_id)
            )
            if lead is None:
                job.status = "FAILED_PERMANENT"
                job.last_error = "Lead disappeared before qualification"
                return
            result = await session.scalar(
                select(QualificationResult).where(
                    QualificationResult.tenant_id == tenant_id,
                    QualificationResult.lead_id == lead_id,
                )
            )
            if result is not None:
                job.status = "DISPATCHED"
                job.locked_at = None
                return
            lead_payload = {
                "lead_id": str(lead.id),
                "name": lead.name,
                "company": lead.company,
                "email": lead.email,
                "message": lead.message,
                "source_metadata": lead.source_metadata,
            }
            job_id = job.id
            attempt = job.attempt_count

    try:
        qualification = await qualify(lead_payload)
    except TransientLLMError as exc:
        delay = _retry_delay(attempt)
        async with SessionFactory() as session:
            async with session.begin():
                await set_tenant_context(session, tenant_id)
                job = await session.get(OutboxEvent, job_id)
                lead = await session.get(Lead, lead_id)
                if job:
                    exhausted = attempt >= settings.OUTBOX_MAX_ATTEMPTS
                    job.status = "FAILED_PERMANENT" if exhausted else "PENDING"
                    job.locked_at = None
                    job.last_error = str(exc)[:2000]
                    if not exhausted:
                        job.available_at = datetime.now(timezone.utc) + timedelta(
                            seconds=delay
                        )
                else:
                    exhausted = True
                if exhausted and lead:
                    lead.status = "FAILED_PERMANENT"
        if not exhausted:
            await asyncio.to_thread(
                qualify_lead.apply_async,
                args=[str(tenant_id), str(lead_id), correlation_id],
                countdown=delay,
                headers={"correlation_id": correlation_id},
            )
        return
    except InvalidLLMOutput as exc:
        async with SessionFactory() as session:
            async with session.begin():
                await set_tenant_context(session, tenant_id)
                job = await session.get(OutboxEvent, job_id)
                lead = await session.get(Lead, lead_id)
                if job:
                    job.status = "FAILED_PERMANENT"
                    job.locked_at = None
                    job.last_error = str(exc)[:2000]
                if lead:
                    lead.status = "FAILED_PERMANENT"
        logger.error(
            "Qualification failed validation",
            extra={
                "event": "qualification_failed_permanent",
                "correlation_id": correlation_id,
                "tenant_id": str(tenant_id),
                "lead_id": str(lead_id),
            },
        )
        return

    async with SessionFactory() as session:
        async with session.begin():
            await set_tenant_context(session, tenant_id)
            job = await session.get(OutboxEvent, job_id)
            lead = await session.get(Lead, lead_id)
            if job is None or lead is None:
                raise RuntimeError("Claimed qualification records disappeared")
            existing = await session.scalar(
                select(QualificationResult).where(
                    QualificationResult.tenant_id == tenant_id,
                    QualificationResult.lead_id == lead_id,
                )
            )
            if existing is None:
                session.add(
                    QualificationResult(
                        tenant_id=tenant_id,
                        lead_id=lead_id,
                        score=qualification.score,
                        tier=qualification.tier,
                        intent_category=qualification.intent_category,
                        reasoning=qualification.reasoning,
                    )
                )
            lead.status = "DISPATCH_PENDING"
            job.status = "DISPATCHED"
            job.locked_at = None
            delivery_id = str(uuid5(NAMESPACE_URL, f"imperion:{tenant_id}:{lead_id}:crm"))
            crm_job = await session.scalar(
                select(OutboxEvent).where(
                    OutboxEvent.tenant_id == tenant_id,
                    OutboxEvent.lead_id == lead_id,
                    OutboxEvent.event_type == "CRM",
                )
            )
            if crm_job is None:
                session.add(
                    OutboxEvent(
                        tenant_id=tenant_id,
                        lead_id=lead_id,
                        event_type="CRM",
                        delivery_id=delivery_id,
                        status="PENDING",
                        correlation_id=correlation_id,
                    )
                )
    await asyncio.to_thread(
        dispatch_lead.apply_async,
        args=[str(tenant_id), str(lead_id)],
        headers={"correlation_id": correlation_id},
    )
    logger.info(
        "Lead qualification committed",
        extra={
            "event": "lead_qualified",
            "correlation_id": correlation_id,
            "tenant_id": str(tenant_id),
            "lead_id": str(lead_id),
        },
    )


@shared_task(name="app.tasks.dispatch_lead")
def dispatch_lead(tenant_id: str, lead_id: str) -> None:
    """Celery entrypoint for one durable CRM outbox item."""
    _run_worker_coroutine(_dispatch_lead(UUID(tenant_id), UUID(lead_id)))


async def _dispatch_lead(tenant_id: UUID, lead_id: UUID) -> None:
    """Commit a delivery claim before HTTP I/O so stale work can be recovered."""
    async with SessionFactory() as session:
        async with session.begin():
            await set_tenant_context(session, tenant_id)
            event = await session.scalar(
                select(OutboxEvent)
                .where(
                    OutboxEvent.tenant_id == tenant_id,
                    OutboxEvent.lead_id == lead_id,
                    OutboxEvent.event_type == "CRM",
                    OutboxEvent.status == "PENDING",
                    OutboxEvent.available_at <= datetime.now(timezone.utc),
                )
                .with_for_update(skip_locked=True)
            )
            if event is None:
                return
            event.status = "PROCESSING"
            event.locked_at = datetime.now(timezone.utc)
            event.attempt_count += 1
            attempt = event.attempt_count
            delivery_id = event.delivery_id
            correlation_id = event.correlation_id
            lead = await session.scalar(
                select(Lead).where(Lead.id == lead_id, Lead.tenant_id == tenant_id)
            )
            qualification = await session.scalar(
                select(QualificationResult).where(
                    QualificationResult.tenant_id == tenant_id,
                    QualificationResult.lead_id == lead_id,
                )
            )
            tenant = await session.scalar(select(Tenant).where(Tenant.id == tenant_id))
            if lead is None or qualification is None or tenant is None:
                event.status = "FAILED_PERMANENT"
                event.locked_at = None
                event.last_error = "Lead, qualification, or tenant configuration missing"
                return
            if not delivery_id:
                event.status = "FAILED_PERMANENT"
                event.locked_at = None
                event.last_error = "CRM delivery identifier is missing"
                return
            target_url = tenant.crm_webhook_url
            body = {
                "lead_id": str(lead.id),
                "external_lead_id": lead.external_lead_id,
                "tenant_id": str(tenant_id),
                "name": lead.name,
                "company": lead.company,
                "email": lead.email,
                "message": lead.message,
                "qualification": {
                    "score": qualification.score,
                    "tier": qualification.tier,
                    "intent_category": qualification.intent_category,
                    "reasoning": qualification.reasoning,
                },
            }
            event_id = event.id

    retryable = False
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            response = await client.post(
                target_url,
                json=body,
                headers={
                    "X-Delivery-ID": delivery_id or "",
                    "X-Correlation-ID": correlation_id,
                },
            )
        duplicate_acknowledged = response.status_code == 409
        if response.status_code in {429, 502, 503, 504}:
            retryable = True
        if not duplicate_acknowledged:
            response.raise_for_status()
    except httpx.HTTPStatusError as exc:
        retryable = exc.response.status_code in {429, 502, 503, 504}
        error = f"CRM returned HTTP {exc.response.status_code}"
    except httpx.TransportError as exc:
        retryable = True
        error = f"CRM transport error ({type(exc).__name__})"
    except httpx.InvalidURL:
        error = "CRM URL is invalid"
    except RuntimeError as exc:
        error = f"CRM processing error ({type(exc).__name__})"
    else:
        error = None

    if error is not None:
        delay = _retry_delay(attempt)
        permanent = not retryable or attempt >= settings.OUTBOX_MAX_ATTEMPTS
        async with SessionFactory() as session:
            async with session.begin():
                await set_tenant_context(session, tenant_id)
                event = await session.get(OutboxEvent, event_id)
                lead = await session.get(Lead, lead_id)
                if event:
                    event.status = "FAILED_PERMANENT" if permanent else "PENDING"
                    event.locked_at = None
                    event.last_error = str(error)[:2000]
                    if not permanent:
                        event.available_at = datetime.now(timezone.utc) + timedelta(
                            seconds=delay
                        )
                if lead and permanent:
                    lead.status = "DISPATCH_FAILED"
        logger.warning(
            "CRM delivery failed",
            extra={
                "event": "crm_delivery_failed",
                "correlation_id": correlation_id,
                "tenant_id": str(tenant_id),
                "lead_id": str(lead_id),
            },
        )
        if not permanent:
            await asyncio.to_thread(
                dispatch_lead.apply_async,
                args=[str(tenant_id), str(lead_id)],
                countdown=delay,
                headers={"correlation_id": correlation_id},
            )
        return

    async with SessionFactory() as session:
        async with session.begin():
            await set_tenant_context(session, tenant_id)
            event = await session.get(OutboxEvent, event_id)
            lead = await session.get(Lead, lead_id)
            if event:
                event.status = "DISPATCHED"
                event.locked_at = None
                event.last_error = None
            if lead:
                lead.status = "DISPATCHED"
    logger.info(
        "CRM delivery acknowledged",
        extra={
            "event": "crm_delivery_dispatched",
            "correlation_id": correlation_id,
            "tenant_id": str(tenant_id),
            "lead_id": str(lead_id),
        },
    )


@shared_task(name="app.tasks.reconcile_outbox")
def reconcile_outbox() -> int:
    """Celery Beat entrypoint that returns the number of items re-enqueued."""
    return _run_worker_coroutine(_reconcile_outbox())


async def _reconcile_outbox() -> int:
    """Requeue due or stale outbox rows under each tenant's RLS context."""
    now = datetime.now(timezone.utc)
    stale_before = now - timedelta(seconds=settings.OUTBOX_STALE_SECONDS)
    pending: list[tuple[str, str, str, str]] = []
    async with SessionFactory() as session:
        tenants = (await session.execute(select(Tenant.id))).scalars().all()
    for tenant_id in tenants:
        async with SessionFactory() as session:
            async with session.begin():
                await set_tenant_context(session, tenant_id)
                candidates = (
                    await session.execute(
                        select(OutboxEvent)
                        .where(
                            or_(
                                (
                                    (OutboxEvent.status == "PENDING")
                                    & (OutboxEvent.available_at <= now)
                                ),
                                (
                                    (OutboxEvent.status == "PROCESSING")
                                    & (OutboxEvent.locked_at < stale_before)
                                ),
                            )
                        )
                        .order_by(OutboxEvent.created_at)
                        .limit(max(1, 100 - len(pending)))
                        .with_for_update(skip_locked=True)
                    )
                ).scalars().all()
                for event in candidates:
                    event.status = "PENDING"
                    event.locked_at = None
                    event.available_at = now
                    pending.append(
                        (
                            str(event.tenant_id),
                            str(event.lead_id),
                            event.event_type,
                            event.correlation_id,
                        )
                    )
                if len(pending) >= 100:
                    break
    for tenant_id, lead_id, event_type, correlation_id in pending:
        if event_type == "QUALIFY":
            await asyncio.to_thread(
                qualify_lead.apply_async,
                args=[tenant_id, lead_id, correlation_id],
                headers={"correlation_id": correlation_id},
            )
        elif event_type == "CRM":
            await asyncio.to_thread(
                dispatch_lead.apply_async,
                args=[tenant_id, lead_id],
                headers={"correlation_id": correlation_id},
            )
    return len(pending)
