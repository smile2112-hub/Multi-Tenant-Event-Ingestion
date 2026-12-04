import asyncio
import time
from datetime import datetime, timedelta, timezone
from uuid import UUID, uuid4

import httpx
import pytest
import pytest_asyncio
import redis.asyncio as redis
from sqlalchemy import func, select, text

from app.config import settings
from app.db import SessionFactory, engine, set_tenant_context
from app.models import Lead, OutboxEvent, QualificationResult
from app.rate_limiting import close_rate_limit_client, enforce_tenant_rate_limit
from app.tasks import _reconcile_outbox
from tests.conftest import build_payload, tenant_headers, webhook_body, webhook_headers


TENANT_A_ID = UUID("11111111-1111-4111-8111-111111111111")
TENANT_B_ID = UUID("22222222-2222-4222-8222-222222222222")
TENANT_A_SLUG = settings.TENANT_A_SLUG
TENANT_B_SLUG = settings.TENANT_B_SLUG


@pytest_asyncio.fixture(autouse=True)
async def clear_rate_limit_state():
    """Keep live integration tests independent of previous test-run counters."""
    await close_rate_limit_client()
    client = redis.from_url(settings.redis_url)
    try:
        async for key in client.scan_iter(match="rate-limit:*"):
            await client.delete(key)
    finally:
        await client.aclose()
    yield
    await close_rate_limit_client()


async def mock_stats(path: str) -> dict[str, int]:
    """Read counters from the live mock service running in Compose."""
    async with httpx.AsyncClient() as client:
        response = await client.get(f"http://mock_services:8001{path}")
        response.raise_for_status()
        return response.json()


async def wait_for_status(tenant_id: UUID, lead_id: UUID, expected: str) -> None:
    """Poll through tenant-scoped SQL until a worker reaches the expected state."""
    for _ in range(120):
        async with SessionFactory() as session:
            async with session.begin():
                await set_tenant_context(session, tenant_id)
                status = await session.scalar(
                    select(Lead.status).where(Lead.id == lead_id)
                )
        if status == expected:
            return
        await asyncio.sleep(0.25)
    raise AssertionError(f"Lead {lead_id} did not reach {expected}")


@pytest.mark.asyncio
async def test_invalid_signature_is_rejected(client):
    payload = build_payload()
    headers = webhook_headers(payload)
    headers["X-Imperion-Signature"] = "0" * 64
    response = await client.post(
        f"/v1/webhooks/{TENANT_A_SLUG}/leads",
        content=webhook_body(payload),
        headers=headers,
    )
    assert response.status_code == 401


@pytest.mark.asyncio
async def test_missing_signature_is_rejected(client):
    payload = build_payload()
    response = await client.post(
        f"/v1/webhooks/{TENANT_A_SLUG}/leads",
        content=webhook_body(payload),
        headers={"X-Idempotency-Key": "missing-signature"},
    )
    assert response.status_code == 401


@pytest.mark.asyncio
async def test_concurrent_duplicate_webhooks_are_durable_and_single_dispatch(client):
    payload = build_payload()
    headers = webhook_headers(payload, idempotency_key="same-delivery")
    llm_before = (await mock_stats("/mock-llm/stats"))["calls"]
    crm_before = (await mock_stats("/mock-crm/stats"))["accepted_deliveries"]
    burst_started = time.perf_counter()
    request_started: list[float] = []

    async def send_one():
        started = time.perf_counter()
        request_started.append(started)
        result = await client.post(
            f"/v1/webhooks/{TENANT_A_SLUG}/leads",
            content=webhook_body(payload),
            headers=headers,
        )
        return result, (time.perf_counter() - started) * 1000

    requests = await asyncio.gather(*[send_one() for _ in range(50)])
    burst_duration_ms = (time.perf_counter() - burst_started) * 1000
    responses = [result for result, _ in requests]
    mean_edge_ms = sum(duration for _, duration in requests) / len(requests)

    assert (max(request_started) - min(request_started)) * 1000 < 200
    assert all(response.status_code in {200, 202} for response in responses)
    lead_ids = {response.json()["lead_id"] for response in responses}
    assert len(lead_ids) == 1
    assert mean_edge_ms < 50, f"mean local request latency was {mean_edge_ms:.2f}ms"
    print(
        f"50 concurrent webhooks: burst {burst_duration_ms:.2f}ms, "
        f"mean edge {mean_edge_ms:.2f}ms"
    )
    lead_id = UUID(next(iter(lead_ids)))
    await wait_for_status(TENANT_A_ID, lead_id, "DISPATCHED")

    async with SessionFactory() as session:
        async with session.begin():
            await set_tenant_context(session, TENANT_A_ID)
            leads = await session.scalar(
                select(func.count()).select_from(Lead).where(Lead.id == lead_id)
            )
            qualification_jobs = await session.scalar(
                select(func.count())
                .select_from(OutboxEvent)
                .where(
                    OutboxEvent.lead_id == lead_id,
                    OutboxEvent.event_type == "QUALIFY",
                )
            )
            crm_jobs = await session.scalar(
                select(func.count())
                .select_from(OutboxEvent)
                .where(OutboxEvent.lead_id == lead_id, OutboxEvent.event_type == "CRM")
            )
            crm_attempts = await session.scalar(
                select(OutboxEvent.attempt_count).where(
                    OutboxEvent.lead_id == lead_id,
                    OutboxEvent.event_type == "CRM",
                )
            )
    llm_after = (await mock_stats("/mock-llm/stats"))["calls"]
    crm_after = (await mock_stats("/mock-crm/stats"))["accepted_deliveries"]
    assert (leads, qualification_jobs, crm_jobs) == (1, 1, 1)
    assert crm_attempts >= 3
    assert llm_after - llm_before == 1
    assert crm_after - crm_before == 1


@pytest.mark.asyncio
async def test_tenant_rate_limit_uses_live_redis_and_returns_retry_after(monkeypatch):
    from fastapi import HTTPException

    from app.config import settings

    tenant_id = uuid4()
    monkeypatch.setattr(settings, "TENANT_RATE_LIMIT_REQUESTS", 2)
    monkeypatch.setattr(settings, "TENANT_RATE_LIMIT_WINDOW_SECONDS", 60)

    await enforce_tenant_rate_limit(tenant_id, "integration-test")
    await enforce_tenant_rate_limit(tenant_id, "integration-test")
    with pytest.raises(HTTPException) as error:
        await enforce_tenant_rate_limit(tenant_id, "integration-test")

    assert error.value.status_code == 429
    assert int(error.value.headers["Retry-After"]) > 0


@pytest.mark.asyncio
async def test_transient_llm_failures_are_retried_to_success(client):
    payload = build_payload("TRIGGER_TRANSIENT_LLM")
    before = (await mock_stats("/mock-llm/stats"))["calls"]
    response = await client.post(
        f"/v1/webhooks/{TENANT_A_SLUG}/leads",
        content=webhook_body(payload),
        headers=webhook_headers(payload),
    )
    assert response.status_code == 202
    lead_id = UUID(response.json()["lead_id"])
    await wait_for_status(TENANT_A_ID, lead_id, "DISPATCHED")
    after = (await mock_stats("/mock-llm/stats"))["calls"]
    assert after - before == 3


@pytest.mark.asyncio
async def test_tenant_isolation_in_api_and_rls(client):
    payload = build_payload()
    response = await client.post(
        f"/v1/webhooks/{TENANT_B_SLUG}/leads",
        content=webhook_body(payload),
        headers=webhook_headers(payload, TENANT_B_SLUG),
    )
    assert response.status_code == 202
    lead_id = response.json()["lead_id"]
    await wait_for_status(TENANT_B_ID, UUID(lead_id), "DISPATCHED")

    listed = await client.get("/v1/leads", headers=tenant_headers(TENANT_A_SLUG))
    assert listed.status_code == 200
    assert all(item["id"] != lead_id for item in listed.json())

    fetched = await client.get(
        f"/v1/leads/{lead_id}", headers=tenant_headers(TENANT_A_SLUG)
    )
    replayed = await client.post(
        f"/v1/leads/{lead_id}/replay", headers=tenant_headers(TENANT_A_SLUG)
    )
    assert fetched.status_code == 404
    assert replayed.status_code == 404

    async with SessionFactory() as session:
        async with session.begin():
            invisible = await session.scalar(
                select(func.count())
                .select_from(Lead)
                .where(Lead.tenant_id == TENANT_B_ID)
            )
    assert invisible == 0


@pytest.mark.asyncio
async def test_transaction_local_tenant_context_clears_between_transactions():
    lead = Lead(
        tenant_id=TENANT_B_ID,
        external_lead_id=f"context-{uuid4()}",
        name="Context fixture",
        company="Example",
        email="context@example.invalid",
        message="tenant context reuse test",
        status="INGESTED",
        source_metadata={"source": "pytest"},
    )
    async with SessionFactory() as session:
        async with session.begin():
            await set_tenant_context(session, TENANT_B_ID)
            session.add(lead)
            await session.flush()
            lead_id = lead.id

    async with engine.connect() as connection:
        async with connection.begin():
            await connection.execute(
                text("SELECT set_config('app.current_tenant_id', :tenant_id, true)"),
                {"tenant_id": str(TENANT_B_ID)},
            )
            visible = await connection.scalar(
                text("SELECT count(*) FROM leads WHERE id = :lead_id"),
                {"lead_id": lead_id},
            )
        async with connection.begin():
            unscoped = await connection.scalar(
                text("SELECT count(*) FROM leads WHERE id = :lead_id"),
                {"lead_id": lead_id},
            )

    assert visible == 1
    assert unscoped == 0


@pytest.mark.asyncio
async def test_failed_crm_delivery_can_be_replayed_with_same_delivery_id(client):
    lead = Lead(
        tenant_id=TENANT_A_ID,
        external_lead_id=f"replay-{uuid4()}",
        name="Replay fixture",
        company="Example",
        email="replay@example.invalid",
        message="replay test",
        status="DISPATCH_FAILED",
        source_metadata={"source": "pytest"},
    )
    delivery_id = f"replay-{uuid4()}"
    async with SessionFactory() as session:
        async with session.begin():
            await set_tenant_context(session, TENANT_A_ID)
            session.add(lead)
            await session.flush()
            lead_id = lead.id
            session.add(
                QualificationResult(
                    tenant_id=TENANT_A_ID,
                    lead_id=lead_id,
                    score=75,
                    tier="WARM",
                    intent_category="replay_test",
                    reasoning="Replay fixture result.",
                )
            )
            session.add(
                OutboxEvent(
                    tenant_id=TENANT_A_ID,
                    lead_id=lead_id,
                    event_type="CRM",
                    delivery_id=delivery_id,
                    status="FAILED_PERMANENT",
                    attempt_count=8,
                    correlation_id="replay-test",
                )
            )

    response = await client.post(
        f"/v1/leads/{lead_id}/replay",
        headers=tenant_headers(TENANT_A_SLUG),
    )
    assert response.status_code == 202
    await wait_for_status(TENANT_A_ID, lead_id, "DISPATCHED")
    async with SessionFactory() as session:
        async with session.begin():
            await set_tenant_context(session, TENANT_A_ID)
            event = await session.scalar(
                select(OutboxEvent).where(
                    OutboxEvent.tenant_id == TENANT_A_ID,
                    OutboxEvent.lead_id == lead_id,
                    OutboxEvent.event_type == "CRM",
                )
            )
            assert event is not None
            assert event.delivery_id == delivery_id
            assert event.status == "DISPATCHED"
            assert event.attempt_count >= 3


@pytest.mark.asyncio
async def test_malformed_llm_output_is_bounded_and_dead_lettered(client):
    payload = build_payload("TRIGGER_PERSISTENT_MALFORMED_JSON")
    before = (await mock_stats("/mock-llm/stats"))["calls"]
    response = await client.post(
        f"/v1/webhooks/{TENANT_A_SLUG}/leads",
        content=webhook_body(payload),
        headers=webhook_headers(payload),
    )
    assert response.status_code == 202
    lead_id = UUID(response.json()["lead_id"])
    await wait_for_status(TENANT_A_ID, lead_id, "FAILED_PERMANENT")
    after = (await mock_stats("/mock-llm/stats"))["calls"]
    assert after - before == 2


@pytest.mark.asyncio
async def test_malformed_llm_output_is_corrected(client):
    payload = build_payload("TRIGGER_MALFORMED_JSON")
    before = (await mock_stats("/mock-llm/stats"))["calls"]
    response = await client.post(
        f"/v1/webhooks/{TENANT_A_SLUG}/leads",
        content=webhook_body(payload),
        headers=webhook_headers(payload),
    )
    assert response.status_code == 202
    lead_id = UUID(response.json()["lead_id"])
    await wait_for_status(TENANT_A_ID, lead_id, "DISPATCHED")
    after = (await mock_stats("/mock-llm/stats"))["calls"]
    assert after - before == 2


@pytest.mark.asyncio
async def test_readiness_checks_live_dependencies(client):
    response = await client.get("/health/ready")
    assert response.status_code == 200
    assert response.json() == {
        "status": "ready",
        "postgres": "ok",
        "redis": "ok",
        "celery": "ok",
    }


@pytest.mark.asyncio
async def test_reconciliation_requeues_stale_claim():
    lead = Lead(
        tenant_id=TENANT_A_ID,
        external_lead_id=f"stale-{uuid4()}",
        name="Recovery fixture",
        company="Example",
        email="recovery@example.invalid",
        message="reconciliation test",
        status="INGESTED",
        source_metadata={"source": "pytest"},
    )
    async with SessionFactory() as session:
        async with session.begin():
            await set_tenant_context(session, TENANT_A_ID)
            session.add(lead)
            await session.flush()
            event = OutboxEvent(
                tenant_id=TENANT_A_ID,
                lead_id=lead.id,
                event_type="QUALIFY",
                status="PROCESSING",
                attempt_count=1,
                correlation_id="stale-recovery-test",
                available_at=datetime.now(timezone.utc) - timedelta(minutes=10),
                locked_at=datetime.now(timezone.utc) - timedelta(minutes=10),
            )
            session.add(event)
            await session.flush()
            event_id = event.id

    recovered = await _reconcile_outbox()
    assert recovered >= 1
    async with SessionFactory() as session:
        async with session.begin():
            await set_tenant_context(session, TENANT_A_ID)
            event = await session.get(OutboxEvent, event_id)
            assert event is not None
            assert event.status == "PENDING"
            assert event.locked_at is None
            assert event.available_at <= datetime.now(timezone.utc)


@pytest.mark.asyncio
async def test_reconciliation_recovers_crashed_crm_delivery():
    lead = Lead(
        tenant_id=TENANT_A_ID,
        external_lead_id=f"crashed-delivery-{uuid4()}",
        name="Crash recovery fixture",
        company="Recovery Co",
        email="recovery@example.invalid",
        message="CRM worker stopped after claiming the delivery",
        status="DISPATCH_PENDING",
        source_metadata={"source": "pytest"},
    )
    delivery_id = f"crashed-delivery-{uuid4()}"
    async with SessionFactory() as session:
        async with session.begin():
            await set_tenant_context(session, TENANT_A_ID)
            session.add(lead)
            await session.flush()
            lead_id = lead.id
            session.add(
                QualificationResult(
                    tenant_id=TENANT_A_ID,
                    lead_id=lead_id,
                    score=75,
                    tier="WARM",
                    intent_category="crash_recovery",
                    reasoning="Persisted qualification before worker stopped.",
                )
            )
            session.add(
                OutboxEvent(
                    tenant_id=TENANT_A_ID,
                    lead_id=lead_id,
                    event_type="CRM",
                    delivery_id=delivery_id,
                    status="PROCESSING",
                    attempt_count=1,
                    correlation_id="crm-crash-recovery-test",
                    available_at=datetime.now(timezone.utc) - timedelta(minutes=10),
                    locked_at=datetime.now(timezone.utc) - timedelta(minutes=10),
                )
            )

    await _reconcile_outbox()
    await wait_for_status(TENANT_A_ID, lead_id, "DISPATCHED")

    async with SessionFactory() as session:
        async with session.begin():
            await set_tenant_context(session, TENANT_A_ID)
            event = await session.scalar(
                select(OutboxEvent).where(
                    OutboxEvent.tenant_id == TENANT_A_ID,
                    OutboxEvent.lead_id == lead_id,
                    OutboxEvent.event_type == "CRM",
                )
            )
    assert event is not None
    assert event.status == "DISPATCHED"
    assert event.delivery_id == delivery_id
    assert event.attempt_count >= 4
