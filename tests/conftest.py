import hashlib
import hmac
import json
import uuid

import pytest
import pytest_asyncio
from httpx import AsyncClient

from app.config import settings
from app.db import engine


TENANTS = {
    settings.TENANT_A_SLUG: (
        settings.TENANT_A_WEBHOOK_SECRET.get_secret_value(),
        settings.TENANT_A_API_KEY.get_secret_value(),
    ),
    settings.TENANT_B_SLUG: (
        settings.TENANT_B_WEBHOOK_SECRET.get_secret_value(),
        settings.TENANT_B_API_KEY.get_secret_value(),
    ),
}


@pytest_asyncio.fixture
async def client():
    """Call the API process started by Docker over its local HTTP interface."""
    async with AsyncClient(base_url="http://127.0.0.1:8000", timeout=10) as test_client:
        yield test_client


@pytest_asyncio.fixture(autouse=True)
async def dispose_engine_between_tests():
    """Prevent pooled async connections from leaking across pytest event loops."""
    yield
    await engine.dispose()


def build_payload(message: str = "Please send product pricing and a demo.") -> dict:
    """Create unique synthetic webhook data for one test."""
    return {
        "external_lead_id": f"test-{uuid.uuid4()}",
        "name": "Synthetic Example",
        "company": "Example Co",
        "email": "lead@example.invalid",
        "message": message,
        "source_metadata": {"source": "pytest"},
    }


def webhook_body(payload: dict) -> bytes:
    """Serialize a payload exactly once so tests can sign the same bytes they send."""
    return json.dumps(payload, separators=(",", ":")).encode()


def webhook_headers(
    payload: dict,
    tenant_slug: str = settings.TENANT_A_SLUG,
    idempotency_key: str | None = None,
) -> dict[str, str]:
    """Build HMAC and idempotency headers for the selected seeded tenant."""
    secret, _ = TENANTS[tenant_slug]
    body = webhook_body(payload)
    return {
        "X-Imperion-Signature": hmac.new(secret.encode(), body, hashlib.sha256).hexdigest(),
        "X-Idempotency-Key": idempotency_key or str(uuid.uuid4()),
    }


def tenant_headers(tenant_slug: str = settings.TENANT_A_SLUG) -> dict[str, str]:
    """Build API authentication headers using test-configured tenant credentials."""
    _, api_key = TENANTS[tenant_slug]
    return {
        "X-Tenant-Slug": tenant_slug,
        "X-Tenant-API-Key": api_key,
    }
