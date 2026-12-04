from uuid import UUID

import pytest
from fastapi import HTTPException
from redis.exceptions import ConnectionError

from app import rate_limiting


class FakeRedis:
    def __init__(self, result=None, error=None):
        self.result = result
        self.error = error

    async def eval(self, *args):
        if self.error is not None:
            raise self.error
        return self.result


@pytest.mark.asyncio
async def test_rate_limit_rejection_includes_retry_after(monkeypatch):
    client = FakeRedis(result=[0, 1500])
    monkeypatch.setattr(rate_limiting, "get_rate_limit_client", lambda: client)

    with pytest.raises(HTTPException) as error:
        await rate_limiting.enforce_tenant_rate_limit(
            UUID("11111111-1111-4111-8111-111111111111"), "unit-test"
        )

    assert error.value.status_code == 429
    assert error.value.headers["Retry-After"] == "2"


@pytest.mark.asyncio
async def test_rate_limit_fails_closed_when_redis_is_unavailable(monkeypatch):
    client = FakeRedis(error=ConnectionError("redis unavailable"))
    monkeypatch.setattr(rate_limiting, "get_rate_limit_client", lambda: client)

    with pytest.raises(HTTPException) as error:
        await rate_limiting.enforce_tenant_rate_limit(
            UUID("11111111-1111-4111-8111-111111111111"), "unit-test"
        )

    assert error.value.status_code == 503
    assert "redis unavailable" not in error.value.detail
