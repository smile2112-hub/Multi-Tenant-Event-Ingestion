import pytest
from fastapi import HTTPException
from starlette.requests import Request
from redis.exceptions import ConnectionError

from app import main


class FailedSession:
    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, traceback):
        return False

    async def execute(self, statement):
        raise RuntimeError("database unavailable")


class FailedRedis:
    async def ping(self):
        raise ConnectionError("redis unavailable")

    async def aclose(self):
        return None


class FailedInspector:
    def ping(self):
        raise ConnectionError("broker unavailable")


@pytest.mark.asyncio
async def test_readiness_reports_dependency_exceptions_as_not_ready(monkeypatch):
    monkeypatch.setattr(main, "SessionFactory", FailedSession)
    monkeypatch.setattr(main.redis, "from_url", lambda _: FailedRedis())
    monkeypatch.setattr(
        main.celery.control, "inspect", lambda timeout: FailedInspector()
    )

    with pytest.raises(HTTPException) as error:
        await main.readiness()

    assert error.value.status_code == 503
    assert error.value.detail == {
        "status": "not_ready",
        "checks": {"postgres": False, "redis": False, "celery": False},
    }


@pytest.mark.asyncio
async def test_missing_tenant_credentials_are_unauthorized():
    request = Request(
        {
            "type": "http",
            "method": "GET",
            "path": "/v1/leads",
            "headers": [],
            "query_string": b"",
            "server": ("testserver", 80),
            "client": ("testclient", 1234),
            "scheme": "http",
            "http_version": "1.1",
        }
    )
    with pytest.raises(HTTPException) as error:
        await main.get_tenant(request)
    assert error.value.status_code == 401
