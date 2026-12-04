import logging
import math
import time
from uuid import UUID, uuid4

import redis.asyncio as redis
from fastapi import HTTPException
from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.config import settings

logger = logging.getLogger(__name__)
_rate_limit_client: Redis | None = None

_SLIDING_WINDOW_SCRIPT = """
local now = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])
local cutoff = now - window

redis.call("ZREMRANGEBYSCORE", KEYS[1], "-inf", cutoff)
local count = redis.call("ZCARD", KEYS[1])
if count >= limit then
    local oldest = redis.call("ZRANGE", KEYS[1], 0, 0, "WITHSCORES")
    return {0, math.max(1, tonumber(oldest[2]) + window - now)}
end

redis.call("ZADD", KEYS[1], now, ARGV[4])
redis.call("PEXPIRE", KEYS[1], window)
return {1, 0}
"""


def get_rate_limit_client() -> Redis:
    """Reuse one Redis connection pool for rate-limit checks in this API process."""
    global _rate_limit_client
    if _rate_limit_client is None:
        _rate_limit_client = redis.from_url(settings.redis_url)
    return _rate_limit_client


async def close_rate_limit_client() -> None:
    """Close the process-wide Redis pool during API shutdown."""
    global _rate_limit_client
    if _rate_limit_client is not None:
        client = _rate_limit_client
        _rate_limit_client = None
        await client.aclose()


async def enforce_tenant_rate_limit(
    tenant_id: UUID,
    operation: str,
    correlation_id: str | None = None,
) -> None:
    """Apply a shared Redis sliding-window limit to authenticated tenant requests."""
    client = get_rate_limit_client()
    key = f"rate-limit:{operation}:{tenant_id}"
    now_ms = time.time_ns() // 1_000_000
    window_ms = settings.TENANT_RATE_LIMIT_WINDOW_SECONDS * 1000
    try:
        allowed, retry_after_ms = await client.eval(
            _SLIDING_WINDOW_SCRIPT,
            1,
            key,
            now_ms,
            window_ms,
            settings.TENANT_RATE_LIMIT_REQUESTS,
            uuid4().hex,
        )
    except RedisError as exc:
        logger.exception(
            "Tenant rate-limit service unavailable",
            extra={
                "event": "rate_limit_backend_failed",
                "correlation_id": correlation_id,
                "tenant_id": str(tenant_id),
            },
        )
        raise HTTPException(
            status_code=503, detail="Request limit service unavailable"
        ) from exc

    if not allowed:
        retry_after = max(1, math.ceil(int(retry_after_ms) / 1000))
        raise HTTPException(
            status_code=429,
            detail="Tenant request rate limit exceeded",
            headers={"Retry-After": str(retry_after)},
        )
