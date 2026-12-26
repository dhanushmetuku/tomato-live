"""Atomic fixed-window Redis rate limiting returning 429 with Retry-After."""

from __future__ import annotations

import logging
from collections.abc import Awaitable
from typing import cast

from redis.asyncio import Redis

from app.errors import AppError

logger = logging.getLogger(__name__)

# Atomic INCR + EXPIRE prevents permanently stuck keys when a worker crashes between calls.
_FIXED_WINDOW_LUA = """
local count = redis.call('INCR', KEYS[1])
if count == 1 then
    redis.call('EXPIRE', KEYS[1], ARGV[1])
end
local ttl = redis.call('TTL', KEYS[1])
if ttl < 0 then
    redis.call('EXPIRE', KEYS[1], ARGV[1])
    ttl = tonumber(ARGV[1])
end
return {count, ttl}
"""


async def enforce_rate_limit(
    redis: Redis,
    *,
    enabled: bool,
    key: str,
    limit: int,
    window_seconds: int,
) -> None:
    """Increment the rate-limit bucket atomically and raise 429 when over limit."""
    if not enabled:
        return

    try:
        raw = await cast(
            Awaitable[list[int]],
            redis.eval(_FIXED_WINDOW_LUA, 1, key, str(window_seconds)),
        )
        count = int(raw[0])
        ttl = max(1, int(raw[1]))
    except Exception:
        # Fail open on transient Redis failure rather than blocking legitimate traffic.
        logger.warning("Rate limiter unavailable; allowing request", extra={"key": key})
        return

    if count > limit:
        raise AppError(
            429,
            "RATE_LIMITED",
            "Too many requests; please retry shortly",
            details={"limit": limit, "window_seconds": window_seconds},
            headers={"Retry-After": str(ttl)},
        )
