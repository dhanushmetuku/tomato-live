"""Redis 7 async client factory and health check."""

from __future__ import annotations

import logging

from redis.asyncio import Redis

from app.config import Settings

logger = logging.getLogger(__name__)


def create_redis(settings: Settings) -> Redis:
    """Create an async Redis client with explicit socket timeouts."""
    return Redis.from_url(  # type: ignore[no-any-return]
        settings.redis_url,
        decode_responses=True,
        socket_connect_timeout=2.0,
        socket_timeout=2.0,
        health_check_interval=30,
    )


async def check_redis_health(redis: Redis) -> bool:
    """Return True if Redis responds to PING."""
    try:
        pong = await redis.ping()
        return bool(pong)
    except Exception:
        logger.warning("Redis health check failed", exc_info=True)
        return False
