"""Redis 7 async client factory and health check."""

from __future__ import annotations

import logging
from datetime import UTC, datetime

from redis.asyncio import Redis

from app.config import Settings

logger = logging.getLogger(__name__)

WORKER_HEARTBEAT_KEY = "worker:heartbeat"
WORKER_HEARTBEAT_TTL_SECONDS = 90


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


async def record_worker_heartbeat(
    redis: Redis,
    *,
    ttl_seconds: int = WORKER_HEARTBEAT_TTL_SECONDS,
) -> bool:
    """Write the worker heartbeat key with a bounded TTL so crashes expire automatically."""
    try:
        await redis.set(
            WORKER_HEARTBEAT_KEY,
            datetime.now(UTC).isoformat(),
            ex=ttl_seconds,
        )
        return True
    except Exception:
        logger.warning("Failed to write worker heartbeat to Redis", exc_info=True)
        return False


async def clear_worker_heartbeat(redis: Redis) -> None:
    """Best-effort removal of the worker heartbeat key on clean shutdown."""
    try:
        await redis.delete(WORKER_HEARTBEAT_KEY)
    except Exception:
        logger.warning("Failed to clear worker heartbeat from Redis", exc_info=True)


async def check_worker_health(redis: Redis) -> bool:
    """Return True if a fresh worker heartbeat exists in Redis."""
    try:
        return bool(await redis.exists(WORKER_HEARTBEAT_KEY))
    except Exception:
        logger.warning("Worker heartbeat health check failed", exc_info=True)
        return False
