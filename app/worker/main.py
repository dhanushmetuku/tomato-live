"""Worker process entrypoint running offline sweeps, drift rebuilds, and heartbeat."""

from __future__ import annotations

import asyncio
import logging
import signal
import sys

import asyncpg
from redis.asyncio import Redis

from app.config import load_settings
from app.infra.db import check_db_health, close_pool, create_pool
from app.infra.redis_client import (
    check_redis_health,
    clear_worker_heartbeat,
    create_redis,
    record_worker_heartbeat,
)
from app.logging_config import configure_logging
from app.worker.sweeps import (
    run_dispatch_loop,
    run_offer_expiry_loop,
    run_offline_sweep_loop,
    run_rider_set_rebuild_loop,
)

logger = logging.getLogger(__name__)

_HEARTBEAT_INTERVAL_SECONDS = 30.0


async def _run_heartbeat_loop(
    pool: asyncpg.Pool,
    redis: Redis,
    stop_event: asyncio.Event,
) -> None:
    while not stop_event.is_set():
        pg_ok, redis_ok = await asyncio.gather(
            check_db_health(pool),
            check_redis_health(redis),
        )
        heartbeat_ok = False
        if pg_ok and redis_ok:
            heartbeat_ok = await record_worker_heartbeat(redis)
        logger.info(
            "worker_heartbeat",
            extra={
                "postgres": "ok" if pg_ok else "error",
                "redis": "ok" if redis_ok else "error",
                "heartbeat_written": heartbeat_ok,
            },
        )
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=_HEARTBEAT_INTERVAL_SECONDS)
        except TimeoutError:
            continue


async def run_worker() -> None:
    """Connect to PostgreSQL and Redis and run worker loops until signaled to stop."""
    settings = load_settings()
    configure_logging(settings.log_level)

    pool = await create_pool(settings)
    redis = create_redis(settings)
    stop_event = asyncio.Event()

    def _request_stop() -> None:
        logger.info("Worker received shutdown signal")
        stop_event.set()

    loop = asyncio.get_running_loop()
    if sys.platform != "win32":
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, _request_stop)

    logger.info("Worker started", extra={"env": settings.app_env})
    tasks = [
        asyncio.create_task(_run_heartbeat_loop(pool, redis, stop_event)),
        asyncio.create_task(run_dispatch_loop(pool, redis, settings, stop_event)),
        asyncio.create_task(run_offer_expiry_loop(pool, stop_event)),
        asyncio.create_task(
            run_offline_sweep_loop(
                pool,
                redis,
                stop_event,
                offline_seconds=settings.rider_offline_seconds,
            )
        ),
        asyncio.create_task(run_rider_set_rebuild_loop(pool, redis, stop_event)),
    ]
    try:
        await asyncio.gather(*tasks)
    finally:
        await clear_worker_heartbeat(redis)
        await redis.aclose()
        await close_pool(pool)
        logger.info("Worker stopped")


def main() -> None:
    try:
        asyncio.run(run_worker())
    except KeyboardInterrupt:
        logger.info("Worker interrupted")


if __name__ == "__main__":
    main()
