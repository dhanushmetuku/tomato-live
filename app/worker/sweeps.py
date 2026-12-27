"""Periodic background loops run by the worker process."""

from __future__ import annotations

import asyncio
import logging

import asyncpg
from redis.asyncio import Redis

from app.config import Settings
from app.domain.dispatch import SurgeCache, expire_overdue_offers, process_next_dispatch_job
from app.domain.locations import (
    flag_silent_active_riders,
    rebuild_rider_order_sets,
    sweep_stale_riders,
)

logger = logging.getLogger(__name__)


async def run_dispatch_loop(
    pool: asyncpg.Pool,
    redis: Redis,
    settings: Settings,
    stop_event: asyncio.Event,
) -> None:
    """Drain ready dispatch jobs continuously, sleeping poll interval only when idle."""
    idle_sleep = settings.dispatch_poll_interval_ms / 1000.0
    surge_cache = SurgeCache(ttl_seconds=1.0)
    while not stop_event.is_set():
        did_work = False
        try:
            did_work = await process_next_dispatch_job(
                pool,
                redis,
                settings,
                surge_cache=surge_cache,
            )
        except Exception:
            logger.exception("Dispatch job processing failed")
        if did_work and not stop_event.is_set():
            continue
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=idle_sleep)
        except TimeoutError:
            continue


async def run_offer_expiry_loop(
    pool: asyncpg.Pool,
    stop_event: asyncio.Event,
    *,
    interval_seconds: float = 1.0,
) -> None:
    """Expire overdue PENDING offers every second and requeue dispatch jobs."""
    while not stop_event.is_set():
        try:
            await expire_overdue_offers(pool)
        except Exception:
            logger.exception("Offer expiry sweep failed")
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval_seconds)
        except TimeoutError:
            continue


async def run_offline_sweep_loop(
    pool: asyncpg.Pool,
    redis: Redis,
    stop_event: asyncio.Event,
    *,
    offline_seconds: int,
    interval_seconds: float = 5.0,
) -> None:
    """Evict silent riders from Redis GEO/seen and flag silent riders with active orders."""
    warned_pairs: set[tuple[str, str]] = set()
    while not stop_event.is_set():
        try:
            await sweep_stale_riders(redis, offline_seconds=offline_seconds)
            await flag_silent_active_riders(
                pool,
                redis,
                offline_seconds=offline_seconds,
                warned_pairs=warned_pairs,
            )
        except Exception:
            logger.exception("Offline rider sweep failed")
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval_seconds)
        except TimeoutError:
            continue


async def run_rider_set_rebuild_loop(
    pool: asyncpg.Pool,
    redis: Redis,
    stop_event: asyncio.Event,
    *,
    interval_seconds: float = 30.0,
) -> None:
    """Reconcile Redis rider:{id}:orders sets from PostgreSQL."""
    while not stop_event.is_set():
        try:
            await rebuild_rider_order_sets(pool, redis)
        except Exception:
            logger.exception("Rider order set rebuild failed")
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval_seconds)
        except TimeoutError:
            continue
