"""Health and readiness probe route."""

from __future__ import annotations

import asyncio
from typing import Literal

import asyncpg
from fastapi import APIRouter, Depends
from redis.asyncio import Redis

from app.api.deps import get_db_pool, get_redis
from app.api.models import ERROR_RESPONSES, HealthChecks, HealthResponse
from app.errors import AppError
from app.infra.db import check_db_health
from app.infra.redis_client import check_redis_health, check_worker_health

router = APIRouter(tags=["health"])


@router.get(
    "/healthz",
    response_model=HealthResponse,
    responses={503: ERROR_RESPONSES[503]},
    summary="Readiness check for PostgreSQL, Redis, and worker",
)
async def healthz(
    pool: asyncpg.Pool = Depends(get_db_pool),
    redis: Redis = Depends(get_redis),
) -> HealthResponse:
    """Verify PostgreSQL, Redis connectivity, and a fresh worker heartbeat."""
    pg_ok, redis_ok = await asyncio.gather(
        check_db_health(pool),
        check_redis_health(redis),
    )
    worker_ok = await check_worker_health(redis) if redis_ok else False
    pg_state: Literal["ok", "error"] = "ok" if pg_ok else "error"
    redis_state: Literal["ok", "error"] = "ok" if redis_ok else "error"
    worker_state: Literal["ok", "error"] = "ok" if worker_ok else "error"
    if not (pg_ok and redis_ok and worker_ok):
        raise AppError(
            503,
            "DEPENDENCY_UNAVAILABLE",
            "One or more backing services are unavailable",
            details={
                "checks": {
                    "postgres": pg_state,
                    "redis": redis_state,
                    "worker": worker_state,
                }
            },
            headers={"Retry-After": "5"},
        )
    return HealthResponse(
        status="ok",
        checks=HealthChecks(postgres=pg_state, redis=redis_state, worker=worker_state),
    )
