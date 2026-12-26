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
from app.infra.redis_client import check_redis_health

router = APIRouter(tags=["health"])


@router.get(
    "/healthz",
    response_model=HealthResponse,
    responses={503: ERROR_RESPONSES[503]},
    summary="Readiness check for PostgreSQL and Redis",
)
async def healthz(
    pool: asyncpg.Pool = Depends(get_db_pool),
    redis: Redis = Depends(get_redis),
) -> HealthResponse:
    """Verify PostgreSQL and Redis connectivity."""
    pg_ok, redis_ok = await asyncio.gather(
        check_db_health(pool),
        check_redis_health(redis),
    )
    pg_state: Literal["ok", "error"] = "ok" if pg_ok else "error"
    redis_state: Literal["ok", "error"] = "ok" if redis_ok else "error"
    if not (pg_ok and redis_ok):
        raise AppError(
            503,
            "DEPENDENCY_UNAVAILABLE",
            "One or more backing services are unavailable",
            details={"checks": {"postgres": pg_state, "redis": redis_state}},
            headers={"Retry-After": "5"},
        )
    return HealthResponse(
        status="ok",
        checks=HealthChecks(postgres=pg_state, redis=redis_state),
    )
