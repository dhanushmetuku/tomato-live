"""Admin operations routes: delay classification and live metrics."""

from __future__ import annotations

import asyncpg
from fastapi import APIRouter, Depends
from redis.asyncio import Redis

from app.api.deps import get_db_pool, get_redis, get_settings, require_roles
from app.api.models import ERROR_RESPONSES, AdminDelaysResponse, AdminMetricsResponse
from app.config import Settings
from app.domain.delays import list_delays_for_ops
from app.domain.metrics import collect_admin_metrics
from app.infra.security import TokenClaims

router = APIRouter(prefix="/api/admin", tags=["admin"])


@router.get(
    "/delays",
    response_model=AdminDelaysResponse,
    responses={
        401: ERROR_RESPONSES[401],
        403: ERROR_RESPONSES[403],
    },
    summary="Return counts and orders grouped by canonical delay reason (admin role)",
)
async def admin_delays(
    _actor: TokenClaims = Depends(require_roles("admin")),
    pool: asyncpg.Pool = Depends(get_db_pool),
    redis: Redis = Depends(get_redis),
    settings: Settings = Depends(get_settings),
) -> AdminDelaysResponse:
    """Classify orders for ops visibility."""
    report = await list_delays_for_ops(pool, redis, avg_speed_kmh=settings.avg_speed_kmh)
    return AdminDelaysResponse.model_validate(report)


@router.get(
    "/metrics",
    response_model=AdminMetricsResponse,
    responses={
        401: ERROR_RESPONSES[401],
        403: ERROR_RESPONSES[403],
    },
    summary="Return queue depth, offer stats, and online rider counts (admin role)",
)
async def admin_metrics(
    _actor: TokenClaims = Depends(require_roles("admin")),
    pool: asyncpg.Pool = Depends(get_db_pool),
    redis: Redis = Depends(get_redis),
    settings: Settings = Depends(get_settings),
) -> AdminMetricsResponse:
    """Return operational metrics for dispatch monitoring."""
    metrics = await collect_admin_metrics(pool, redis, settings=settings)
    return AdminMetricsResponse.model_validate(metrics)
