"""Evaluation actor provisioning test hook."""

from __future__ import annotations

import asyncpg
from fastapi import APIRouter, Depends

from app.api.deps import get_db_pool, get_settings
from app.api.models import ERROR_RESPONSES, EvalActorsRequest, EvalActorsResponse
from app.config import Settings
from app.domain.eval_actors import create_eval_actors
from app.errors import AppError

router = APIRouter(prefix="/api/eval", tags=["eval"])


@router.post(
    "/actors",
    response_model=EvalActorsResponse,
    responses={
        400: ERROR_RESPONSES[400],
        404: ERROR_RESPONSES[404],
    },
    summary="Bulk-create riders, restaurants, and customers (requires EVAL_ENABLED=true)",
)
async def eval_actors(
    body: EvalActorsRequest,
    pool: asyncpg.Pool = Depends(get_db_pool),
    settings: Settings = Depends(get_settings),
) -> EvalActorsResponse:
    """Provision test actors in bulk when EVAL_ENABLED is true."""
    if not settings.eval_enabled:
        raise AppError(404, "NOT_FOUND", "Endpoint not found")

    result = await create_eval_actors(
        pool,
        settings,
        riders_count=body.riders,
        restaurants_count=body.restaurants,
        customers_count=body.customers,
        near_lat=body.near.lat,
        near_lng=body.near.lng,
        rider_capacity=body.rider_capacity,
    )
    return EvalActorsResponse.model_validate(result)
