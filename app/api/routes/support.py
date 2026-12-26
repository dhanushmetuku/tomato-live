"""AI customer support route."""

from __future__ import annotations

import asyncpg
from fastapi import APIRouter, Depends
from redis.asyncio import Redis

from app.api.deps import get_db_pool, get_redis, get_settings, require_roles
from app.api.models import ERROR_RESPONSES, SupportAskRequest, SupportAskResponse
from app.config import Settings
from app.domain.support import ask_support
from app.infra.rate_limit import enforce_rate_limit
from app.infra.security import TokenClaims

router = APIRouter(prefix="/api/support", tags=["support"])


@router.post(
    "/ask",
    response_model=SupportAskResponse,
    responses={
        400: ERROR_RESPONSES[400],
        401: ERROR_RESPONSES[401],
        403: ERROR_RESPONSES[403],
        404: ERROR_RESPONSES[404],
        429: ERROR_RESPONSES[429],
    },
    summary="Answer customer order questions strictly from real order data via tools",
)
async def support_ask(
    body: SupportAskRequest,
    actor: TokenClaims = Depends(require_roles("customer")),
    pool: asyncpg.Pool = Depends(get_db_pool),
    redis: Redis = Depends(get_redis),
    settings: Settings = Depends(get_settings),
) -> SupportAskResponse:
    """Answer 'where is my order?' / 'why is it late?' without inventing a status."""
    await enforce_rate_limit(
        redis,
        enabled=settings.rate_limit_enabled,
        key=f"rl:support:{actor.actor_id}",
        limit=settings.rate_limit_support_per_min,
        window_seconds=60,
    )
    result = await ask_support(
        pool,
        redis,
        settings,
        customer_id=actor.actor_id,
        order_id=str(body.order_id) if body.order_id is not None else None,
        question=body.question,
    )
    return SupportAskResponse(
        answer=result.answer,
        order_id=result.order_id,
        status=result.status,
        delay_reason=result.delay_reason,
        eta_seconds=result.eta_seconds,
        source=result.source,
    )
