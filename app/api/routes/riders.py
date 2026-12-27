"""Rider routes: location pings, pending offers listing, and offer acceptance."""

from __future__ import annotations

from uuid import UUID

import asyncpg
from fastapi import APIRouter, Depends
from redis.asyncio import Redis

from app.api.deps import get_db_pool, get_redis, get_settings, require_roles
from app.api.models import (
    ERROR_RESPONSES,
    AcceptOfferResponse,
    OfferSummary,
    RiderLocationRequest,
    RiderLocationResponse,
    RiderOffersResponse,
)
from app.config import Settings
from app.domain.dispatch import accept_offer, list_pending_offers
from app.domain.locations import add_order_to_rider_set, record_rider_location
from app.errors import AppError
from app.infra.events import publish_order_status_event
from app.infra.rate_limit import enforce_rate_limit
from app.infra.security import TokenClaims

router = APIRouter(prefix="/api/riders", tags=["riders"])


@router.post(
    "/{rider_id}/location",
    response_model=RiderLocationResponse,
    responses={
        400: ERROR_RESPONSES[400],
        401: ERROR_RESPONSES[401],
        403: ERROR_RESPONSES[403],
        429: ERROR_RESPONSES[429],
    },
    summary="Ingest a rider GPS ping into Redis only (no Postgres)",
)
async def update_rider_location(
    rider_id: UUID,
    body: RiderLocationRequest,
    actor: TokenClaims = Depends(require_roles("rider")),
    redis: Redis = Depends(get_redis),
    settings: Settings = Depends(get_settings),
) -> RiderLocationResponse:
    """Record the authenticated rider's coordinates in Redis GEO and fan out to active orders."""
    target_rider_id = str(rider_id)
    if actor.actor_id != target_rider_id:
        raise AppError(403, "FORBIDDEN", "Cannot update another rider's location")

    await enforce_rate_limit(
        redis,
        enabled=settings.rate_limit_enabled,
        key=f"rl:pings:{actor.actor_id}",
        limit=settings.rate_limit_pings_per_sec,
        window_seconds=1,
    )
    result = await record_rider_location(
        redis,
        rider_id=target_rider_id,
        lat=body.lat,
        lng=body.lng,
    )
    return RiderLocationResponse(
        rider_id=result.rider_id,
        lat=result.lat,
        lng=result.lng,
        recorded_at=result.recorded_at,
        online=result.online,
        published_orders=result.published_orders,
    )


@router.get(
    "/{rider_id}/offers",
    response_model=RiderOffersResponse,
    responses={
        400: ERROR_RESPONSES[400],
        401: ERROR_RESPONSES[401],
        403: ERROR_RESPONSES[403],
    },
    summary="List pending, unexpired offers for this rider",
)
async def get_rider_offers(
    rider_id: UUID,
    actor: TokenClaims = Depends(require_roles("rider")),
    pool: asyncpg.Pool = Depends(get_db_pool),
) -> RiderOffersResponse:
    """Return active offers belonging strictly to the authenticated rider."""
    target_rider_id = str(rider_id)
    if actor.actor_id != target_rider_id:
        raise AppError(403, "FORBIDDEN", "Cannot view another rider's offers")

    offers = await list_pending_offers(pool, rider_id=target_rider_id)
    return RiderOffersResponse(
        offers=[OfferSummary(offer_id=item.offer_id, order_id=item.order_id) for item in offers]
    )


@router.post(
    "/{rider_id}/offers/{offer_id}/accept",
    response_model=AcceptOfferResponse,
    responses={
        400: ERROR_RESPONSES[400],
        401: ERROR_RESPONSES[401],
        403: ERROR_RESPONSES[403],
        404: ERROR_RESPONSES[404],
        409: ERROR_RESPONSES[409],
    },
    summary="Accept a pending, unexpired offer atomically",
)
async def accept_rider_offer(
    rider_id: UUID,
    offer_id: UUID,
    actor: TokenClaims = Depends(require_roles("rider")),
    pool: asyncpg.Pool = Depends(get_db_pool),
    redis: Redis = Depends(get_redis),
    settings: Settings = Depends(get_settings),
) -> AcceptOfferResponse:
    """Atomically accept an offer without exceeding rider capacity or double-assigning."""
    target_rider_id = str(rider_id)
    if actor.actor_id != target_rider_id:
        raise AppError(403, "FORBIDDEN", "Cannot accept another rider's offer")

    accepted = await accept_offer(
        pool,
        rider_id=target_rider_id,
        offer_id=str(offer_id),
        redis=redis,
        settings=settings,
    )
    await add_order_to_rider_set(redis, rider_id=accepted.rider_id, order_id=accepted.order_id)
    await publish_order_status_event(
        pool if accepted.tracking_snapshot is None else None,
        redis,
        order_id=accepted.order_id,
        avg_speed_kmh=settings.avg_speed_kmh,
        snapshot=accepted.tracking_snapshot,
    )
    return AcceptOfferResponse(
        offer_id=accepted.offer_id,
        order_id=accepted.order_id,
        rider_id=accepted.rider_id,
        status="ACCEPTED",
    )
