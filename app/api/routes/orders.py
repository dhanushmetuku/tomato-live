"""Order routes: create, fetch, and state transitions."""

from __future__ import annotations

from uuid import UUID

import asyncpg
from fastapi import APIRouter, Depends, Header, Request, Response, status
from fastapi.responses import StreamingResponse
from redis.asyncio import Redis

from app.api.deps import get_current_actor, get_db_pool, get_redis, get_settings, require_roles
from app.api.models import (
    ERROR_RESPONSES,
    CreateOrderRequest,
    GeoPoint,
    OrderResponse,
    OrderStatusUpdateRequest,
)
from app.config import Settings
from app.domain.locations import remove_order_from_rider_set
from app.domain.orders import (
    OrderItem,
    OrderRecord,
    create_order,
    get_order,
    transition_order_status,
)
from app.domain.tracking import load_tracking_context, stream_order_tracking
from app.errors import AppError
from app.infra.events import publish_order_status_event
from app.infra.rate_limit import enforce_rate_limit
from app.infra.security import TokenClaims

router = APIRouter(prefix="/api/orders", tags=["orders"])


def _to_order_response(order: OrderRecord) -> OrderResponse:
    return OrderResponse(
        id=order.id,
        customer_id=order.customer_id,
        restaurant_id=order.restaurant_id,
        rider_id=order.rider_id,
        status=order.status,
        payment_status=order.payment_status,
        total=order.total,
        items=order.items,
        delivery=GeoPoint(lat=order.drop_lat, lng=order.drop_lng),
        created_at=order.created_at,
        ready_at=order.ready_at,
        promised_at=order.promised_at,
        updated_at=order.updated_at,
        batch_group_id=order.batch_group_id,
        batch_stops=order.batch_stops,
    )


@router.post(
    "",
    response_model=OrderResponse,
    status_code=status.HTTP_201_CREATED,
    responses={
        200: {"model": OrderResponse, "description": "Idempotent replay of existing order"},
        400: ERROR_RESPONSES[400],
        401: ERROR_RESPONSES[401],
        403: ERROR_RESPONSES[403],
        404: ERROR_RESPONSES[404],
        422: ERROR_RESPONSES[422],
        429: ERROR_RESPONSES[429],
    },
    summary="Create an order idempotently (customer role)",
)
async def create_order_route(
    body: CreateOrderRequest,
    response: Response,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    actor: TokenClaims = Depends(require_roles("customer")),
    pool: asyncpg.Pool = Depends(get_db_pool),
    redis: Redis = Depends(get_redis),
    settings: Settings = Depends(get_settings),
) -> OrderResponse:
    """Create a PLACED order. Client prices are accepted because there is no menu API."""
    await enforce_rate_limit(
        redis,
        enabled=settings.rate_limit_enabled,
        key=f"rl:orders:{actor.actor_id}",
        limit=settings.rate_limit_orders_per_min,
        window_seconds=60,
    )
    if idempotency_key is None or not idempotency_key.strip():
        raise AppError(400, "MISSING_IDEMPOTENCY_KEY", "Idempotency-Key header is required")

    result = await create_order(
        pool,
        customer_id=actor.actor_id,
        restaurant_id=str(body.restaurant_id),
        items=[
            OrderItem(name=item.name, quantity=item.quantity, unit_price=item.unit_price)
            for item in body.items
        ],
        drop_lat=body.delivery.lat if body.delivery is not None else None,
        drop_lng=body.delivery.lng if body.delivery is not None else None,
        idempotency_key=idempotency_key,
    )
    response.headers["Location"] = f"/api/orders/{result.order.id}"
    response.status_code = status.HTTP_201_CREATED if result.created else status.HTTP_200_OK
    return _to_order_response(result.order)


@router.get(
    "/{order_id}",
    response_model=OrderResponse,
    responses={
        400: ERROR_RESPONSES[400],
        401: ERROR_RESPONSES[401],
        403: ERROR_RESPONSES[403],
        404: ERROR_RESPONSES[404],
    },
    summary="Get an order (owning customer, owning restaurant, assigned rider, or admin)",
)
async def get_order_route(
    order_id: UUID,
    actor: TokenClaims = Depends(get_current_actor),
    pool: asyncpg.Pool = Depends(get_db_pool),
) -> OrderResponse:
    """Return full order state for authorized callers."""
    order = await get_order(pool, order_id=str(order_id), actor=actor)
    return _to_order_response(order)


@router.post(
    "/{order_id}/status",
    response_model=OrderResponse,
    responses={
        400: ERROR_RESPONSES[400],
        401: ERROR_RESPONSES[401],
        403: ERROR_RESPONSES[403],
        404: ERROR_RESPONSES[404],
        409: ERROR_RESPONSES[409],
    },
    summary="Transition an order status using the legal state machine",
)
async def update_order_status_route(
    order_id: UUID,
    body: OrderStatusUpdateRequest,
    actor: TokenClaims = Depends(get_current_actor),
    pool: asyncpg.Pool = Depends(get_db_pool),
    redis: Redis = Depends(get_redis),
    settings: Settings = Depends(get_settings),
) -> OrderResponse:
    """Apply a legal order status transition atomically."""
    order = await transition_order_status(
        pool,
        order_id=str(order_id),
        target_status=body.status,
        actor=actor,
    )
    if order.status in ("DELIVERED", "CANCELLED") and order.rider_id is not None:
        await remove_order_from_rider_set(redis, rider_id=order.rider_id, order_id=order.id)
    await publish_order_status_event(
        pool if order.tracking_snapshot is None else None,
        redis,
        order_id=order.id,
        avg_speed_kmh=settings.avg_speed_kmh,
        snapshot=order.tracking_snapshot,
    )
    return _to_order_response(order)


@router.get(
    "/{order_id}/track",
    responses={
        200: {
            "description": "Server-Sent Events stream (snapshot, status, location, eta)",
            "content": {"text/event-stream": {}},
        },
        400: ERROR_RESPONSES[400],
        401: ERROR_RESPONSES[401],
        403: ERROR_RESPONSES[403],
        404: ERROR_RESPONSES[404],
    },
    summary="Stream live order status, rider location, and ETA via SSE (customer or admin)",
)
async def track_order_route(
    order_id: UUID,
    request: Request,
    actor: TokenClaims = Depends(get_current_actor),
    pool: asyncpg.Pool = Depends(get_db_pool),
    redis: Redis = Depends(get_redis),
    settings: Settings = Depends(get_settings),
) -> StreamingResponse:
    """Open an SSE stream authorized for the owning customer or admin."""
    target_order_id = str(order_id)
    # Authorize and verify existence before committing to text/event-stream headers.
    await load_tracking_context(
        pool,
        redis,
        order_id=target_order_id,
        avg_speed_kmh=settings.avg_speed_kmh,
        actor=actor,
    )
    return StreamingResponse(
        stream_order_tracking(
            request=request,
            pool=pool,
            redis=redis,
            order_id=target_order_id,
            avg_speed_kmh=settings.avg_speed_kmh,
        ),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
