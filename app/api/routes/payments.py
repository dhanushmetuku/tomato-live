"""Signed payment provider webhook route."""

from __future__ import annotations

import json

import asyncpg
from fastapi import APIRouter, Depends, Header, Request
from redis.asyncio import Redis

from app.api.deps import get_db_pool, get_redis, get_settings
from app.api.models import ERROR_RESPONSES, PaymentWebhookResponse
from app.config import Settings
from app.domain.payments import process_payment_succeeded, verify_webhook_signature
from app.errors import AppError
from app.infra.events import publish_order_status_event

router = APIRouter(prefix="/api/payments", tags=["payments"])

_MAX_INT32 = 2_147_483_647


@router.post(
    "/webhook",
    response_model=PaymentWebhookResponse,
    responses={
        400: ERROR_RESPONSES[400],
        401: ERROR_RESPONSES[401],
        404: ERROR_RESPONSES[404],
        422: ERROR_RESPONSES[422],
        503: ERROR_RESPONSES[503],
    },
    openapi_extra={
        "requestBody": {
            "required": True,
            "content": {
                "application/json": {
                    "schema": {"$ref": "#/components/schemas/PaymentWebhookRequest"}
                }
            },
        }
    },
    summary="Process a signed payment webhook event idempotently",
)
async def payment_webhook(
    request: Request,
    x_signature: str | None = Header(default=None, alias="X-Signature"),
    pool: asyncpg.Pool = Depends(get_db_pool),
    redis: Redis = Depends(get_redis),
    settings: Settings = Depends(get_settings),
) -> PaymentWebhookResponse:
    """Verify HMAC-SHA256 over the raw body before parsing, then process idempotently."""
    raw_body = await request.body()
    verify_webhook_signature(
        secret=settings.payment_webhook_secret,
        header_value=x_signature,
        raw_body=raw_body,
    )

    try:
        payload = json.loads(raw_body)
    except ValueError as exc:
        raise AppError(400, "VALIDATION_ERROR", "Webhook body must be valid JSON") from exc

    if not isinstance(payload, dict):
        raise AppError(400, "VALIDATION_ERROR", "Webhook body must be a JSON object")

    event_id = payload.get("id")
    event_type = payload.get("type")
    if not isinstance(event_id, str) or not event_id.strip():
        raise AppError(400, "VALIDATION_ERROR", "Webhook id must be a non-empty string")
    if not isinstance(event_type, str) or not event_type.strip():
        raise AppError(400, "VALIDATION_ERROR", "Webhook type must be a non-empty string")

    if event_type != "payment.succeeded":
        return PaymentWebhookResponse(status="ignored")

    data = payload.get("data")
    if not isinstance(data, dict):
        raise AppError(400, "VALIDATION_ERROR", "Webhook data must be an object")

    order_id = data.get("order_id")
    amount = data.get("amount")
    if not isinstance(order_id, str) or not order_id.strip():
        raise AppError(400, "VALIDATION_ERROR", "data.order_id must be a non-empty string")
    if isinstance(amount, bool) or not isinstance(amount, int) or amount < 0 or amount > _MAX_INT32:
        raise AppError(400, "VALIDATION_ERROR", "data.amount must be a non-negative integer")

    result = await process_payment_succeeded(
        pool,
        event_id=event_id.strip(),
        order_id=order_id.strip(),
        amount=amount,
    )
    if result.order_id is not None and result.status in ("processed", "refund_required"):
        await publish_order_status_event(
            pool if result.tracking_snapshot is None else None,
            redis,
            order_id=result.order_id,
            avg_speed_kmh=settings.avg_speed_kmh,
            snapshot=result.tracking_snapshot,
        )
    return PaymentWebhookResponse(
        status=result.status,
        order_id=result.order_id,
        payment_status=result.payment_status,
    )
