"""Unit and integration tests for signed, idempotent payment webhooks."""

from __future__ import annotations

import asyncio
import json
import secrets
import time
from collections.abc import AsyncIterator, Callable
from typing import Any

import asyncpg
import httpx
import pytest
from fastapi import FastAPI

from app.domain.payments import compute_webhook_signature, verify_webhook_signature
from app.errors import AppError

AppClientFactory = Callable[..., AsyncIterator[tuple[FastAPI, httpx.AsyncClient]]]


def _sign(secret: str, raw_body: bytes, ts: int | None = None) -> str:
    timestamp = int(time.time()) if ts is None else ts
    sig = compute_webhook_signature(secret, timestamp, raw_body)
    return f"t={timestamp},v1={sig}"


def test_webhook_signature_unit() -> None:
    secret = secrets.token_hex(16)
    body = b'{"id":"evt_1","type":"payment.succeeded"}'
    now = 1_700_000_000

    valid = _sign(secret, body, ts=now - 299)
    verified = verify_webhook_signature(
        secret=secret,
        header_value=valid,
        raw_body=body,
        now_unix=now,
    )
    assert verified == now - 299

    for bad_header in (None, "", "bad", "t=abc,v1=" + "a" * 64, "t=123", "v1=" + "a" * 64):
        with pytest.raises(AppError) as exc_info:
            verify_webhook_signature(
                secret=secret,
                header_value=bad_header,
                raw_body=body,
                now_unix=now,
            )
        assert exc_info.value.status_code == 401

    # Tampered body fails with 401.
    with pytest.raises(AppError) as exc_info:
        verify_webhook_signature(
            secret=secret,
            header_value=_sign(secret, body, ts=now),
            raw_body=body + b" ",
            now_unix=now,
        )
    assert exc_info.value.status_code == 401

    # Forged signature with stale timestamp still returns 401 (never leaks timestamp check).
    with pytest.raises(AppError) as exc_info:
        verify_webhook_signature(
            secret=secret,
            header_value=_sign("wrong-secret", body, ts=now - 500),
            raw_body=body,
            now_unix=now,
        )
    assert exc_info.value.status_code == 401

    # Valid signature older/newer than 300s returns 400.
    for stale_ts in (now - 301, now + 301):
        with pytest.raises(AppError) as exc_info:
            verify_webhook_signature(
                secret=secret,
                header_value=_sign(secret, body, ts=stale_ts),
                raw_body=body,
                now_unix=now,
            )
        assert exc_info.value.status_code == 400
        assert exc_info.value.code == "WEBHOOK_TIMESTAMP_EXPIRED"


async def _create_order(
    client: httpx.AsyncClient,
) -> tuple[str, int, dict[str, str], dict[str, str]]:
    actors = (
        await client.post(
            "/api/eval/actors",
            json={
                "riders": 1,
                "restaurants": 1,
                "customers": 1,
                "near": {"lat": 12.9716, "lng": 77.5946},
                "rider_capacity": 2,
            },
        )
    ).json()
    cust_h = {"Authorization": f"Bearer {actors['customers'][0]['token']}"}
    rest_h = {"Authorization": f"Bearer {actors['restaurants'][0]['token']}"}
    order = (
        await client.post(
            "/api/orders",
            json={
                "restaurant_id": actors["restaurants"][0]["id"],
                "items": [{"name": "Biryani", "quantity": 2, "unit_price": 210}],
                "delivery": {"lat": 12.98, "lng": 77.60},
            },
            headers={**cust_h, "Idempotency-Key": f"pay-{secrets.token_hex(6)}"},
        )
    ).json()
    return order["id"], order["total"], cust_h, rest_h


async def _post_webhook(
    client: httpx.AsyncClient,
    secret: str,
    payload: dict[str, Any],
    *,
    raw_bytes: bytes | None = None,
    ts: int | None = None,
    override_sig: str | None = None,
) -> httpx.Response:
    raw = raw_bytes if raw_bytes is not None else json.dumps(payload).encode("utf-8")
    sig = override_sig if override_sig is not None else _sign(secret, raw, ts=ts)
    return await client.post(
        "/api/payments/webhook",
        content=raw,
        headers={"Content-Type": "application/json", "X-Signature": sig},
    )


async def test_webhook_happy_path_raw_bytes_and_concurrent_replay(
    app_client: AppClientFactory,
    db_pool: asyncpg.Pool,
) -> None:
    secret = secrets.token_hex(24)
    async with app_client(eval_enabled=True, payment_webhook_secret=secret) as (_app, client):
        order_id, total, _cust_h, rest_h = await _create_order(client)

        # Pretty-printed raw bytes prove HMAC is verified against exact bytes received.
        payload = {
            "id": "evt_raw_1",
            "type": "payment.succeeded",
            "data": {"order_id": order_id, "amount": total},
        }
        pretty = json.dumps(payload, indent=4).encode("utf-8")

        responses = await asyncio.gather(
            *(_post_webhook(client, secret, payload, raw_bytes=pretty) for _ in range(10))
        )
        assert all(r.status_code == 200 for r in responses)
        outcomes = [r.json()["status"] for r in responses]
        assert outcomes.count("processed") == 1
        assert outcomes.count("duplicate") == 9

        # Distinct event id for already-paid order leaves it SUCCEEDED.
        second = await _post_webhook(
            client,
            secret,
            {
                "id": "evt_raw_2",
                "type": "payment.succeeded",
                "data": {"order_id": order_id, "amount": total},
            },
        )
        assert second.status_code == 200
        assert second.json()["status"] == "already_paid"

        # Restaurant can now accept the paid order.
        accepted = await client.post(
            f"/api/orders/{order_id}/status",
            json={"status": "ACCEPTED"},
            headers=rest_h,
        )
        assert accepted.status_code == 200
        assert accepted.json()["status"] == "ACCEPTED"

    async with db_pool.acquire() as conn:
        assert await conn.fetchval("SELECT count(*) FROM payment_events") == 2


async def test_webhook_rejects_forged_stale_ignored_unknown_and_mismatch(
    app_client: AppClientFactory,
    db_pool: asyncpg.Pool,
) -> None:
    secret = secrets.token_hex(24)
    async with app_client(eval_enabled=True, payment_webhook_secret=secret) as (_app, client):
        order_id, total, _cust_h, _rest_h = await _create_order(client)

        valid_payload = {
            "id": "evt_check_1",
            "type": "payment.succeeded",
            "data": {"order_id": order_id, "amount": total},
        }

        forged = await _post_webhook(
            client,
            secret,
            valid_payload,
            override_sig=_sign("wrong", json.dumps(valid_payload).encode("utf-8")),
        )
        assert forged.status_code == 401

        stale = await _post_webhook(client, secret, valid_payload, ts=int(time.time()) - 400)
        assert stale.status_code == 400

        ignored = await _post_webhook(
            client,
            secret,
            {"id": "evt_ign", "type": "payment.failed", "data": {}},
        )
        assert ignored.status_code == 200
        assert ignored.json() == {
            "status": "ignored",
            "order_id": None,
            "payment_status": None,
        }

        unknown_order = await _post_webhook(
            client,
            secret,
            {
                "id": "evt_404",
                "type": "payment.succeeded",
                "data": {"order_id": "00000000-0000-0000-0000-000000000099", "amount": total},
            },
        )
        assert unknown_order.status_code == 404

        mismatch_payload = {
            "id": "evt_mismatch",
            "type": "payment.succeeded",
            "data": {"order_id": order_id, "amount": total + 1},
        }
        mismatch = await _post_webhook(client, secret, mismatch_payload)
        assert mismatch.status_code == 422

        # Because 422 rolled back payment_events, the same event id succeeds once corrected.
        fixed = await _post_webhook(
            client,
            secret,
            {
                "id": "evt_mismatch",
                "type": "payment.succeeded",
                "data": {"order_id": order_id, "amount": total},
            },
        )
        assert fixed.status_code == 200
        assert fixed.json()["status"] == "processed"

    async with db_pool.acquire() as conn:
        assert await conn.fetchval("SELECT count(*) FROM payment_events") == 1


async def test_webhook_for_cancelled_order_marks_refund_required(
    app_client: AppClientFactory,
    db_pool: asyncpg.Pool,
) -> None:
    secret = secrets.token_hex(24)
    async with app_client(eval_enabled=True, payment_webhook_secret=secret) as (_app, client):
        order_id, total, cust_h, _rest_h = await _create_order(client)

        cancel = await client.post(
            f"/api/orders/{order_id}/status",
            json={"status": "CANCELLED"},
            headers=cust_h,
        )
        assert cancel.status_code == 200

        resp = await _post_webhook(
            client,
            secret,
            {
                "id": "evt_refund_1",
                "type": "payment.succeeded",
                "data": {"order_id": order_id, "amount": total},
            },
        )
        assert resp.status_code == 200
        assert resp.json()["status"] == "refund_required"
        assert resp.json()["payment_status"] == "REFUND_REQUIRED"

    async with db_pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT status, payment_status FROM orders WHERE id = $1::uuid",
            order_id,
        )
        assert row["status"] == "CANCELLED"
        assert row["payment_status"] == "REFUND_REQUIRED"


async def test_webhook_fails_closed_when_secret_unset(app_client: AppClientFactory) -> None:
    async with app_client(payment_webhook_secret="") as (_app, client):
        resp = await client.post("/api/payments/webhook", content=b"{}")
        assert resp.status_code == 503
        assert resp.json()["error"]["code"] == "WEBHOOK_NOT_CONFIGURED"
