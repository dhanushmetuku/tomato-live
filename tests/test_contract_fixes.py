"""Regression tests for the 5 API/OpenAPI contract fixes."""

from __future__ import annotations

import json
import secrets
import time
from collections.abc import AsyncIterator, Callable
from typing import Any

import httpx
from fastapi import FastAPI

from app.domain.payments import compute_webhook_signature

AppClientFactory = Callable[..., AsyncIterator[tuple[FastAPI, httpx.AsyncClient]]]


async def _provision(client: httpx.AsyncClient) -> dict[str, list[dict[str, Any]]]:
    resp = await client.post(
        "/api/eval/actors",
        json={
            "riders": 1,
            "restaurants": 1,
            "customers": 1,
            "near": {"lat": 12.9716, "lng": 77.5946},
            "rider_capacity": 2,
        },
    )
    assert resp.status_code == 200
    return resp.json()  # type: ignore[no-any-return]


async def test_1_order_defaults_minimal_body_and_zero_total_payment(
    app_client: AppClientFactory,
) -> None:
    """POST /api/orders requires only restaurant_id; defaults work with total=0 payment."""
    secret = secrets.token_hex(16)
    async with app_client(eval_enabled=True, payment_webhook_secret=secret) as (_app, client):
        actors = await _provision(client)
        cust_h = {"Authorization": f"Bearer {actors['customers'][0]['token']}"}
        rest_h = {"Authorization": f"Bearer {actors['restaurants'][0]['token']}"}
        rest_id = actors["restaurants"][0]["id"]

        # Minimal body with only restaurant_id succeeds with empty items and total=0.
        create = await client.post(
            "/api/orders",
            json={"restaurant_id": rest_id},
            headers={**cust_h, "Idempotency-Key": "minimal-1"},
        )
        assert create.status_code == 201
        order = create.json()
        assert order["items"] == []
        assert order["total"] == 0
        assert -90.0 <= order["delivery"]["lat"] <= 90.0
        assert -180.0 <= order["delivery"]["lng"] <= 180.0
        # Default delivery sits near the seeded restaurant (~12.9716, 77.5946).
        assert abs(order["delivery"]["lat"] - 12.9716) < 0.02
        assert abs(order["delivery"]["lng"] - 77.5946) < 0.02

        # Replay with same minimal body returns 200 with same order id.
        replay = await client.post(
            "/api/orders",
            json={"restaurant_id": rest_id},
            headers={**cust_h, "Idempotency-Key": "minimal-1"},
        )
        assert replay.status_code == 200
        assert replay.json()["id"] == order["id"]

        # Fields that are supplied are still validated.
        bad_item = await client.post(
            "/api/orders",
            json={
                "restaurant_id": rest_id,
                "items": [{"name": "", "quantity": 0, "unit_price": -1}],
            },
            headers={**cust_h, "Idempotency-Key": "minimal-bad-item"},
        )
        assert bad_item.status_code == 400

        bad_delivery = await client.post(
            "/api/orders",
            json={"restaurant_id": rest_id, "delivery": {"lat": 95.0, "lng": 77.5}},
            headers={**cust_h, "Idempotency-Key": "minimal-bad-del"},
        )
        assert bad_delivery.status_code == 400

        # Payment webhook works cleanly when total is 0 and unlocks ACCEPTED.
        raw = json.dumps(
            {
                "id": "evt-zero-1",
                "type": "payment.succeeded",
                "data": {"order_id": order["id"], "amount": 0},
            }
        ).encode("utf-8")
        ts = int(time.time())
        sig = compute_webhook_signature(secret, ts, raw)
        pay = await client.post(
            "/api/payments/webhook",
            content=raw,
            headers={"Content-Type": "application/json", "X-Signature": f"t={ts},v1={sig}"},
        )
        assert pay.status_code == 200
        assert pay.json()["payment_status"] == "SUCCEEDED"

        accepted = await client.post(
            f"/api/orders/{order['id']}/status",
            json={"status": "ACCEPTED"},
            headers=rest_h,
        )
        assert accepted.status_code == 200
        assert accepted.json()["status"] == "ACCEPTED"


async def test_2_openapi_removes_http_validation_error_and_uses_error_response(
    app_client: AppClientFactory,
) -> None:
    """OpenAPI must not expose HTTPValidationError or ValidationError; defaults use 400."""
    async with app_client() as (_app, client):
        schema = (await client.get("/openapi.json")).json()
        components = schema.get("components", {}).get("schemas", {})
        assert "HTTPValidationError" not in components
        assert "ValidationError" not in components
        assert "ErrorResponse" in components

        for path, path_item in schema["paths"].items():
            for method, operation in path_item.items():
                if not isinstance(operation, dict):
                    continue
                for status_code, resp_spec in operation.get("responses", {}).items():
                    ref = (
                        resp_spec.get("content", {})
                        .get("application/json", {})
                        .get("schema", {})
                        .get("$ref", "")
                    )
                    assert "HTTPValidationError" not in ref, f"{method} {path} {status_code}"

        # Validation error at runtime returns 400 matching ErrorResponse.
        bad = await client.post("/api/auth/login", json={"email": "bad"})
        assert bad.status_code == 400
        assert set(bad.json().keys()) == {"error", "request_id"}


async def test_3_webhook_body_documented_and_raw_bytes_still_verified(
    app_client: AppClientFactory,
) -> None:
    """POST /api/payments/webhook documents requestBody while verifying raw bytes first."""
    secret = secrets.token_hex(16)
    async with app_client(payment_webhook_secret=secret) as (_app, client):
        schema = (await client.get("/openapi.json")).json()
        op = schema["paths"]["/api/payments/webhook"]["post"]
        assert "requestBody" in op
        req_body = op["requestBody"]
        assert req_body["required"] is True
        body_schema = req_body["content"]["application/json"]["schema"]
        if "$ref" in body_schema:
            ref_name = body_schema["$ref"].rsplit("/", 1)[-1]
            body_schema = schema["components"]["schemas"][ref_name]
        assert {"id", "type", "data"} <= set(body_schema["properties"].keys())

        # Malformed JSON with invalid signature must still fail with 401 (raw bytes verified first).
        forged = await client.post(
            "/api/payments/webhook",
            content=b"{not-json",
            headers={
                "Content-Type": "application/json",
                "X-Signature": f"t={int(time.time())},v1={'0' * 64}",
            },
        )
        assert forged.status_code == 401


async def test_4_idempotency_key_required_in_openapi_and_missing_returns_400(
    app_client: AppClientFactory,
) -> None:
    """Idempotency-Key is marked required in OpenAPI and missing header still returns 400."""
    async with app_client(eval_enabled=True) as (_app, client):
        schema = (await client.get("/openapi.json")).json()
        params = schema["paths"]["/api/orders"]["post"]["parameters"]
        idem_params = [
            p for p in params if p.get("in") == "header" and p.get("name") == "Idempotency-Key"
        ]
        assert len(idem_params) == 1
        assert idem_params[0]["required"] is True
        assert idem_params[0]["schema"]["type"] == "string"

        actors = await _provision(client)
        cust_h = {"Authorization": f"Bearer {actors['customers'][0]['token']}"}
        missing = await client.post(
            "/api/orders",
            json={"restaurant_id": actors["restaurants"][0]["id"]},
            headers=cust_h,
        )
        assert missing.status_code == 400
        assert missing.json()["error"]["code"] == "MISSING_IDEMPOTENCY_KEY"


async def test_5_register_role_documented_as_enum(
    app_client: AppClientFactory,
) -> None:
    """RegisterRequest.role OpenAPI schema lists customer, restaurant, rider (not admin)."""
    async with app_client() as (_app, client):
        schema = (await client.get("/openapi.json")).json()
        reg_schema = schema["components"]["schemas"]["RegisterRequest"]
        assert reg_schema["properties"]["role"]["enum"] == ["customer", "restaurant", "rider"]

        # Runtime still rejects admin self-registration with 403.
        admin_attempt = await client.post(
            "/api/auth/register",
            json={
                "email": "nope-admin@example.com",
                "password": secrets.token_urlsafe(12),
                "role": "admin",
            },
        )
        assert admin_attempt.status_code == 403
        assert admin_attempt.json()["error"]["code"] == "FORBIDDEN"
