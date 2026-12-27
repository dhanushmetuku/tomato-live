"""Unit tests for ETA math and integration tests for SSE live order tracking."""

from __future__ import annotations

import asyncio
import json
import secrets
import time
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg
import httpx
import pytest
from fastapi import FastAPI
from redis.asyncio import Redis

from app.config import Settings
from app.domain.dispatch import process_next_dispatch_job
from app.domain.eta import compute_eta, haversine_km, road_distance_km
from app.domain.payments import compute_webhook_signature
from app.domain.tracking import stream_order_tracking

AppClientFactory = Callable[..., AsyncIterator[tuple[FastAPI, httpx.AsyncClient]]]
SettingsFactory = Callable[..., Settings]


def test_haversine_and_road_distance_unit() -> None:
    d_zero = haversine_km(12.9716, 77.5946, 12.9716, 77.5946)
    assert d_zero == pytest.approx(0.0, abs=1e-9)

    # 1 degree of latitude is ~111.19 km.
    d_lat = haversine_km(12.0, 77.0, 13.0, 77.0)
    assert d_lat == pytest.approx(111.195, rel=1e-2)
    assert road_distance_km(12.0, 77.0, 13.0, 77.0) == pytest.approx(d_lat * 1.3, rel=1e-6)


def test_compute_eta_rules_unit() -> None:
    now = datetime(2026, 12, 26, 12, 0, tzinfo=UTC)
    rest = (12.9716, 77.5946)
    drop = (12.9916, 77.5946)  # ~2.22 km straight, ~2.89 km road (~520 s at 20 km/h)
    far_rider = (12.9316, 77.5946)
    near_rider = (12.9816, 77.5946)

    no_rider = compute_eta(
        status="READY",
        rest_lat=rest[0],
        rest_lng=rest[1],
        drop_lat=drop[0],
        drop_lng=drop[1],
        prep_minutes=15,
        rider_id=None,
        rider_lat=None,
        rider_lng=None,
        created_at=now - timedelta(minutes=20),
        avg_speed_kmh=20.0,
        now=now,
    )
    assert no_rider.excludes_assignment is True
    assert no_rider.note is not None and "assignment" in no_rider.note.lower()
    assert no_rider.eta_seconds is not None and no_rider.eta_seconds > 450

    with_rider_prep_longer = compute_eta(
        status="ACCEPTED",
        rest_lat=rest[0],
        rest_lng=rest[1],
        drop_lat=drop[0],
        drop_lng=drop[1],
        prep_minutes=15,
        rider_id="r1",
        rider_lat=near_rider[0],
        rider_lng=near_rider[1],
        created_at=now - timedelta(minutes=2),
        accepted_at=now - timedelta(minutes=2),
        avg_speed_kmh=20.0,
        now=now,
    )
    assert with_rider_prep_longer.excludes_assignment is False
    # 13 min remaining prep dominates shorter rider-to-restaurant trip.
    assert with_rider_prep_longer.eta_seconds is not None
    assert with_rider_prep_longer.eta_seconds >= 13 * 60 + 450

    # Overdue prep never goes negative.
    overdue = compute_eta(
        status="ACCEPTED",
        rest_lat=rest[0],
        rest_lng=rest[1],
        drop_lat=drop[0],
        drop_lng=drop[1],
        prep_minutes=10,
        rider_id="r1",
        rider_lat=rest[0],
        rider_lng=rest[1],
        created_at=now - timedelta(hours=1),
        accepted_at=now - timedelta(hours=1),
        avg_speed_kmh=20.0,
        now=now,
    )
    assert overdue.eta_seconds is not None and overdue.eta_seconds >= 0

    picked_far = compute_eta(
        status="PICKED_UP",
        rest_lat=rest[0],
        rest_lng=rest[1],
        drop_lat=drop[0],
        drop_lng=drop[1],
        prep_minutes=15,
        rider_id="r1",
        rider_lat=far_rider[0],
        rider_lng=far_rider[1],
        created_at=now - timedelta(minutes=10),
        avg_speed_kmh=20.0,
        now=now,
    )
    picked_near = compute_eta(
        status="PICKED_UP",
        rest_lat=rest[0],
        rest_lng=rest[1],
        drop_lat=drop[0],
        drop_lng=drop[1],
        prep_minutes=15,
        rider_id="r1",
        rider_lat=near_rider[0],
        rider_lng=near_rider[1],
        created_at=now - timedelta(minutes=10),
        avg_speed_kmh=20.0,
        now=now,
    )
    assert picked_far.eta_seconds is not None and picked_near.eta_seconds is not None
    assert picked_near.eta_seconds < picked_far.eta_seconds

    delivered = compute_eta(
        status="DELIVERED",
        rest_lat=rest[0],
        rest_lng=rest[1],
        drop_lat=drop[0],
        drop_lng=drop[1],
        prep_minutes=15,
        rider_id="r1",
        rider_lat=drop[0],
        rider_lng=drop[1],
        created_at=now,
        now=now,
    )
    assert delivered.eta_seconds == 0

    cancelled = compute_eta(
        status="CANCELLED",
        rest_lat=rest[0],
        rest_lng=rest[1],
        drop_lat=drop[0],
        drop_lng=drop[1],
        prep_minutes=15,
        rider_id=None,
        rider_lat=None,
        rider_lng=None,
        created_at=now,
        now=now,
    )
    assert cancelled.eta_seconds is None


def _parse_sse_frame(raw: str) -> tuple[str, dict[str, Any]]:
    event_name = ""
    data_str = ""
    for line in raw.splitlines():
        if line.startswith("event: "):
            event_name = line[7:].strip()
        elif line.startswith("data: "):
            data_str = line[6:].strip()
    return event_name, json.loads(data_str)


class _DummyRequest:
    def __init__(self) -> None:
        self.disconnected = False

    async def is_disconnected(self) -> bool:
        return self.disconnected


async def _setup_order_and_rider(
    client: httpx.AsyncClient,
    secret: str,
) -> tuple[str, dict[str, Any], dict[str, Any], dict[str, Any], dict[str, Any]]:
    actors = (
        await client.post(
            "/api/eval/actors",
            json={
                "riders": 1,
                "restaurants": 1,
                "customers": 2,
                "near": {"lat": 12.9716, "lng": 77.5946},
                "rider_capacity": 2,
            },
        )
    ).json()
    cust1, cust2 = actors["customers"][0], actors["customers"][1]
    rest = actors["restaurants"][0]
    rider = actors["riders"][0]

    order = (
        await client.post(
            "/api/orders",
            json={
                "restaurant_id": rest["id"],
                "items": [{"name": "Dosa", "quantity": 1, "unit_price": 180}],
                "delivery": {"lat": 13.0016, "lng": 77.5946},
            },
            headers={
                "Authorization": f"Bearer {cust1['token']}",
                "Idempotency-Key": f"sse-{secrets.token_hex(6)}",
            },
        )
    ).json()
    order_id = str(order["id"])

    raw = json.dumps(
        {
            "id": f"evt-{secrets.token_hex(6)}",
            "type": "payment.succeeded",
            "data": {"order_id": order_id, "amount": order["total"]},
        }
    ).encode("utf-8")
    ts = int(time.time())
    sig = compute_webhook_signature(secret, ts, raw)
    assert (
        await client.post(
            "/api/payments/webhook",
            content=raw,
            headers={"Content-Type": "application/json", "X-Signature": f"t={ts},v1={sig}"},
        )
    ).status_code == 200
    return order_id, cust1, cust2, rest, rider


async def test_track_auth_checks(app_client: AppClientFactory) -> None:
    secret = secrets.token_hex(16)
    async with app_client(eval_enabled=True, payment_webhook_secret=secret) as (_app, client):
        order_id, _c1, c2, rest, rider = await _setup_order_and_rider(client, secret)

        for unauthorized in (c2, rest, rider):
            resp = await client.get(
                f"/api/orders/{order_id}/track",
                headers={"Authorization": f"Bearer {unauthorized['token']}"},
            )
            assert resp.status_code == 403

        missing = await client.get(
            "/api/orders/00000000-0000-0000-0000-000000000099/track",
            headers={"Authorization": f"Bearer {c2['token']}"},
        )
        assert missing.status_code == 404


async def test_sse_stream_delivers_snapshot_status_location_eta_and_closes(
    app_client: AppClientFactory,
    make_settings: SettingsFactory,
    db_pool: asyncpg.Pool,
    redis_client: Redis,
) -> None:
    secret = secrets.token_hex(16)
    settings = make_settings(eval_enabled=True, payment_webhook_secret=secret)
    async with app_client(eval_enabled=True, payment_webhook_secret=secret) as (app, client):
        order_id, c1, _c2, rest, rider = await _setup_order_and_rider(client, secret)
        rest_h = {"Authorization": f"Bearer {rest['token']}"}
        rider_h = {"Authorization": f"Bearer {rider['token']}"}

        # Seed rider online before dispatch.
        await client.post(
            f"/api/riders/{rider['id']}/location",
            json={"lat": 12.9616, "lng": 77.5946},
            headers=rider_h,
        )

        dummy_req = _DummyRequest()
        gen = stream_order_tracking(
            request=dummy_req,  # type: ignore[arg-type]
            pool=app.state.db_pool,
            redis=app.state.redis,
            order_id=order_id,
            avg_speed_kmh=20.0,
            snapshot_interval_seconds=60.0,
            heartbeat_interval_seconds=60.0,
        )

        frames: list[tuple[str, dict[str, Any]]] = []

        async def _consume() -> None:
            async for raw in gen:
                if raw.startswith(":"):
                    continue
                frames.append(_parse_sse_frame(raw))

        consumer = asyncio.create_task(_consume())
        # Allow initial snapshot to be sent, then confirm no DB connection stays checked out.
        await asyncio.sleep(0.2)
        assert app.state.db_pool.get_size() == app.state.db_pool.get_idle_size()

        await client.post(
            f"/api/orders/{order_id}/status",
            json={"status": "ACCEPTED"},
            headers=rest_h,
        )
        await client.post(
            f"/api/orders/{order_id}/status",
            json={"status": "READY"},
            headers=rest_h,
        )
        assert await process_next_dispatch_job(db_pool, redis_client, settings) is True
        offer_id = (await client.get(f"/api/riders/{rider['id']}/offers", headers=rider_h)).json()[
            "offers"
        ][0]["offer_id"]
        assert (
            await client.post(
                f"/api/riders/{rider['id']}/offers/{offer_id}/accept",
                headers=rider_h,
            )
        ).status_code == 200
        await client.post(
            f"/api/orders/{order_id}/status",
            json={"status": "PICKED_UP"},
            headers=rider_h,
        )
        await asyncio.sleep(0.1)

        # Two pings moving closer to drop (13.0016, 77.5946).
        await client.post(
            f"/api/riders/{rider['id']}/location",
            json={"lat": 12.9716, "lng": 77.5946},
            headers=rider_h,
        )
        await client.post(
            f"/api/riders/{rider['id']}/location",
            json={"lat": 12.9966, "lng": 77.5946},
            headers=rider_h,
        )
        await asyncio.sleep(0.1)

        await client.post(
            f"/api/orders/{order_id}/status",
            json={"status": "DELIVERED"},
            headers=rider_h,
        )
        await asyncio.wait_for(consumer, timeout=5.0)

        assert frames[0][0] == "snapshot"
        assert frames[0][1]["excludes_assignment"] is True

        event_names = [name for name, _ in frames]
        assert "status" in event_names
        assert "location" in event_names
        assert "eta" in event_names

        for _name, payload in frames:
            assert payload["order_id"] == order_id
            assert "status" in payload

        # Confirm ETA decreased as the rider moved closer after PICKED_UP.
        pickup_etas = [
            p["eta_seconds"]
            for name, p in frames
            if name == "eta" and p["status"] == "PICKED_UP" and p["eta_seconds"] is not None
        ]
        assert len(pickup_etas) >= 2
        assert pickup_etas[-1] < pickup_etas[0]

        assert frames[-2][0] == "status" and frames[-2][1]["status"] == "DELIVERED"

        # Calling HTTP SSE endpoint on a terminal order returns 200 and closes cleanly.
        http_sse = await client.get(
            f"/api/orders/{order_id}/track",
            headers={"Authorization": f"Bearer {c1['token']}"},
        )
        assert http_sse.status_code == 200
        assert http_sse.headers["content-type"].startswith("text/event-stream")
        assert "event: snapshot" in http_sse.text
        assert '"status":"DELIVERED"' in http_sse.text


async def test_sse_periodic_snapshot_recovers_missed_pubsub_and_closes(
    app_client: AppClientFactory,
    db_pool: asyncpg.Pool,
) -> None:
    secret = secrets.token_hex(16)
    async with app_client(eval_enabled=True, payment_webhook_secret=secret) as (app, client):
        order_id, _c1, _c2, _rest, _rider = await _setup_order_and_rider(client, secret)

        gen = stream_order_tracking(
            request=_DummyRequest(),  # type: ignore[arg-type]
            pool=app.state.db_pool,
            redis=app.state.redis,
            order_id=order_id,
            avg_speed_kmh=20.0,
            snapshot_interval_seconds=0.3,
            heartbeat_interval_seconds=0.25,
        )

        # Read initial snapshot.
        first_raw = await anext(gen)
        name, payload = _parse_sse_frame(first_raw)
        assert name == "snapshot" and payload["status"] == "PLACED"

        # Simulate lost pub/sub by updating status directly in PostgreSQL.
        async with db_pool.acquire() as conn:
            await conn.execute(
                "UPDATE orders SET status = 'CANCELLED' WHERE id = $1::uuid",
                order_id,
            )

        saw_cancelled_snapshot = False
        async for raw in gen:
            if raw.startswith(":"):
                continue
            ev_name, ev_payload = _parse_sse_frame(raw)
            if ev_name == "snapshot" and ev_payload["status"] == "CANCELLED":
                saw_cancelled_snapshot = True

        assert saw_cancelled_snapshot is True


async def test_mutations_use_single_pool_acquire_and_publish_status(
    app_client: AppClientFactory,
    db_pool: asyncpg.Pool,
    redis_client: Redis,
    make_settings: SettingsFactory,
) -> None:
    """Webhook, status transitions, and offer accept must acquire 1 DB conn, not 2."""
    secret = secrets.token_hex(16)
    settings = make_settings(eval_enabled=True, payment_webhook_secret=secret)
    async with app_client(eval_enabled=True, payment_webhook_secret=secret) as (app, client):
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
        rider = actors["riders"][0]
        rider_h = {"Authorization": f"Bearer {rider['token']}"}

        await client.post(
            f"/api/riders/{rider['id']}/location",
            json={"lat": 12.9716, "lng": 77.5946},
            headers=rider_h,
        )
        order = (
            await client.post(
                "/api/orders",
                json={
                    "restaurant_id": actors["restaurants"][0]["id"],
                    "items": [{"name": "Idli", "quantity": 1, "unit_price": 80}],
                    "delivery": {"lat": 12.978, "lng": 77.600},
                },
                headers={**cust_h, "Idempotency-Key": "fix2-single-acq"},
            )
        ).json()
        order_id = order["id"]

        pubsub = redis_client.pubsub()
        await pubsub.subscribe(f"order:{order_id}")
        try:
            acquires = 0
            orig_acquire = asyncpg.Pool.acquire

            def _counting_acquire(self: asyncpg.Pool, *args: Any, **kwargs: Any) -> Any:
                nonlocal acquires
                if self is app.state.db_pool:
                    acquires += 1
                return orig_acquire(self, *args, **kwargs)

            asyncpg.Pool.acquire = _counting_acquire  # type: ignore[method-assign]
            try:
                raw = json.dumps(
                    {
                        "id": "evt-fix2-1",
                        "type": "payment.succeeded",
                        "data": {"order_id": order_id, "amount": 80},
                    }
                ).encode("utf-8")
                ts = int(time.time())
                sig = compute_webhook_signature(secret, ts, raw)
                acquires = 0
                assert (
                    await client.post(
                        "/api/payments/webhook",
                        content=raw,
                        headers={
                            "Content-Type": "application/json",
                            "X-Signature": f"t={ts},v1={sig}",
                        },
                    )
                ).status_code == 200
                assert acquires == 1, f"webhook acquired {acquires} connections"

                for target in ("ACCEPTED", "READY"):
                    acquires = 0
                    assert (
                        await client.post(
                            f"/api/orders/{order_id}/status",
                            json={"status": target},
                            headers=rest_h,
                        )
                    ).status_code == 200
                    assert acquires == 1, f"status {target} acquired {acquires} connections"

                assert await process_next_dispatch_job(db_pool, redis_client, settings) is True
                offer_id = (
                    await client.get(f"/api/riders/{rider['id']}/offers", headers=rider_h)
                ).json()["offers"][0]["offer_id"]

                acquires = 0
                assert (
                    await client.post(
                        f"/api/riders/{rider['id']}/offers/{offer_id}/accept",
                        headers=rider_h,
                    )
                ).status_code == 200
                assert acquires == 1, f"accept acquired {acquires} connections"
            finally:
                asyncpg.Pool.acquire = orig_acquire  # type: ignore[method-assign]

            # Confirm status events were still published to Redis pub/sub.
            events: list[dict[str, Any]] = []
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline and len(events) < 4:
                msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=0.2)
                if msg is not None and msg.get("type") == "message":
                    events.append(json.loads(msg["data"]))
            assert any(ev.get("payment_status") == "SUCCEEDED" for ev in events)
            assert any(ev.get("status") == "READY" for ev in events)
        finally:
            await pubsub.aclose()
