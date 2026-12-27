"""Load and invariant simulator for Tomato Live.

Default mode: 100 moving riders (ping every 5 s) and 200 orders.
--load mode:  100 moving riders and 300 orders over 120 seconds.

Exits non-zero if any concurrency, capacity, load-consistency, or stuck-order invariant fails.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import hashlib
import hmac
import json
import math
import os
import random
import sys
import time
from dataclasses import dataclass, field
from typing import Any

import asyncpg
import httpx


def _sign(secret: str, timestamp: int, raw_body: bytes) -> str:
    payload = f"{timestamp}.".encode("ascii") + raw_body
    digest = hmac.new(secret.encode("utf-8"), payload, hashlib.sha256).hexdigest()
    return f"t={timestamp},v1={digest}"


def _format_exc(exc: BaseException) -> str:
    detail = str(exc).strip()
    return f"{type(exc).__name__}: {detail}" if detail else type(exc).__name__


def _percentile(samples: list[float], pct: float) -> float | None:
    if not samples:
        return None
    ordered = sorted(samples)
    idx = min(len(ordered) - 1, max(0, math.ceil((pct / 100.0) * len(ordered)) - 1))
    return round(ordered[idx], 2)


@dataclass
class SimMetrics:
    orders_created: int = 0
    orders_ready: int = 0
    orders_delivered: int = 0
    offers_ignored: int = 0
    offers_expired_409: int = 0
    unexpected_errors: list[str] = field(default_factory=list)
    ping_latencies_ms: list[float] = field(default_factory=list)
    first_offer_latencies_ms: list[float] = field(default_factory=list)
    ready_at_mono: dict[str, float] = field(default_factory=dict)
    first_offer_recorded: set[str] = field(default_factory=set)
    accepted_by_order: dict[str, set[str]] = field(default_factory=dict)
    invariant_failures: list[str] = field(default_factory=list)
    db_samples: int = 0
    max_observed_rider_load: int = 0
    order_ids: set[str] = field(default_factory=set)
    rider_ids: set[str] = field(default_factory=set)


async def _sample_db_invariants(
    pool: asyncpg.Pool,
    metrics: SimMetrics,
    *,
    check_stuck: bool,
) -> None:
    """Verify double-assignment, capacity, load consistency, and stuck-order invariants."""
    if not metrics.order_ids and not metrics.rider_ids:
        return

    metrics.db_samples += 1
    order_list = list(metrics.order_ids)
    rider_list = list(metrics.rider_ids)

    async with pool.acquire() as conn:
        if order_list:
            dup_orders = await conn.fetch(
                """
                SELECT order_id, count(*) AS cnt
                FROM offers
                WHERE order_id = ANY($1::uuid[]) AND status = 'ACCEPTED'
                GROUP BY order_id
                HAVING count(*) > 1
                """,
                order_list,
            )
            for row in dup_orders:
                metrics.invariant_failures.append(
                    f"double_accepted_offer order={row['order_id']} count={row['cnt']}"
                )

        if rider_list:
            load_rows = await conn.fetch(
                """
                SELECT
                    r.id,
                    r.capacity,
                    r.load,
                    (
                        (
                            SELECT count(*) FROM offers o
                            WHERE o.rider_id = r.id AND o.status = 'PENDING'
                        )
                        + (
                            SELECT count(*) FROM orders ord
                            WHERE ord.rider_id = r.id
                              AND ord.status NOT IN ('DELIVERED', 'CANCELLED')
                        )
                    ) AS derived_load
                FROM riders r
                WHERE r.id = ANY($1::uuid[])
                """,
                rider_list,
            )
            for row in load_rows:
                load_val = int(row["load"])
                cap_val = int(row["capacity"])
                derived = int(row["derived_load"])
                if load_val > metrics.max_observed_rider_load:
                    metrics.max_observed_rider_load = load_val
                if load_val < 0 or load_val > cap_val:
                    metrics.invariant_failures.append(
                        f"capacity_violation rider={row['id']} load={load_val} cap={cap_val}"
                    )
                if load_val != derived:
                    metrics.invariant_failures.append(
                        f"load_drift rider={row['id']} load={load_val} derived={derived}"
                    )

            if check_stuck and order_list:
                free_slots = await conn.fetchval(
                    """
                    SELECT COALESCE(SUM(capacity - load), 0)
                    FROM riders
                    WHERE id = ANY($1::uuid[])
                    """,
                    rider_list,
                )
                stuck = await conn.fetch(
                    """
                    SELECT o.id
                    FROM orders o
                    WHERE o.id = ANY($1::uuid[])
                      AND o.status = 'READY'
                      AND o.rider_id IS NULL
                      AND NOT EXISTS (
                          SELECT 1 FROM offers off
                          WHERE off.order_id = o.id
                            AND off.status IN ('PENDING', 'ACCEPTED')
                      )
                    """,
                    order_list,
                )
                if stuck and int(free_slots or 0) > 0:
                    metrics.invariant_failures.append(
                        f"stuck_orders count={len(stuck)} free_slots={int(free_slots or 0)}"
                    )


async def _drive_order_delivery(
    client: httpx.AsyncClient,
    rider_headers: dict[str, str],
    order_id: str,
    rng: random.Random,
    metrics: SimMetrics,
    all_delivered_event: asyncio.Event,
    orders_target: int,
) -> None:
    try:
        await asyncio.sleep(rng.uniform(0.3, 0.8))
        pick = await client.post(
            f"/api/orders/{order_id}/status",
            json={"status": "PICKED_UP"},
            headers=rider_headers,
        )
        if pick.status_code != 200:
            metrics.unexpected_errors.append(f"pickup {order_id}: {pick.status_code} {pick.text}")
            return

        await asyncio.sleep(rng.uniform(0.5, 1.2))
        done = await client.post(
            f"/api/orders/{order_id}/status",
            json={"status": "DELIVERED"},
            headers=rider_headers,
        )
        if done.status_code != 200:
            metrics.unexpected_errors.append(f"deliver {order_id}: {done.status_code} {done.text}")
            return
        metrics.orders_delivered += 1
        if metrics.orders_delivered >= orders_target:
            all_delivered_event.set()
    except Exception as exc:
        metrics.unexpected_errors.append(f"delivery_task {order_id}: {_format_exc(exc)}")


async def _rider_worker(
    client: httpx.AsyncClient,
    rider: dict[str, Any],
    *,
    center_lat: float,
    center_lng: float,
    ignore_rate: float,
    rng: random.Random,
    stop_event: asyncio.Event,
    metrics: SimMetrics,
    delivery_tasks: list[asyncio.Task[None]],
    ready_event: asyncio.Event,
    initial_pings_done: list[int],
    total_riders: int,
    all_delivered_event: asyncio.Event,
    orders_target: int,
) -> None:
    rider_id = str(rider["id"])
    headers = {"Authorization": f"Bearer {rider['token']}"}
    lat = center_lat + rng.uniform(-0.008, 0.008)
    lng = center_lng + rng.uniform(-0.008, 0.008)
    ignored_offers: set[str] = set()
    accepted_offers: set[str] = set()
    next_ping = rng.uniform(0.0, 1.0)
    sent_first_ping = False

    while not stop_event.is_set():
        now = time.monotonic()
        if now >= next_ping:
            lat += rng.uniform(-0.0004, 0.0004)
            lng += rng.uniform(-0.0004, 0.0004)
            started = time.perf_counter()
            try:
                resp = await client.post(
                    f"/api/riders/{rider_id}/location",
                    json={"lat": round(lat, 6), "lng": round(lng, 6)},
                    headers=headers,
                )
                metrics.ping_latencies_ms.append((time.perf_counter() - started) * 1000.0)
                if resp.status_code != 200:
                    metrics.unexpected_errors.append(
                        f"ping {rider_id}: {resp.status_code} {resp.text}"
                    )
            except Exception as exc:
                metrics.unexpected_errors.append(f"ping_exc {rider_id}: {_format_exc(exc)}")

            if not sent_first_ping:
                sent_first_ping = True
                initial_pings_done[0] += 1
                if initial_pings_done[0] >= total_riders:
                    ready_event.set()
            next_ping = now + 5.0

        try:
            offers_resp = await client.get(f"/api/riders/{rider_id}/offers", headers=headers)
            if offers_resp.status_code == 200:
                for item in offers_resp.json().get("offers", []):
                    offer_id = str(item["offer_id"])
                    order_id = str(item["order_id"])

                    if (
                        order_id not in metrics.first_offer_recorded
                        and order_id in metrics.ready_at_mono
                    ):
                        metrics.first_offer_recorded.add(order_id)
                        elapsed_ms = (time.monotonic() - metrics.ready_at_mono[order_id]) * 1000.0
                        metrics.first_offer_latencies_ms.append(elapsed_ms)

                    if offer_id in ignored_offers or offer_id in accepted_offers:
                        continue

                    # Deliberately ignore a slice of offers once to exercise 30 s timeout.
                    if rng.random() < ignore_rate:
                        ignored_offers.add(offer_id)
                        metrics.offers_ignored += 1
                        continue

                    acc = await client.post(
                        f"/api/riders/{rider_id}/offers/{offer_id}/accept",
                        headers=headers,
                    )
                    if acc.status_code == 200:
                        accepted_offers.add(offer_id)
                        metrics.accepted_by_order.setdefault(order_id, set()).add(offer_id)
                        delivery_tasks.append(
                            asyncio.create_task(
                                _drive_order_delivery(
                                    client,
                                    headers,
                                    order_id,
                                    rng,
                                    metrics,
                                    all_delivered_event,
                                    orders_target,
                                )
                            )
                        )
                    elif acc.status_code == 409:
                        metrics.offers_expired_409 += 1
                        ignored_offers.add(offer_id)
                    else:
                        metrics.unexpected_errors.append(
                            f"accept {offer_id}: {acc.status_code} {acc.text}"
                        )
            elif offers_resp.status_code >= 500:
                metrics.unexpected_errors.append(
                    f"offers {rider_id}: {offers_resp.status_code} {offers_resp.text}"
                )
        except Exception as exc:
            metrics.unexpected_errors.append(f"offers_exc {rider_id}: {_format_exc(exc)}")

        await asyncio.sleep(rng.uniform(0.4, 0.8))


async def _drive_order(
    client: httpx.AsyncClient,
    *,
    webhook_secret: str,
    customer: dict[str, Any],
    restaurant: dict[str, Any],
    index: int,
    launch_delay: float,
    center_lat: float,
    center_lng: float,
    rng: random.Random,
    metrics: SimMetrics,
) -> None:
    if launch_delay > 0:
        await asyncio.sleep(launch_delay)

    cust_h = {"Authorization": f"Bearer {customer['token']}"}
    rest_h = {"Authorization": f"Bearer {restaurant['token']}"}
    try:
        create = await client.post(
            "/api/orders",
            json={
                "restaurant_id": restaurant["id"],
                "items": [{"name": f"Dish {index % 5}", "quantity": 1, "unit_price": 200}],
                "delivery": {
                    "lat": round(center_lat + rng.uniform(-0.015, 0.015), 6),
                    "lng": round(center_lng + rng.uniform(-0.015, 0.015), 6),
                },
            },
            headers={**cust_h, "Idempotency-Key": f"sim-{int(time.time() * 1000)}-{index}"},
        )
        if create.status_code not in (200, 201):
            metrics.unexpected_errors.append(f"create {index}: {create.status_code} {create.text}")
            return
        order = create.json()
        order_id = str(order["id"])
        metrics.orders_created += 1
        metrics.order_ids.add(order_id)

        raw = json.dumps(
            {
                "id": f"sim-evt-{int(time.time() * 1000)}-{index}",
                "type": "payment.succeeded",
                "data": {"order_id": order_id, "amount": order["total"]},
            }
        ).encode("utf-8")
        ts = int(time.time())
        sig_header = _sign(webhook_secret, ts, raw)
        pay = await client.post(
            "/api/payments/webhook",
            content=raw,
            headers={"Content-Type": "application/json", "X-Signature": sig_header},
        )
        if pay.status_code != 200:
            metrics.unexpected_errors.append(f"pay {order_id}: {pay.status_code} {pay.text}")
            return

        acc = await client.post(
            f"/api/orders/{order_id}/status",
            json={"status": "ACCEPTED"},
            headers=rest_h,
        )
        if acc.status_code != 200:
            metrics.unexpected_errors.append(f"accept_ord {order_id}: {acc.status_code} {acc.text}")
            return

        await asyncio.sleep(rng.uniform(0.2, 0.8))
        ready = await client.post(
            f"/api/orders/{order_id}/status",
            json={"status": "READY"},
            headers=rest_h,
        )
        if ready.status_code != 200:
            metrics.unexpected_errors.append(f"ready {order_id}: {ready.status_code} {ready.text}")
            return
        metrics.ready_at_mono[order_id] = time.monotonic()
        metrics.orders_ready += 1
    except Exception as exc:
        metrics.unexpected_errors.append(f"order_exc {index}: {_format_exc(exc)}")


async def _run_simulation(args: argparse.Namespace) -> int:
    rng = random.Random(args.seed)  # noqa: S311
    orders_count = 300 if args.load and args.orders is None else (args.orders or 200)
    duration = (
        120.0
        if args.load and args.duration_seconds is None
        else (args.duration_seconds if args.duration_seconds is not None else 60.0)
    )

    webhook_secret = args.webhook_secret or os.environ.get("PAYMENT_WEBHOOK_SECRET", "")
    if not webhook_secret:
        print("ERROR: Set --webhook-secret or PAYMENT_WEBHOOK_SECRET", file=sys.stderr)
        return 2

    database_url = args.database_url or os.environ.get("DATABASE_URL", "")
    db_pool: asyncpg.Pool | None = None
    if database_url:
        db_pool = await asyncpg.create_pool(dsn=database_url, min_size=1, max_size=4)
    else:
        print(
            "WARNING: --database-url / DATABASE_URL not set; "
            "pass an SSH-tunneled Postgres URL to collect DB invariant samples.",
            file=sys.stderr,
        )

    metrics = SimMetrics()
    limits = httpx.Limits(max_connections=200, max_keepalive_connections=120)
    timeout = httpx.Timeout(20.0)
    stop_event = asyncio.Event()
    delivery_tasks: list[asyncio.Task[None]] = []
    ready_event = asyncio.Event()
    all_delivered_event = asyncio.Event()
    initial_pings_done = [0]

    started_wall = time.monotonic()
    orders_creation_elapsed = 0.0
    try:
        async with httpx.AsyncClient(
            base_url=args.base_url.rstrip("/"),
            limits=limits,
            timeout=timeout,
        ) as client:
            eval_resp = await client.post(
                "/api/eval/actors",
                json={
                    "riders": args.riders,
                    "restaurants": args.restaurants,
                    "customers": args.customers,
                    "near": {"lat": args.center_lat, "lng": args.center_lng},
                    "rider_capacity": args.rider_capacity,
                },
            )
            if eval_resp.status_code != 200:
                print(
                    f"ERROR: POST /api/eval/actors failed ({eval_resp.status_code}): "
                    f"{eval_resp.text}",
                    file=sys.stderr,
                )
                return 2
            actors = eval_resp.json()
            riders = actors["riders"]
            restaurants = actors["restaurants"]
            customers = actors["customers"]
            metrics.rider_ids = {str(r["id"]) for r in riders}

            rider_tasks = [
                asyncio.create_task(
                    _rider_worker(
                        client,
                        rider,
                        center_lat=args.center_lat,
                        center_lng=args.center_lng,
                        ignore_rate=args.ignore_rate,
                        rng=rng,
                        stop_event=stop_event,
                        metrics=metrics,
                        delivery_tasks=delivery_tasks,
                        ready_event=ready_event,
                        initial_pings_done=initial_pings_done,
                        total_riders=len(riders),
                        all_delivered_event=all_delivered_event,
                        orders_target=orders_count,
                    )
                )
                for rider in riders
            ]

            async def _sampler() -> None:
                while db_pool is not None and not stop_event.is_set():
                    try:
                        await _sample_db_invariants(db_pool, metrics, check_stuck=False)
                    except Exception as exc:
                        metrics.unexpected_errors.append(f"db_sampler: {_format_exc(exc)}")
                    try:
                        await asyncio.wait_for(stop_event.wait(), timeout=2.0)
                    except TimeoutError:
                        continue

            sampler_task = asyncio.create_task(_sampler()) if db_pool is not None else None

            await asyncio.wait_for(ready_event.wait(), timeout=30.0)

            order_launch_started = time.monotonic()
            order_tasks = [
                asyncio.create_task(
                    _drive_order(
                        client,
                        webhook_secret=webhook_secret,
                        customer=customers[i % len(customers)],
                        restaurant=restaurants[i % len(restaurants)],
                        index=i,
                        launch_delay=(i * duration) / max(1, orders_count),
                        center_lat=args.center_lat,
                        center_lng=args.center_lng,
                        rng=rng,
                        metrics=metrics,
                    )
                )
                for i in range(orders_count)
            ]
            await asyncio.gather(*order_tasks)
            orders_creation_elapsed = round(time.monotonic() - order_launch_started, 2)

            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(
                    all_delivered_event.wait(),
                    timeout=args.drain_timeout_seconds,
                )

            if delivery_tasks:
                await asyncio.gather(*delivery_tasks, return_exceptions=True)

            stop_event.set()
            await asyncio.gather(*rider_tasks, return_exceptions=True)
            if sampler_task is not None:
                await asyncio.gather(sampler_task, return_exceptions=True)

        # Final invariant checks (HTTP-side always, DB-side when database_url provided).
        for oid, offers in metrics.accepted_by_order.items():
            if len(offers) > 1:
                metrics.invariant_failures.append(
                    f"http_double_assign order={oid} offers={sorted(offers)}"
                )

        if metrics.orders_delivered < metrics.orders_created:
            metrics.invariant_failures.append(
                f"incomplete_delivery delivered={metrics.orders_delivered} "
                f"created={metrics.orders_created}"
            )
        if metrics.orders_created < orders_count:
            metrics.invariant_failures.append(
                f"incomplete_creation created={metrics.orders_created} expected={orders_count}"
            )

        if db_pool is not None:
            await _sample_db_invariants(db_pool, metrics, check_stuck=True)
        if metrics.db_samples == 0:
            metrics.invariant_failures.append("zero_db_invariant_samples")
    finally:
        if db_pool is not None:
            await db_pool.close()

    total_seconds = round(time.monotonic() - started_wall, 2)
    summary = {
        "mode": "load" if args.load else "standard",
        "elapsed_seconds": total_seconds,
        "riders": args.riders,
        "orders_target": orders_count,
        "orders_created": metrics.orders_created,
        "orders_creation_elapsed_seconds": orders_creation_elapsed,
        "orders_ready": metrics.orders_ready,
        "orders_delivered": metrics.orders_delivered,
        "offers_ignored_intentionally": metrics.offers_ignored,
        "offers_expired_409": metrics.offers_expired_409,
        "ping_latency_ms": {
            "count": len(metrics.ping_latencies_ms),
            "p50": _percentile(metrics.ping_latencies_ms, 50),
            "p95": _percentile(metrics.ping_latencies_ms, 95),
            "max": round(max(metrics.ping_latencies_ms), 2) if metrics.ping_latencies_ms else None,
        },
        "ready_to_first_offer_ms": {
            "count": len(metrics.first_offer_latencies_ms),
            "p50": _percentile(metrics.first_offer_latencies_ms, 50),
            "p95": _percentile(metrics.first_offer_latencies_ms, 95),
            "max": (
                round(max(metrics.first_offer_latencies_ms), 2)
                if metrics.first_offer_latencies_ms
                else None
            ),
        },
        "db_invariant_samples": metrics.db_samples,
        "max_observed_rider_load": metrics.max_observed_rider_load,
        "unexpected_errors_count": len(metrics.unexpected_errors),
        "unexpected_errors_sample": metrics.unexpected_errors[:10],
        "invariant_failures": sorted(set(metrics.invariant_failures)),
    }
    print(json.dumps(summary, indent=2))
    return 1 if metrics.invariant_failures or metrics.unexpected_errors else 0


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Tomato Live load and invariant simulator")
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--webhook-secret", default="")
    parser.add_argument("--database-url", default="")
    parser.add_argument("--riders", type=int, default=100)
    parser.add_argument("--restaurants", type=int, default=10)
    parser.add_argument("--customers", type=int, default=50)
    parser.add_argument("--rider-capacity", type=int, default=2)
    parser.add_argument("--orders", type=int, default=None)
    parser.add_argument("--duration-seconds", type=float, default=None)
    parser.add_argument("--drain-timeout-seconds", type=float, default=120.0)
    parser.add_argument("--ignore-rate", type=float, default=0.15)
    parser.add_argument("--center-lat", type=float, default=12.9716)
    parser.add_argument("--center-lng", type=float, default=77.5946)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--load", action="store_true", help="Send 300 orders over 2 minutes")
    return parser


def main() -> None:
    args = _build_parser().parse_args()
    raise SystemExit(asyncio.run(_run_simulation(args)))


if __name__ == "__main__":
    main()
