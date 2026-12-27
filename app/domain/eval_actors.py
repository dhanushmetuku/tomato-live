"""Bulk actor provisioning for POST /api/eval/actors."""

from __future__ import annotations

import math
import uuid
from typing import Any

import asyncpg

from app.config import Settings
from app.errors import AppError
from app.infra.db import acquire_connection
from app.infra.security import create_access_token

MAX_EVAL_ACTORS = 1000
# Non-Argon2 sentinel: eval actors use issued JWTs only, so bulk creation avoids 3000 Argon2 hashes
# and password logins for these accounts always fail cleanly.
_EVAL_PASSWORD_SENTINEL = "!eval-token-only"  # noqa: S105
_METERS_PER_DEG_LAT = 111_320.0


def _offset_near(lat: float, lng: float, index: int) -> tuple[float, float]:
    """Place restaurants deterministically within ~600m of the requested point."""
    if index == 0:
        return lat, lng

    angle = index * 2.399963229728653  # golden angle radians for even spread
    radius_m = min(600.0, 40.0 * math.sqrt(index))
    d_lat = (radius_m * math.sin(angle)) / _METERS_PER_DEG_LAT
    cos_lat = max(0.05, abs(math.cos(math.radians(lat))))
    d_lng = (radius_m * math.cos(angle)) / (_METERS_PER_DEG_LAT * cos_lat)

    new_lat = max(-90.0, min(90.0, lat + d_lat))
    new_lng = ((lng + d_lng + 180.0) % 360.0) - 180.0
    return round(new_lat, 6), round(new_lng, 6)


async def create_eval_actors(
    pool: asyncpg.Pool,
    settings: Settings,
    *,
    riders_count: int,
    restaurants_count: int,
    customers_count: int,
    near_lat: float,
    near_lng: float,
    rider_capacity: int,
) -> dict[str, list[dict[str, Any]]]:
    """Bulk insert eval actors and return long-lived JWT tokens. Riders stay offline in Redis."""
    for field_name, count in (
        ("riders", riders_count),
        ("restaurants", restaurants_count),
        ("customers", customers_count),
    ):
        if count < 0 or count > MAX_EVAL_ACTORS:
            raise AppError(
                400,
                "VALIDATION_ERROR",
                f"{field_name} must be between 0 and {MAX_EVAL_ACTORS}",
            )

    if rider_capacity < 1:
        raise AppError(400, "VALIDATION_ERROR", "rider_capacity must be at least 1")

    batch_tag = uuid.uuid4().hex[:8]

    rider_user_ids = [uuid.uuid4() for _ in range(riders_count)]
    rider_ids = [uuid.uuid4() for _ in range(riders_count)]

    rest_user_ids = [uuid.uuid4() for _ in range(restaurants_count)]
    rest_ids = [uuid.uuid4() for _ in range(restaurants_count)]

    customer_ids = [uuid.uuid4() for _ in range(customers_count)]

    user_ids: list[uuid.UUID] = []
    user_roles: list[str] = []
    user_emails: list[str] = []
    user_hashes: list[str] = []

    for i, uid in enumerate(rider_user_ids):
        user_ids.append(uid)
        user_roles.append("rider")
        user_emails.append(f"eval-rider-{batch_tag}-{i}@eval.example.com")
        user_hashes.append(_EVAL_PASSWORD_SENTINEL)

    for i, uid in enumerate(rest_user_ids):
        user_ids.append(uid)
        user_roles.append("restaurant")
        user_emails.append(f"eval-rest-{batch_tag}-{i}@eval.example.com")
        user_hashes.append(_EVAL_PASSWORD_SENTINEL)

    for i, uid in enumerate(customer_ids):
        user_ids.append(uid)
        user_roles.append("customer")
        user_emails.append(f"eval-cust-{batch_tag}-{i}@eval.example.com")
        user_hashes.append(_EVAL_PASSWORD_SENTINEL)

    rest_names = [f"Eval Restaurant {batch_tag}-{i}" for i in range(restaurants_count)]
    rest_coords = [_offset_near(near_lat, near_lng, i) for i in range(restaurants_count)]
    rest_lats = [c[0] for c in rest_coords]
    rest_lngs = [c[1] for c in rest_coords]

    async with acquire_connection(pool) as conn, conn.transaction():
        if user_ids:
            await conn.execute(
                """
                INSERT INTO users (id, role, email, password_hash)
                SELECT * FROM unnest($1::uuid[], $2::text[], $3::text[], $4::text[])
                """,
                user_ids,
                user_roles,
                user_emails,
                user_hashes,
            )

        if rider_ids:
            await conn.execute(
                """
                INSERT INTO riders (id, user_id, capacity, load)
                SELECT id, user_id, $3::integer, 0
                FROM unnest($1::uuid[], $2::uuid[]) AS t(id, user_id)
                """,
                rider_ids,
                rider_user_ids,
                rider_capacity,
            )

        if rest_ids:
            await conn.execute(
                """
                INSERT INTO restaurants (id, user_id, name, lat, lng, prep_minutes)
                SELECT id, user_id, name, lat, lng, 15
                FROM unnest(
                    $1::uuid[],
                    $2::uuid[],
                    $3::text[],
                    $4::double precision[],
                    $5::double precision[]
                ) AS t(id, user_id, name, lat, lng)
                """,
                rest_ids,
                rest_user_ids,
                rest_names,
                rest_lats,
                rest_lngs,
            )

    riders_out = [
        {
            "id": str(rid),
            "token": create_access_token(
                user_id=str(uid),
                role="rider",
                actor_id=str(rid),
                secret=settings.jwt_secret,
                ttl_seconds=settings.eval_token_ttl_seconds,
            ),
            "capacity": rider_capacity,
        }
        for uid, rid in zip(rider_user_ids, rider_ids, strict=True)
    ]

    restaurants_out = [
        {
            "id": str(rest_id),
            "token": create_access_token(
                user_id=str(uid),
                role="restaurant",
                actor_id=str(rest_id),
                secret=settings.jwt_secret,
                ttl_seconds=settings.eval_token_ttl_seconds,
            ),
        }
        for uid, rest_id in zip(rest_user_ids, rest_ids, strict=True)
    ]

    customers_out = [
        {
            "id": str(uid),
            "token": create_access_token(
                user_id=str(uid),
                role="customer",
                actor_id=str(uid),
                secret=settings.jwt_secret,
                ttl_seconds=settings.eval_token_ttl_seconds,
            ),
        }
        for uid in customer_ids
    ]

    return {
        "riders": riders_out,
        "restaurants": restaurants_out,
        "customers": customers_out,
    }
