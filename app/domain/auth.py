"""Authentication, account registration, and idempotent seeding."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import cast

import asyncpg

from app.config import Settings
from app.errors import AppError
from app.infra.db import acquire_connection
from app.infra.security import (
    Role,
    create_access_token,
    dummy_password_verify,
    hash_password,
    verify_password,
)

logger = logging.getLogger(__name__)

SELF_REGISTER_ROLES: frozenset[str] = frozenset({"customer", "restaurant", "rider"})


@dataclass(frozen=True)
class UserProfile:
    """Public representation of an authenticated user and role-specific actor id."""

    id: str
    email: str
    role: Role
    actor_id: str
    capacity: int | None = None
    restaurant_name: str | None = None


@dataclass(frozen=True)
class AuthResult:
    """Issued JWT alongside the user's profile."""

    token: str
    token_type: str
    user: UserProfile


def _normalize_email(email: str) -> str:
    return email.strip().lower()


async def register_user(
    pool: asyncpg.Pool,
    settings: Settings,
    *,
    email: str,
    password: str,
    role: str,
    restaurant_name: str | None = None,
    lat: float | None = None,
    lng: float | None = None,
    prep_minutes: int = 15,
    capacity: int = 2,
) -> AuthResult:
    """Create a non-admin account and its role-specific profile in one transaction."""
    if role == "admin":
        raise AppError(403, "FORBIDDEN", "Admin accounts cannot be self-registered")
    if role not in SELF_REGISTER_ROLES:
        raise AppError(
            400,
            "VALIDATION_ERROR",
            "Role must be one of: customer, restaurant, rider",
        )
    if role == "restaurant" and (lat is None or lng is None):
        raise AppError(
            400,
            "VALIDATION_ERROR",
            "Restaurant registration requires lat and lng coordinates",
        )

    normalized_email = _normalize_email(email)
    password_hash = hash_password(password)
    typed_role = cast(Role, role)

    try:
        async with acquire_connection(pool) as conn, conn.transaction():
            user_id = await conn.fetchval(
                """
                INSERT INTO users (role, email, password_hash)
                VALUES ($1, $2, $3)
                RETURNING id
                """,
                typed_role,
                normalized_email,
                password_hash,
            )
            actor_id = str(user_id)
            profile_capacity: int | None = None
            profile_restaurant_name: str | None = None

            if typed_role == "restaurant":
                name = (restaurant_name or "Restaurant").strip() or "Restaurant"
                rest_id = await conn.fetchval(
                    """
                    INSERT INTO restaurants (user_id, name, lat, lng, prep_minutes)
                    VALUES ($1, $2, $3, $4, $5)
                    RETURNING id
                    """,
                    user_id,
                    name,
                    lat,
                    lng,
                    prep_minutes,
                )
                actor_id = str(rest_id)
                profile_restaurant_name = name
            elif typed_role == "rider":
                rider_id = await conn.fetchval(
                    """
                    INSERT INTO riders (user_id, capacity, load)
                    VALUES ($1, $2, 0)
                    RETURNING id
                    """,
                    user_id,
                    capacity,
                )
                actor_id = str(rider_id)
                profile_capacity = capacity
    except asyncpg.UniqueViolationError as exc:
        raise AppError(
            409,
            "EMAIL_ALREADY_EXISTS",
            "An account with this email already exists",
        ) from exc

    token = create_access_token(
        user_id=str(user_id),
        role=typed_role,
        actor_id=actor_id,
        secret=settings.jwt_secret,
        ttl_seconds=settings.jwt_ttl_seconds,
    )
    return AuthResult(
        token=token,
        token_type="bearer",  # noqa: S106
        user=UserProfile(
            id=str(user_id),
            email=normalized_email,
            role=typed_role,
            actor_id=actor_id,
            capacity=profile_capacity,
            restaurant_name=profile_restaurant_name,
        ),
    )


async def login_user(
    pool: asyncpg.Pool,
    settings: Settings,
    *,
    email: str,
    password: str,
) -> AuthResult:
    """Authenticate an existing account and return a signed bearer JWT."""
    normalized_email = _normalize_email(email)

    async with acquire_connection(pool) as conn:
        row = await conn.fetchrow(
            """
            SELECT
                u.id,
                u.email,
                u.role,
                u.password_hash,
                rest.id AS restaurant_id,
                rest.name AS restaurant_name,
                rid.id AS rider_id,
                rid.capacity AS rider_capacity
            FROM users u
            LEFT JOIN restaurants rest ON rest.user_id = u.id
            LEFT JOIN riders rid ON rid.user_id = u.id
            WHERE lower(u.email) = $1
            """,
            normalized_email,
        )

    if row is None:
        dummy_password_verify(password)
        raise AppError(401, "INVALID_CREDENTIALS", "Invalid email or password")

    if not verify_password(row["password_hash"], password):
        raise AppError(401, "INVALID_CREDENTIALS", "Invalid email or password")

    role = cast(Role, row["role"])
    user_id = str(row["id"])
    actor_id = user_id
    profile_capacity: int | None = None
    profile_restaurant_name: str | None = None

    if role == "restaurant":
        if row["restaurant_id"] is None:
            raise AppError(500, "INTERNAL_ERROR", "Restaurant profile is missing")
        actor_id = str(row["restaurant_id"])
        profile_restaurant_name = row["restaurant_name"]
    elif role == "rider":
        if row["rider_id"] is None:
            raise AppError(500, "INTERNAL_ERROR", "Rider profile is missing")
        actor_id = str(row["rider_id"])
        profile_capacity = int(row["rider_capacity"])

    token = create_access_token(
        user_id=user_id,
        role=role,
        actor_id=actor_id,
        secret=settings.jwt_secret,
        ttl_seconds=settings.jwt_ttl_seconds,
    )
    return AuthResult(
        token=token,
        token_type="bearer",  # noqa: S106
        user=UserProfile(
            id=user_id,
            email=row["email"],
            role=role,
            actor_id=actor_id,
            capacity=profile_capacity,
            restaurant_name=profile_restaurant_name,
        ),
    )


async def get_user_profile(pool: asyncpg.Pool, user_id: str) -> UserProfile:
    """Fetch the current user profile from PostgreSQL."""
    async with acquire_connection(pool) as conn:
        row = await conn.fetchrow(
            """
            SELECT
                u.id,
                u.email,
                u.role,
                rest.id AS restaurant_id,
                rest.name AS restaurant_name,
                rid.id AS rider_id,
                rid.capacity AS rider_capacity
            FROM users u
            LEFT JOIN restaurants rest ON rest.user_id = u.id
            LEFT JOIN riders rid ON rid.user_id = u.id
            WHERE u.id = $1::uuid
            """,
            user_id,
        )

    if row is None:
        raise AppError(401, "INVALID_TOKEN", "User account no longer exists")

    role = cast(Role, row["role"])
    actor_id = str(row["id"])
    profile_capacity: int | None = None
    profile_restaurant_name: str | None = None

    if role == "restaurant" and row["restaurant_id"] is not None:
        actor_id = str(row["restaurant_id"])
        profile_restaurant_name = row["restaurant_name"]
    elif role == "rider" and row["rider_id"] is not None:
        actor_id = str(row["rider_id"])
        profile_capacity = int(row["rider_capacity"])

    return UserProfile(
        id=str(row["id"]),
        email=row["email"],
        role=role,
        actor_id=actor_id,
        capacity=profile_capacity,
        restaurant_name=profile_restaurant_name,
    )


async def _ensure_account(
    conn: asyncpg.Connection,
    *,
    email: str,
    password: str,
    role: Role,
    restaurant_name: str | None = None,
    lat: float | None = None,
    lng: float | None = None,
    capacity: int = 2,
) -> bool:
    """Idempotently create an account (returns True when newly inserted)."""
    normalized_email = _normalize_email(email)
    existing = await conn.fetchval(
        "SELECT id FROM users WHERE lower(email) = $1",
        normalized_email,
    )
    if existing is not None:
        return False

    password_hash = hash_password(password)
    user_id = await conn.fetchval(
        """
        INSERT INTO users (role, email, password_hash)
        VALUES ($1, $2, $3)
        ON CONFLICT (lower(email)) DO NOTHING
        RETURNING id
        """,
        role,
        normalized_email,
        password_hash,
    )
    if user_id is None:
        return False

    if role == "restaurant":
        await conn.execute(
            """
            INSERT INTO restaurants (user_id, name, lat, lng, prep_minutes)
            VALUES ($1, $2, $3, $4, 15)
            ON CONFLICT (user_id) DO NOTHING
            """,
            user_id,
            restaurant_name or "Demo Restaurant",
            lat if lat is not None else 12.9716,
            lng if lng is not None else 77.5946,
        )
    elif role == "rider":
        await conn.execute(
            """
            INSERT INTO riders (user_id, capacity, load)
            VALUES ($1, $2, 0)
            ON CONFLICT (user_id) DO NOTHING
            """,
            user_id,
            capacity,
        )
    return True


async def seed_admin_if_configured(pool: asyncpg.Pool, settings: Settings) -> bool:
    """Seed the admin account from env if both ADMIN_EMAIL and ADMIN_PASSWORD are set."""
    email = settings.admin_email.strip()
    password = settings.admin_password
    if not email or not password:
        return False

    async with acquire_connection(pool) as conn, conn.transaction():
        created = await _ensure_account(
            conn,
            email=email,
            password=password,
            role="admin",
        )
    if created:
        logger.info("Seeded admin account", extra={"email": _normalize_email(email)})
    return created


async def seed_demo_actors(pool: asyncpg.Pool, settings: Settings) -> dict[str, bool]:
    """Seed demo customer, restaurant, and rider accounts when SEED_DEMO=true."""
    if not settings.seed_demo:
        return {}

    required = {
        "DEMO_CUSTOMER_PASSWORD": settings.demo_customer_password,
        "DEMO_RESTAURANT_PASSWORD": settings.demo_restaurant_password,
        "DEMO_RIDER_PASSWORD": settings.demo_rider_password,
    }
    missing = [name for name, val in required.items() if not val]
    if missing:
        raise ValueError(f"SEED_DEMO=true requires env vars: {', '.join(missing)}")

    results: dict[str, bool] = {}
    async with acquire_connection(pool) as conn, conn.transaction():
        results["customer"] = await _ensure_account(
            conn,
            email=settings.demo_customer_email,
            password=settings.demo_customer_password,
            role="customer",
        )
        results["restaurant"] = await _ensure_account(
            conn,
            email=settings.demo_restaurant_email,
            password=settings.demo_restaurant_password,
            role="restaurant",
            restaurant_name="Demo Kitchen",
            lat=settings.demo_restaurant_lat,
            lng=settings.demo_restaurant_lng,
        )
        results["rider"] = await _ensure_account(
            conn,
            email=settings.demo_rider_email,
            password=settings.demo_rider_password,
            role="rider",
            capacity=2,
        )
    logger.info("Demo seed complete", extra={"seeded": results})
    return results
