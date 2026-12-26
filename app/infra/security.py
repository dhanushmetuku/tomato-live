"""Argon2id password hashing and HS256 JWT helpers."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from functools import lru_cache
from typing import Literal

import jwt
from argon2 import PasswordHasher
from argon2.exceptions import InvalidHashError, VerificationError, VerifyMismatchError

from app.errors import AppError

Role = Literal["customer", "restaurant", "rider", "admin"]
VALID_ROLES: frozenset[str] = frozenset({"customer", "restaurant", "rider", "admin"})

_JWT_ALGORITHM = "HS256"
_password_hasher = PasswordHasher()


@dataclass(frozen=True)
class TokenClaims:
    """Verified identity extracted from a bearer JWT."""

    user_id: str
    role: Role
    actor_id: str


@lru_cache(maxsize=1)
def _dummy_hash() -> str:
    return _password_hasher.hash("timing-equalization-placeholder")


def hash_password(password: str) -> str:
    """Hash a plaintext password using Argon2id."""
    return _password_hasher.hash(password)


def verify_password(password_hash: str, password: str) -> bool:
    """Verify a password against an Argon2id hash without raising on mismatch or sentinel."""
    try:
        return bool(_password_hasher.verify(password_hash, password))
    except (VerifyMismatchError, InvalidHashError, VerificationError):
        return False


def dummy_password_verify(password: str) -> None:
    """Run an Argon2 verify on unknown emails to equalize login timing."""
    verify_password(_dummy_hash(), password)


def create_access_token(
    *,
    user_id: str,
    role: Role,
    actor_id: str,
    secret: str,
    ttl_seconds: int,
) -> str:
    """Sign a bearer JWT carrying user id, role, and domain actor id."""
    now = datetime.now(UTC)
    payload = {
        "sub": user_id,
        "role": role,
        "actor_id": actor_id,
        "iat": int(now.timestamp()),
        "exp": int((now + timedelta(seconds=ttl_seconds)).timestamp()),
    }
    return jwt.encode(payload, secret, algorithm=_JWT_ALGORITHM)


def decode_access_token(token: str, secret: str) -> TokenClaims:
    """Verify and parse a bearer JWT, raising 401 AppError on any failure."""
    try:
        payload = jwt.decode(
            token,
            secret,
            algorithms=[_JWT_ALGORITHM],
            options={"require": ["sub", "role", "actor_id", "iat", "exp"]},
        )
    except jwt.ExpiredSignatureError as exc:
        raise AppError(401, "TOKEN_EXPIRED", "Authentication token has expired") from exc
    except jwt.InvalidTokenError as exc:
        raise AppError(401, "INVALID_TOKEN", "Invalid authentication token") from exc

    role = payload.get("role")
    user_id = payload.get("sub")
    actor_id = payload.get("actor_id")
    if role not in VALID_ROLES or not isinstance(user_id, str) or not isinstance(actor_id, str):
        raise AppError(401, "INVALID_TOKEN", "Invalid authentication token claims")

    return TokenClaims(user_id=user_id, role=role, actor_id=actor_id)
