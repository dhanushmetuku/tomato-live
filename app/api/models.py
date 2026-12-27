"""Pydantic v2 API schemas and shared OpenAPI error response docs."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, EmailStr, Field


class ErrorBody(BaseModel):
    """Structured error payload."""

    code: str
    message: str
    details: dict[str, Any] = Field(default_factory=dict)


class ErrorResponse(BaseModel):
    """Uniform error envelope returned on every failure."""

    error: ErrorBody
    request_id: str


ERROR_RESPONSES: dict[int | str, dict[str, Any]] = {
    400: {"model": ErrorResponse, "description": "Invalid input or missing required header"},
    401: {"model": ErrorResponse, "description": "Missing or invalid credentials"},
    403: {"model": ErrorResponse, "description": "Forbidden for this role or resource"},
    404: {"model": ErrorResponse, "description": "Resource not found"},
    409: {"model": ErrorResponse, "description": "State conflict"},
    422: {"model": ErrorResponse, "description": "Semantic mismatch"},
    429: {"model": ErrorResponse, "description": "Rate limit exceeded"},
    503: {"model": ErrorResponse, "description": "Upstream dependency unavailable"},
}


class RegisterRequest(BaseModel):
    """Self-registration request (admin registration is rejected)."""

    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {
                    "email": "alice@example.com",
                    "password": "example-password-123",
                    "role": "customer",
                },
                {
                    "email": "kitchen@example.com",
                    "password": "example-password-123",
                    "role": "restaurant",
                    "restaurant_name": "Spice Route",
                    "lat": 12.9716,
                    "lng": 77.5946,
                    "prep_minutes": 15,
                },
                {
                    "email": "rider@example.com",
                    "password": "example-password-123",
                    "role": "rider",
                    "capacity": 2,
                },
            ]
        }
    )

    email: EmailStr
    password: str = Field(min_length=8, max_length=256)
    role: str = Field(
        description="customer, restaurant, or rider (admin forbidden)",
        json_schema_extra={"enum": ["customer", "restaurant", "rider"]},
    )
    restaurant_name: str | None = Field(default=None, max_length=120)
    lat: float | None = Field(default=None, ge=-90, le=90, allow_inf_nan=False)
    lng: float | None = Field(default=None, ge=-180, le=180, allow_inf_nan=False)
    prep_minutes: int = Field(default=15, ge=0, le=240)
    capacity: int = Field(default=2, ge=1, le=20)


class LoginRequest(BaseModel):
    """Email/password login request."""

    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {
                    "email": "alice@example.com",
                    "password": "example-password-123",
                }
            ]
        }
    )

    email: EmailStr
    password: str = Field(min_length=1, max_length=256)


class UserProfileResponse(BaseModel):
    """Authenticated user profile with domain actor id."""

    id: str
    email: str
    role: Literal["customer", "restaurant", "rider", "admin"]
    actor_id: str
    capacity: int | None = None
    restaurant_name: str | None = None


class AuthResponse(BaseModel):
    """JWT bearer token response returned by register and login."""

    token: str
    token_type: str = "bearer"  # noqa: S105
    user: UserProfileResponse


class GeoPoint(BaseModel):
    """WGS84 geographic coordinate pair."""

    lat: float = Field(ge=-90, le=90, allow_inf_nan=False)
    lng: float = Field(ge=-180, le=180, allow_inf_nan=False)


class EvalActorsRequest(BaseModel):
    """Request contract for POST /api/eval/actors."""

    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {
                    "riders": 5,
                    "restaurants": 2,
                    "customers": 5,
                    "near": {"lat": 12.9716, "lng": 77.5946},
                    "rider_capacity": 2,
                }
            ]
        }
    )

    riders: int = Field(ge=0, le=1000)
    restaurants: int = Field(ge=0, le=1000)
    customers: int = Field(ge=0, le=1000)
    near: GeoPoint
    rider_capacity: int = Field(default=2, ge=1, le=100)


class EvalRider(BaseModel):
    """Provisioned eval rider."""

    id: str
    token: str
    capacity: int


class EvalActor(BaseModel):
    """Provisioned eval restaurant or customer."""

    id: str
    token: str


class EvalActorsResponse(BaseModel):
    """Exact response contract for POST /api/eval/actors."""

    riders: list[EvalRider]
    restaurants: list[EvalActor]
    customers: list[EvalActor]


class HealthChecks(BaseModel):
    """Per-dependency readiness status."""

    postgres: Literal["ok", "error"]
    redis: Literal["ok", "error"]
    worker: Literal["ok", "error"]


class HealthResponse(BaseModel):
    """Readiness probe payload."""

    status: Literal["ok"]
    checks: HealthChecks


class OrderItemRequest(BaseModel):
    """Order line item. Client prices are accepted only because there is no menu API."""

    name: str = Field(min_length=1, max_length=120)
    quantity: int = Field(ge=1, le=100)
    unit_price: int = Field(ge=0, le=10_000_000)


class CreateOrderRequest(BaseModel):
    """Request contract for POST /api/orders."""

    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {
                    "restaurant_id": "00000000-0000-0000-0000-000000000001",
                    "items": [{"name": "Masala Dosa", "quantity": 2, "unit_price": 180}],
                    "delivery": {"lat": 12.9784, "lng": 77.6408},
                }
            ]
        }
    )

    restaurant_id: UUID
    items: list[OrderItemRequest] = Field(default_factory=list, max_length=100)
    delivery: GeoPoint | None = None


class OrderStatusUpdateRequest(BaseModel):
    """Request contract for POST /api/orders/:id/status."""

    model_config = ConfigDict(
        json_schema_extra={"examples": [{"status": "ACCEPTED"}]},
    )

    status: Literal["PLACED", "ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED"]


class OrderResponse(BaseModel):
    """Order JSON payload (always includes id, status, and total)."""

    id: str
    customer_id: str
    restaurant_id: str
    rider_id: str | None = None
    status: Literal["PLACED", "ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED"]
    payment_status: Literal["PENDING", "SUCCEEDED", "REFUND_REQUIRED"]
    total: int
    items: list[dict[str, Any]]
    delivery: GeoPoint
    created_at: datetime
    ready_at: datetime | None = None
    promised_at: datetime | None = None
    updated_at: datetime
    batch_group_id: str | None = None
    batch_stops: list[dict[str, Any]] | None = None


class PaymentWebhookData(BaseModel):
    """Data payload inside a payment.succeeded webhook event."""

    order_id: str
    amount: int = Field(ge=0, le=2_147_483_647)


class PaymentWebhookRequest(BaseModel):
    """Documented request schema for POST /api/payments/webhook (raw bytes verified first)."""

    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {
                    "id": "evt_123",
                    "type": "payment.succeeded",
                    "data": {
                        "order_id": "00000000-0000-0000-0000-000000000001",
                        "amount": 360,
                    },
                }
            ]
        }
    )

    id: str = Field(min_length=1)
    type: str = Field(min_length=1)
    data: PaymentWebhookData


class PaymentWebhookResponse(BaseModel):
    """Response returned by POST /api/payments/webhook."""

    status: Literal["processed", "duplicate", "ignored", "already_paid", "refund_required"]
    order_id: str | None = None
    payment_status: str | None = None


class RiderLocationRequest(BaseModel):
    """Request contract for POST /api/riders/:id/location."""

    model_config = ConfigDict(
        json_schema_extra={"examples": [{"lat": 12.9716, "lng": 77.5946}]},
    )

    lat: float = Field(ge=-85.05112878, le=85.05112878, allow_inf_nan=False)
    lng: float = Field(ge=-180, le=180, allow_inf_nan=False)


class RiderLocationResponse(BaseModel):
    """Response returned after recording a rider GPS ping in Redis."""

    rider_id: str
    lat: float
    lng: float
    recorded_at: datetime
    online: bool
    published_orders: int


class OfferSummary(BaseModel):
    """Pending unexpired offer item returned by GET /api/riders/:id/offers."""

    offer_id: str
    order_id: str


class RiderOffersResponse(BaseModel):
    """Exact response contract for GET /api/riders/:id/offers."""

    offers: list[OfferSummary]


class AcceptOfferResponse(BaseModel):
    """Response returned when a rider accepts an offer."""

    offer_id: str
    order_id: str
    rider_id: str
    status: Literal["ACCEPTED"]


class SupportAskRequest(BaseModel):
    """Request contract for POST /api/support/ask."""

    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {"question": "Where is my order and why is it late?"},
            ]
        }
    )

    order_id: UUID | None = None
    question: str = Field(min_length=1, max_length=1000)


class SupportAskResponse(BaseModel):
    """Grounded response returned by POST /api/support/ask."""

    answer: str
    order_id: str
    status: Literal["PLACED", "ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED"]
    delay_reason: Literal[
        "PAYMENT_PENDING",
        "RESTAURANT_NOT_ACCEPTED",
        "RESTAURANT_PREP",
        "NO_RIDER_AVAILABLE",
        "AWAITING_RIDER_ACCEPT",
        "RIDER_TO_RESTAURANT",
        "IN_TRANSIT_DELAYED",
        "ON_TIME",
        "DELIVERED",
        "CANCELLED",
    ]
    eta_seconds: int | None
    source: Literal["llm", "template"]


class AdminDelaysResponse(BaseModel):
    """Ops breakdown of orders grouped by delay reason."""

    counts: dict[str, int]
    orders_by_reason: dict[str, list[dict[str, Any]]]


class SurgeStateResponse(BaseModel):
    """Current surge-aware dispatch state."""

    enabled: bool
    active: bool
    waiting_ready_orders: int
    free_rider_slots: int
    ratio: float | None
    threshold: float
    effective_radius_km: float


class AdminMetricsResponse(BaseModel):
    """Operational metrics snapshot returned by GET /api/admin/metrics."""

    queue_depth: int
    oldest_waiting_order_seconds: float | None
    offers_pending: int
    offers_accepted: int
    offers_expired: int
    online_riders: int
    silent_flagged_riders: int
    total_riders: int
    free_rider_slots: int
    orders_by_status: dict[str, int]
    surge: SurgeStateResponse
