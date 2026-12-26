"""Pure haversine distance and delivery ETA computation."""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from app.domain.orders import OrderStatus

_EARTH_RADIUS_KM = 6371.0
ROAD_DISTANCE_FACTOR = 1.3


@dataclass(frozen=True)
class EtaResult:
    """Computed delivery ETA with metadata explaining exclusions or missing telemetry."""

    eta_seconds: int | None
    excludes_assignment: bool
    note: str | None = None


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    """Compute great-circle distance in kilometers between two WGS84 coordinates."""
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    d_phi = math.radians(lat2 - lat1)
    d_lambda = math.radians(lng2 - lng1)

    sin_phi = math.sin(d_phi / 2.0)
    sin_lambda = math.sin(d_lambda / 2.0)
    a = sin_phi * sin_phi + math.cos(phi1) * math.cos(phi2) * sin_lambda * sin_lambda
    a = min(1.0, max(0.0, a))
    return 2.0 * _EARTH_RADIUS_KM * math.asin(math.sqrt(a))


def road_distance_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    """Approximate city road distance using haversine multiplied by 1.3."""
    return haversine_km(lat1, lng1, lat2, lng2) * ROAD_DISTANCE_FACTOR


def travel_seconds(
    lat1: float,
    lng1: float,
    lat2: float,
    lng2: float,
    *,
    avg_speed_kmh: float,
) -> int:
    """Convert estimated road distance to non-negative whole seconds."""
    if avg_speed_kmh <= 0:
        raise ValueError("avg_speed_kmh must be positive")
    dist_km = road_distance_km(lat1, lng1, lat2, lng2)
    return max(0, round((dist_km / avg_speed_kmh) * 3600.0))


def remaining_prep_seconds(
    *,
    status: OrderStatus,
    prep_minutes: int,
    accepted_at: datetime | None,
    created_at: datetime,
    now: datetime,
) -> int:
    """Estimate remaining restaurant prep time in non-negative seconds."""
    if status in ("READY", "PICKED_UP", "DELIVERED", "CANCELLED"):
        return 0
    total_prep = max(0, prep_minutes) * 60
    if status == "PLACED":
        return total_prep
    anchor = accepted_at or created_at
    elapsed = max(0.0, (now - anchor).total_seconds())
    return max(0, round(total_prep - elapsed))


def compute_eta(
    *,
    status: OrderStatus,
    rest_lat: float,
    rest_lng: float,
    drop_lat: float,
    drop_lng: float,
    prep_minutes: int,
    rider_id: str | None,
    rider_lat: float | None,
    rider_lng: float | None,
    created_at: datetime,
    accepted_at: datetime | None = None,
    avg_speed_kmh: float = 20.0,
    now: datetime | None = None,
    order_id: str | None = None,
    batch_stops: list[dict[str, Any]] | None = None,
) -> EtaResult:
    """Compute a non-negative delivery ETA following SPEC section 8 rules."""
    current = datetime.now(UTC) if now is None else now

    if status == "DELIVERED":
        return EtaResult(eta_seconds=0, excludes_assignment=False, note="Order delivered.")
    if status == "CANCELLED":
        return EtaResult(eta_seconds=None, excludes_assignment=False, note="Order cancelled.")

    rest_to_drop = travel_seconds(
        rest_lat,
        rest_lng,
        drop_lat,
        drop_lng,
        avg_speed_kmh=avg_speed_kmh,
    )
    has_rider_coords = rider_lat is not None and rider_lng is not None

    if (
        batch_stops
        and order_id is not None
        and status in ("READY", "PICKED_UP")
        and has_rider_coords
    ):
        assert rider_lat is not None and rider_lng is not None
        remaining_km = 0.0
        cur_lat, cur_lng = rider_lat, rider_lng
        found_drop = False
        for stop in batch_stops:
            if status == "PICKED_UP" and stop.get("kind") == "PICKUP":
                continue
            s_lat = float(stop["lat"])
            s_lng = float(stop["lng"])
            remaining_km += road_distance_km(cur_lat, cur_lng, s_lat, s_lng)
            cur_lat, cur_lng = s_lat, s_lng
            if stop.get("kind") == "DROPOFF" and str(stop.get("order_id")) == order_id:
                found_drop = True
                break
        if found_drop:
            return EtaResult(
                eta_seconds=max(0, round((remaining_km / avg_speed_kmh) * 3600.0)),
                excludes_assignment=False,
                note="Batched delivery route including extra stop.",
            )

    if status == "PICKED_UP":
        if has_rider_coords:
            assert rider_lat is not None and rider_lng is not None
            return EtaResult(
                eta_seconds=travel_seconds(
                    rider_lat,
                    rider_lng,
                    drop_lat,
                    drop_lng,
                    avg_speed_kmh=avg_speed_kmh,
                ),
                excludes_assignment=False,
            )
        return EtaResult(
            eta_seconds=rest_to_drop,
            excludes_assignment=False,
            note="Rider location temporarily unavailable; showing restaurant-to-drop estimate.",
        )

    prep_left = remaining_prep_seconds(
        status=status,
        prep_minutes=prep_minutes,
        accepted_at=accepted_at,
        created_at=created_at,
        now=current,
    )

    if rider_id is None:
        return EtaResult(
            eta_seconds=max(0, prep_left + rest_to_drop),
            excludes_assignment=True,
            note="Estimate excludes rider assignment time.",
        )

    if not has_rider_coords:
        return EtaResult(
            eta_seconds=max(0, prep_left + rest_to_drop),
            excludes_assignment=False,
            note="Rider location temporarily unavailable; showing restaurant-to-drop estimate.",
        )

    assert rider_lat is not None and rider_lng is not None
    rider_to_rest = travel_seconds(
        rider_lat,
        rider_lng,
        rest_lat,
        rest_lng,
        avg_speed_kmh=avg_speed_kmh,
    )
    return EtaResult(
        eta_seconds=max(0, max(prep_left, rider_to_rest) + rest_to_drop),
        excludes_assignment=False,
    )
