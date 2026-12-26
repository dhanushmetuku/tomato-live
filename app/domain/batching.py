"""Two-order route batching compatibility and stop-sequence computation."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from app.domain.eta import haversine_km, road_distance_km


@dataclass(frozen=True)
class OrderRoutePoints:
    """Pickup and drop-off coordinates for a single order."""

    order_id: str
    rest_lat: float
    rest_lng: float
    drop_lat: float
    drop_lng: float


@dataclass(frozen=True)
class BatchPlan:
    """Selected stop sequence and per-order added road detours in km."""

    stops: list[dict[str, Any]]
    detour_order_a_km: float
    detour_order_b_km: float

    @property
    def max_detour_km(self) -> float:
        return max(self.detour_order_a_km, self.detour_order_b_km)


def _route_distance_to_order_drop(
    start_lat: float,
    start_lng: float,
    stops: list[dict[str, Any]],
    order_id: str,
) -> float:
    total = 0.0
    cur_lat, cur_lng = start_lat, start_lng
    for stop in stops:
        s_lat = float(stop["lat"])
        s_lng = float(stop["lng"])
        total += road_distance_km(cur_lat, cur_lng, s_lat, s_lng)
        cur_lat, cur_lng = s_lat, s_lng
        if stop["kind"] == "DROPOFF" and stop["order_id"] == order_id:
            return total
    return total


def evaluate_batch_plan(
    *,
    rider_lat: float,
    rider_lng: float,
    order_a: OrderRoutePoints,
    order_b: OrderRoutePoints,
    max_restaurant_distance_km: float,
    max_detour_km: float,
) -> BatchPlan | None:
    """Return the lowest-detour 4-stop batch sequence if within distance and detour limits."""
    rest_gap_km = haversine_km(
        order_a.rest_lat,
        order_a.rest_lng,
        order_b.rest_lat,
        order_b.rest_lng,
    )
    if rest_gap_km > max_restaurant_distance_km:
        return None

    solo_a = road_distance_km(rider_lat, rider_lng, order_a.rest_lat, order_a.rest_lng) + (
        road_distance_km(order_a.rest_lat, order_a.rest_lng, order_a.drop_lat, order_a.drop_lng)
    )
    solo_b = road_distance_km(rider_lat, rider_lng, order_b.rest_lat, order_b.rest_lng) + (
        road_distance_km(order_b.rest_lat, order_b.rest_lng, order_b.drop_lat, order_b.drop_lng)
    )

    p_a = {
        "kind": "PICKUP",
        "order_id": order_a.order_id,
        "lat": order_a.rest_lat,
        "lng": order_a.rest_lng,
    }
    p_b = {
        "kind": "PICKUP",
        "order_id": order_b.order_id,
        "lat": order_b.rest_lat,
        "lng": order_b.rest_lng,
    }
    d_a = {
        "kind": "DROPOFF",
        "order_id": order_a.order_id,
        "lat": order_a.drop_lat,
        "lng": order_a.drop_lng,
    }
    d_b = {
        "kind": "DROPOFF",
        "order_id": order_b.order_id,
        "lat": order_b.drop_lat,
        "lng": order_b.drop_lng,
    }

    # Evaluate pickup-before-dropoff sequences to pick the smallest worst-case detour.
    candidates = (
        [p_a, p_b, d_a, d_b],
        [p_a, p_b, d_b, d_a],
        [p_b, p_a, d_a, d_b],
        [p_b, p_a, d_b, d_a],
    )

    best: BatchPlan | None = None
    for raw_seq in candidates:
        dist_a = _route_distance_to_order_drop(rider_lat, rider_lng, raw_seq, order_a.order_id)
        dist_b = _route_distance_to_order_drop(rider_lat, rider_lng, raw_seq, order_b.order_id)
        detour_a = dist_a - solo_a
        detour_b = dist_b - solo_b
        if detour_a <= max_detour_km and detour_b <= max_detour_km:
            sequenced = [{**stop, "seq": idx + 1} for idx, stop in enumerate(raw_seq)]
            plan = BatchPlan(
                stops=sequenced,
                detour_order_a_km=round(max(0.0, detour_a), 3),
                detour_order_b_km=round(max(0.0, detour_b), 3),
            )
            if best is None or plan.max_detour_km < best.max_detour_km:
                best = plan

    return best
