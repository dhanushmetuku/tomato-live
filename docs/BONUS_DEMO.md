# Bonus Feature Demonstration (Live)

- **Target URL:** `https://129.225.82.170.sslip.io`
- **Commits tested on live VMs:** `a5a9201` (rate limiting, batching, initial surge probe) and `9a71c5e` (online-only `free_rider_slots` fix + surge re-run) on Topology B (two Oracle Cloud Always Free `VM.Standard.E2.1.Micro` VMs)
- **Date:** 2026-12-27 (UTC `05:07`–`05:18`)
- **Credentials:** All checks used fresh isolated accounts created via `POST /api/eval/actors`. Placeholders such as `<RIDER_TOKEN>` and `<ADMIN_TOKEN>` replace live credentials; no tokens, passwords, emails, or secrets are stored here.

| Bonus feature | Result on live URL | Notes |
| --- | --- | --- |
| 1. Rate limiting | Triggered (`a5a9201`) | 15 concurrent pings to `POST /api/riders/{id}/location` -> `10 x 200`, `5 x 429` with `Retry-After: 1` and `RATE_LIMITED` error envelope. |
| 2. Surge-aware assignment | Triggered + recovered (`9a71c5e`) | After filtering `free_rider_slots` to Redis-online riders in `9a71c5e`, `2` waiting `READY` orders with `online_riders: 0` activated surge (`active: true`, `ratio: null`, `effective_radius_km: 7.5`); cancelling both recovered (`active: false`, `ratio: 0.0`, `effective_radius_km: 5.0`). Previously (`a5a9201`), offline DB riders inflated `free_rider_slots` to `1338`. |
| 3. Two-order route batching | Triggered (`a5a9201`) | Both isolated Kolkata orders were assigned to the same fresh rider, sharing one `batch_group_id` and identical 4-stop `batch_stops` (`PICKUP`, `PICKUP`, `DROPOFF`, `DROPOFF`), then transitioned to `DELIVERED`. |

---

## 1. Rate Limiting (`POST /api/riders/:id/location`)

Configured limit (`app/config.py`, `app/api/routes/riders.py`): `RATE_LIMIT_PINGS_PER_SEC=10` per rider per 1-second fixed window (`rl:pings:{actor_id}` in Redis via `app/infra/rate_limit.py`).

### Commands

```bash
BASE_URL="https://129.225.82.170.sslip.io"

# 1. Create a fresh rider (save rider.id and rider.token into RIDER_ID / RIDER_TOKEN)
curl -sS -X POST "$BASE_URL/api/eval/actors" \
  -H "Content-Type: application/json" \
  -d '{"riders":1,"restaurants":0,"customers":0,"near":{"lat":22.5726,"lng":88.3639},"rider_capacity":2}'

# 2. Wait for a fresh 1-second window, then send 15 concurrent location pings
sleep 1.1
for i in $(seq 0 14); do
  lat=$(python3 -c "print(f'{22.5726 + $i * 0.00001:.5f}')")
  curl -sS -D "/tmp/rl_$i.hdr" -o "/tmp/rl_$i.body" -w "%{http_code}\n" \
    -X POST "$BASE_URL/api/riders/$RIDER_ID/location" \
    -H "Authorization: Bearer $RIDER_TOKEN" \
    -H "Content-Type: application/json" \
    -d "{\"lat\":$lat,\"lng\":88.3639}" &
done
wait
```

### Real response summary

Test rider created: `41290c76-9e5d-46b8-9972-73b7c630cab6` (no orders created).

```json
{
  "rider_id": "41290c76-9e5d-46b8-9972-73b7c630cab6",
  "requests_sent": 15,
  "status_counts": {
    "200": 10,
    "429": 5
  },
  "sample_429": {
    "status_code": 429,
    "retry_after": "1",
    "body": {
      "error": {
        "code": "RATE_LIMITED",
        "message": "Too many requests; please retry shortly",
        "details": {
          "limit": 10,
          "window_seconds": 1
        }
      },
      "request_id": "519fca48e39d46379f94ae114389ae24"
    }
  }
}
```

---

## 2. Surge-Aware Assignment (`GET /api/admin/metrics`)

Configured defaults (`app/config.py`): `SURGE_ENABLED=true`, `SURGE_RATIO_THRESHOLD=0.5`, `SURGE_RADIUS_MULTIPLIER=1.5`, `SURGE_NEAR_TIE_KM=0.5`.

### Commands

```bash
BASE_URL="https://129.225.82.170.sslip.io"

# 1. Obtain an admin JWT (stored in ADMIN_TOKEN; never committed or logged)
curl -sS -X POST "$BASE_URL/api/auth/login" \
  -H "Content-Type: application/json" \
  -d '{"email":"<ADMIN_EMAIL>","password":"<ADMIN_PASSWORD>"}'

# 2. Baseline metrics
curl -sS "$BASE_URL/api/admin/metrics" -H "Authorization: Bearer $ADMIN_TOKEN"

# 3. Create an isolated restaurant + customer in Delhi with 0 riders
curl -sS -X POST "$BASE_URL/api/eval/actors" \
  -H "Content-Type: application/json" \
  -d '{"riders":0,"restaurants":1,"customers":1,"near":{"lat":28.6139,"lng":77.2090},"rider_capacity":2}'

# 4. Create 2 orders, send signed payment.succeeded webhooks, transition both ACCEPTED -> READY
#    (using CUSTOMER_TOKEN, RESTAURANT_TOKEN, and <PAYMENT_WEBHOOK_SECRET> in HMAC X-Signature)
for n in 1 2; do
  curl -sS -X POST "$BASE_URL/api/orders" \
    -H "Authorization: Bearer $CUSTOMER_TOKEN" \
    -H "Idempotency-Key: bonus-surge-$n-<RANDOM>" \
    -H "Content-Type: application/json" \
    -d "{\"restaurant_id\":\"$RESTAURANT_ID\",\"items\":[{\"name\":\"Paneer Roll\",\"quantity\":1,\"unit_price\":150}],\"delivery\":{\"lat\":28.6239,\"lng\":77.2090}}"
  # Sign raw body with HMAC-SHA256("<PAYMENT_WEBHOOK_SECRET>", "<ts>.<raw>")
  curl -sS -X POST "$BASE_URL/api/payments/webhook" \
    -H "Content-Type: application/json" \
    -H "X-Signature: t=<UNIX_TS>,v1=<HEX_HMAC>" \
    -d '<SIGNED_PAYMENT_SUCCEEDED_BODY>'
  curl -sS -X POST "$BASE_URL/api/orders/$ORDER_ID/status" \
    -H "Authorization: Bearer $RESTAURANT_TOKEN" \
    -H "Content-Type: application/json" -d '{"status":"ACCEPTED"}'
  curl -sS -X POST "$BASE_URL/api/orders/$ORDER_ID/status" \
    -H "Authorization: Bearer $RESTAURANT_TOKEN" \
    -H "Content-Type: application/json" -d '{"status":"READY"}'
done

# 5. Wait 1.5s and inspect metrics while both orders are READY and unassigned
sleep 1.5
curl -sS "$BASE_URL/api/admin/metrics" -H "Authorization: Bearer $ADMIN_TOKEN"

# 6. Clean up by cancelling both READY orders as the restaurant
for oid in "$ORDER_1_ID" "$ORDER_2_ID"; do
  curl -sS -X POST "$BASE_URL/api/orders/$oid/status" \
    -H "Authorization: Bearer $RESTAURANT_TOKEN" \
    -H "Content-Type: application/json" -d '{"status":"CANCELLED"}'
done

# 7. Verify recovery metrics
sleep 1.0
curl -sS "$BASE_URL/api/admin/metrics" -H "Authorization: Bearer $ADMIN_TOKEN"
```

### Real responses (after fix `9a71c5e` — online-only `free_rider_slots`)

Created actors and orders:
- `restaurant_id`: `94a3e34d-39d4-452a-b703-74d053ea4b9b`
- `order_ids`: `7a47f735-f453-46ff-bc53-1c4e6f73d4ef`, `6ba3b0fa-f6e3-4ce9-b2b2-a62fd08b87da`

```json
{
  "metrics_before": {
    "queue_depth": 0,
    "oldest_waiting_order_seconds": null,
    "offers_pending": 0,
    "offers_accepted": 1567,
    "offers_expired": 359,
    "online_riders": 0,
    "silent_flagged_riders": 64,
    "total_riders": 706,
    "free_rider_slots": 0,
    "orders_by_status": {
      "ACCEPTED": 50,
      "CANCELLED": 3,
      "DELIVERED": 1493,
      "PICKED_UP": 32,
      "PLACED": 71,
      "READY": 42
    },
    "surge": {
      "enabled": true,
      "active": false,
      "waiting_ready_orders": 0,
      "free_rider_slots": 0,
      "ratio": 0.0,
      "threshold": 0.5,
      "effective_radius_km": 5.0
    }
  },
  "metrics_during_2_ready": {
    "queue_depth": 2,
    "oldest_waiting_order_seconds": 1.75,
    "offers_pending": 0,
    "offers_accepted": 1567,
    "offers_expired": 359,
    "online_riders": 0,
    "silent_flagged_riders": 64,
    "total_riders": 706,
    "free_rider_slots": 0,
    "orders_by_status": {
      "ACCEPTED": 50,
      "CANCELLED": 3,
      "DELIVERED": 1493,
      "PICKED_UP": 32,
      "PLACED": 71,
      "READY": 44
    },
    "surge": {
      "enabled": true,
      "active": true,
      "waiting_ready_orders": 2,
      "free_rider_slots": 0,
      "ratio": null,
      "threshold": 0.5,
      "effective_radius_km": 7.5
    }
  },
  "final_statuses": {
    "7a47f735-f453-46ff-bc53-1c4e6f73d4ef": "CANCELLED",
    "6ba3b0fa-f6e3-4ce9-b2b2-a62fd08b87da": "CANCELLED"
  },
  "metrics_after_cancel": {
    "queue_depth": 0,
    "oldest_waiting_order_seconds": null,
    "offers_pending": 0,
    "offers_accepted": 1567,
    "offers_expired": 359,
    "online_riders": 0,
    "silent_flagged_riders": 64,
    "total_riders": 706,
    "free_rider_slots": 0,
    "orders_by_status": {
      "ACCEPTED": 50,
      "CANCELLED": 5,
      "DELIVERED": 1493,
      "PICKED_UP": 32,
      "PLACED": 71,
      "READY": 42
    },
    "surge": {
      "enabled": true,
      "active": false,
      "waiting_ready_orders": 0,
      "free_rider_slots": 0,
      "ratio": 0.0,
      "threshold": 0.5,
      "effective_radius_km": 5.0
    }
  }
}
```

### Root cause found and fixed (`a5a9201` -> `9a71c5e`)

On the initial run against `a5a9201`, `online_riders` was `0` while `free_rider_slots` returned `1338` (summing `capacity - load` over all `706` historical DB rows in `riders`). With `2` waiting `READY` orders, `ratio` evaluated to `0.001 < 0.5`, leaving `active: false` and `effective_radius_km: 5.0`. Commit `9a71c5e` added `get_online_rider_ids()` in `app/domain/locations.py` and `fetch_free_rider_slots()` in `app/domain/surge.py` so both `get_surge_state()` and `collect_admin_metrics()` count `capacity - load` strictly across riders currently online in Redis (`riders:seen` within `RIDER_OFFLINE_SECONDS`). All test orders from both probes were cancelled cleanly (`READY -> CANCELLED`), leaving `queue_depth: 0` and `waiting_ready_orders: 0`.

---

## 3. Two-Order Route Batching

Configured defaults (`app/config.py`, `app/domain/batching.py`): `BATCHING_ENABLED=true`, `BATCHING_MAX_RESTAURANT_DISTANCE_KM=0.5`, `BATCHING_MAX_DETOUR_KM=1.5`.

### Commands

```bash
BASE_URL="https://129.225.82.170.sslip.io"

# 1. Create isolated actors in Kolkata (far from previous Bengaluru eval actors)
curl -sS -X POST "$BASE_URL/api/eval/actors" \
  -H "Content-Type: application/json" \
  -d '{"riders":1,"restaurants":1,"customers":1,"near":{"lat":22.5726,"lng":88.3639},"rider_capacity":2}'

# 2. Ping rider online at the restaurant
curl -sS -X POST "$BASE_URL/api/riders/$RIDER_ID/location" \
  -H "Authorization: Bearer $RIDER_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"lat":22.5726,"lng":88.3639}'

# 3. Create, pay (signed webhook), accept, and mark READY Order 1 (drop 22.5826, 88.3639),
#    poll GET /api/riders/$RIDER_ID/offers, and POST .../offers/$OFFER_1_ID/accept.
# 4. Ping rider online again, repeat for Order 2 along the same north corridor (drop 22.5856, 88.3639),
#    poll GET /api/riders/$RIDER_ID/offers, and POST .../offers/$OFFER_2_ID/accept.
# 5. Inspect GET /api/orders/$ORDER_1_ID and GET /api/orders/$ORDER_2_ID (Authorization: Bearer $CUSTOMER_TOKEN).
# 6. Finish both orders: POST /api/orders/$OID/status with {"status":"PICKED_UP"} then {"status":"DELIVERED"}
#    using Authorization: Bearer $RIDER_TOKEN.
```

### Real response

```json
{
  "rider_id": "0eb368b4-6e6c-438b-8056-e41b6f36fb9d",
  "restaurant_id": "21bfc88e-fb05-4c31-96b4-f33fe07ab41e",
  "order_1": {
    "id": "b9cb38b9-f3bb-4fbb-9ec7-e7ca588be168",
    "rider_id": "0eb368b4-6e6c-438b-8056-e41b6f36fb9d",
    "status_before_finish": "READY",
    "batch_group_id": "1ece609b-61a2-4b8c-8ec7-24c16396a5f4",
    "batch_stops": [
      {
        "lat": 22.5726,
        "lng": 88.3639,
        "seq": 1,
        "kind": "PICKUP",
        "order_id": "b9cb38b9-f3bb-4fbb-9ec7-e7ca588be168"
      },
      {
        "lat": 22.5726,
        "lng": 88.3639,
        "seq": 2,
        "kind": "PICKUP",
        "order_id": "451c169d-6cba-4910-8b59-8c54f44ee46a"
      },
      {
        "lat": 22.5826,
        "lng": 88.3639,
        "seq": 3,
        "kind": "DROPOFF",
        "order_id": "b9cb38b9-f3bb-4fbb-9ec7-e7ca588be168"
      },
      {
        "lat": 22.5856,
        "lng": 88.3639,
        "seq": 4,
        "kind": "DROPOFF",
        "order_id": "451c169d-6cba-4910-8b59-8c54f44ee46a"
      }
    ]
  },
  "order_2": {
    "id": "451c169d-6cba-4910-8b59-8c54f44ee46a",
    "rider_id": "0eb368b4-6e6c-438b-8056-e41b6f36fb9d",
    "status_before_finish": "READY",
    "batch_group_id": "1ece609b-61a2-4b8c-8ec7-24c16396a5f4",
    "batch_stops": [
      {
        "lat": 22.5726,
        "lng": 88.3639,
        "seq": 1,
        "kind": "PICKUP",
        "order_id": "b9cb38b9-f3bb-4fbb-9ec7-e7ca588be168"
      },
      {
        "lat": 22.5726,
        "lng": 88.3639,
        "seq": 2,
        "kind": "PICKUP",
        "order_id": "451c169d-6cba-4910-8b59-8c54f44ee46a"
      },
      {
        "lat": 22.5826,
        "lng": 88.3639,
        "seq": 3,
        "kind": "DROPOFF",
        "order_id": "b9cb38b9-f3bb-4fbb-9ec7-e7ca588be168"
      },
      {
        "lat": 22.5856,
        "lng": 88.3639,
        "seq": 4,
        "kind": "DROPOFF",
        "order_id": "451c169d-6cba-4910-8b59-8c54f44ee46a"
      }
    ]
  },
  "final_statuses": {
    "b9cb38b9-f3bb-4fbb-9ec7-e7ca588be168": "DELIVERED",
    "451c169d-6cba-4910-8b59-8c54f44ee46a": "DELIVERED"
  }
}
```

---

## 4. Final Live Load Verification (`9a71c5e`)

After deploying `9a71c5e` (online-only `free_rider_slots`) to both VMs on Topology B (`https://129.225.82.170.sslip.io`), `scripts/simulate.py --load` was run externally from a developer PC with live PostgreSQL invariant sampling over an SSH tunnel:

- **Exit code:** `0` (`elapsed_seconds: 212.16`)
- **Orders created / ready / delivered:** `300 / 300` created (`129.33 s`), `300 / 300` ready, `300 / 300` delivered
- **Offers ignored / expired 409:** `47` ignored & reassigned, `0` `offers_expired_409`
- **Unexpected errors:** `0` (all `12,040` HTTP requests returned `200`/`201`)
- **DB invariant sampling:** `84` samples, `0` invariant failures, `max_observed_rider_load: 2`
- **Client-observed offer lag (`ready_to_first_offer_ms`, `n=300`):** p50 `2276.57 ms`, p95 `7842.45 ms`, max `14794.26 ms`
- **Client-observed ping (`ping_latency_ms`, `n=3083`):** p50 `1287.32 ms`, p95 `5108.87 ms`, max `14932.89 ms`
- **`/healthz` during load:** `37 / 37` returned `200` with `worker: "ok"` (p50 `605.29 ms`, p95 `1390.8 ms`, max `1518.38 ms`)

Because `9a71c5e` passed every load gate (`300/300`, `0` errors, `0` invariant failures, `84 > 0` samples), it remains deployed on both VMs and the surge verification above stands.
