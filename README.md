# Tomato Live

Order dispatch and live tracking backend for high-throughput city delivery (50,000 orders/day in one city). Built with Python 3.12, FastAPI, Pydantic v2, PostgreSQL 16 (`asyncpg`, explicit SQL), and Redis 7.

> **Current stage:** Phases 1–10 complete — all mandatory (`M1`–`M7`), good-to-have (`G1`–`G2`), and bonus (`B1`–`B3`) features implemented and verified against real PostgreSQL 16 and Redis 7 (`73 passed`, `mypy` clean, live Oracle Always Free `9a71c5e` `scripts/simulate.py --load` exit `0`, `300/300` delivered, `0` errors, `0` invariant failures).

## Live URL

- **Live API (Oracle Cloud Always Free, HTTPS):** https://129.225.82.170.sslip.io (`/` redirects to `/docs`)
- **Health check:** https://129.225.82.170.sslip.io/healthz
- Deployment guide: [docs/DEPLOY_ORACLE.md](docs/DEPLOY_ORACLE.md)
- Live bonus feature demos (rate limiting, surge, batching): [docs/BONUS_DEMO.md](docs/BONUS_DEMO.md)
- Architecture, Mermaid diagrams, and trade-offs: [ARCHITECTURE.md](ARCHITECTURE.md)
- AI usage log: [AI_USAGE.md](AI_USAGE.md)

## One-command local setup

Prerequisites: Docker Engine + Docker Compose v2 (on Windows: Docker Desktop with WSL 2).

```bash
cp .env.example .env
# Edit .env: set POSTGRES_PASSWORD, a strong random JWT_SECRET, and PAYMENT_WEBHOOK_SECRET.
docker compose up --build
```

Services started:
- `postgres` (`postgres:16-alpine`) on `:5432`
- `redis` (`redis:7-alpine`) on `:6379`
- `migrate` (one-shot `python -m scripts.migrate && python -m scripts.seed`)
- `api` (`uvicorn app.main:app`) on `http://localhost:8000` (`/` redirects to `/docs`)
- `worker` (`python -m app.worker.main`)

## Running tests locally

Point `DATABASE_URL` and `REDIS_URL` (or `TEST_DATABASE_URL` and `TEST_REDIS_URL`) at a dedicated test PostgreSQL 16 and Redis 7 instance (fixtures truncate tables and flush the Redis test DB between tests):

```bash
pip install -r requirements-dev.txt
python -m scripts.migrate
ruff check . && ruff format --check .
mypy app
pytest -v
```

## Environment variables

Matches `.env.example` exactly:

| Variable | Default / Example | Purpose |
|---|---|---|
| `APP_ENV` | `development` | Environment label (`development`, `test`, `production`) |
| `LOG_LEVEL` | `INFO` | Root log level for structured JSON logs |
| `POSTGRES_DB` | `tomato` | PostgreSQL database name for Docker Compose |
| `POSTGRES_USER` | `tomato` | PostgreSQL user for Docker Compose |
| `POSTGRES_PASSWORD` | placeholder | PostgreSQL password for Docker Compose (never commit real values) |
| `DATABASE_URL` | `postgresql://...` | PostgreSQL connection URL used by `api`, `worker`, and scripts |
| `DB_POOL_MIN_SIZE` | `2` | Minimum `asyncpg` pool connections |
| `DB_POOL_MAX_SIZE` | `20` | Maximum `asyncpg` pool connections |
| `DB_POOL_ACQUIRE_TIMEOUT_MS` | `3000` | Maximum wait to acquire a pooled DB connection before returning `503` |
| `DB_STATEMENT_TIMEOUT_MS` | `5000` | Per-statement PostgreSQL timeout (ms) |
| `DB_LOCK_TIMEOUT_MS` | `3000` | Per-lock wait PostgreSQL timeout (ms) |
| `REDIS_URL` | `redis://localhost:6379/0` | Redis 7 connection URL |
| `JWT_SECRET` | placeholder | HS256 signing secret (use >= 32 random bytes) |
| `JWT_TTL_SECONDS` | `86400` | Access token lifetime for register/login |
| `EVAL_ENABLED` | `false` | Enables `POST /api/eval/actors` when `true` (returns 404 otherwise) |
| `EVAL_TOKEN_TTL_SECONDS` | `604800` | Lifetime of JWTs returned by `POST /api/eval/actors` |
| `PAYMENT_WEBHOOK_SECRET` | placeholder | HMAC-SHA256 webhook secret (set the brief's test value only on the host) |
| `RIDER_OFFLINE_SECONDS` | `60` | Silence threshold after which riders are treated as offline and swept from Redis |
| `DISPATCH_RADIUS_KM` | `5.0` | Search radius around the restaurant when offering orders |
| `DISPATCH_OFFER_TTL_SECONDS` | `30` | Seconds before an unaccepted offer expires |
| `DISPATCH_RETRY_SECONDS` | `2` | Delay before retrying a dispatch job when no rider is free |
| `DISPATCH_ROUND_COOLDOWN_SECONDS` | `30` | Cooldown before re-offering a previously tried rider in a new round |
| `DISPATCH_POLL_INTERVAL_MS` | `200` | Worker idle poll interval for dispatch jobs (ms) |
| `DISPATCH_CANDIDATE_COUNT` | `100` | Maximum nearby online riders fetched from Redis GEO per attempt |
| `AVG_SPEED_KMH` | `20.0` | Average rider speed used for ETA estimates (km/h) |
| `LLM_API_KEY` | empty | Optional OpenAI-compatible API key for `POST /api/support/ask` (empty uses template mode) |
| `LLM_MODEL` | `gpt-4o-mini` | Model name sent to the OpenAI-compatible chat completions endpoint |
| `LLM_API_BASE_URL` | `https://api.openai.com/v1` | Base URL for the OpenAI-compatible chat completions endpoint |
| `LLM_TIMEOUT_SECONDS` | `8.0` | Hard timeout for LLM support requests before falling back to template mode |
| `RATE_LIMIT_ENABLED` | `true` | Enables atomic Redis fixed-window rate limiting |
| `RATE_LIMIT_ORDERS_PER_MIN` | `600` | Per-customer `POST /api/orders` limit per minute |
| `RATE_LIMIT_PINGS_PER_SEC` | `10` | Per-rider `POST /api/riders/:id/location` limit per second |
| `RATE_LIMIT_SUPPORT_PER_MIN` | `20` | Per-customer `POST /api/support/ask` limit per minute |
| `RATE_LIMIT_LOGIN_PER_MIN` | `10` | Per-IP and per-email `POST /api/auth/login` limit per minute |
| `SURGE_ENABLED` | `true` | Enables surge-aware dispatch ordering, radius widening, and load tie-break |
| `SURGE_RATIO_THRESHOLD` | `0.5` | `waiting READY / free slots` ratio that activates surge |
| `SURGE_RADIUS_MULTIPLIER` | `1.5` | Multiplier applied to `DISPATCH_RADIUS_KM` during surge |
| `SURGE_NEAR_TIE_KM` | `0.5` | Distance band within which surge prefers lower-load riders |
| `BATCHING_ENABLED` | `true` | Enables 2-order route batching for unpicked `READY` orders |
| `BATCHING_MAX_RESTAURANT_DISTANCE_KM` | `0.5` | Maximum restaurant-to-restaurant distance for batching (500 m) |
| `BATCHING_MAX_DETOUR_KM` | `1.5` | Maximum added road detour allowed per batched drop-off (km) |
| `ADMIN_EMAIL` | empty | Optional admin account email seeded idempotently |
| `ADMIN_PASSWORD` | empty | Optional admin account password seeded idempotently |
| `SEED_DEMO` | `false` | Seeds demo customer, restaurant, and rider when `true` |
| `DEMO_CUSTOMER_EMAIL` | `customer@demo.example.com` | Demo customer email |
| `DEMO_CUSTOMER_PASSWORD` | empty | Required when `SEED_DEMO=true` |
| `DEMO_RESTAURANT_EMAIL` | `restaurant@demo.example.com` | Demo restaurant email |
| `DEMO_RESTAURANT_PASSWORD` | empty | Required when `SEED_DEMO=true` |
| `DEMO_RIDER_EMAIL` | `rider@demo.example.com` | Demo rider email |
| `DEMO_RIDER_PASSWORD` | empty | Required when `SEED_DEMO=true` |
| `DEMO_RESTAURANT_LAT` | `12.9716` | Demo restaurant latitude |
| `DEMO_RESTAURANT_LNG` | `77.5946` | Demo restaurant longitude |

## Test logins (demo-only)

Public **demo-only** accounts seeded on the live deployment (`https://129.225.82.170.sslip.io`) via `scripts/seed.py` — do not reuse these passwords anywhere else. No admin login is published.

| Role | Email | Password (demo-only) |
|---|---|---|
| `customer` | `reviewer-customer@demo.example.com` | `tomato-demo-customer-2026` |
| `restaurant` | `reviewer-restaurant@demo.example.com` | `tomato-demo-restaurant-2026` |
| `rider` | `reviewer-rider@demo.example.com` | `tomato-demo-rider-2026` |

*(For local runs with `SEED_DEMO=true`, supply `DEMO_CUSTOMER_PASSWORD`, `DEMO_RESTAURANT_PASSWORD`, and `DEMO_RIDER_PASSWORD` in `.env` — defaults use `@demo.example.com` emails.)*

## Feature status

Every `Done` row is backed by passing tests against real PostgreSQL 16 and Redis 7 (`pytest -v`: `73 passed`).

| ID | Feature | Status | Proof |
|---|---|---|---|
| M1 | Auth and roles, validation, unified error format | Done | `tests/test_auth.py`, `tests/test_errors_and_health.py` (Argon2id, HS256 JWT, 400 validation envelope, 503 `Retry-After`) |
| M2 | Order state machine and idempotent creation | Done | `tests/test_orders.py` (144-case matrix unit test, 50 concurrent creates -> 1 order, payment gate, cancel cleanup) |
| M3 | Rider locations and 60 s offline detection | Done | `tests/test_locations.py` (Redis GEO `(lng, lat)`, `db_pool=None` proof, pub/sub fan-out, Lua eviction, silent-order flag, drift rebuild) |
| M4 | Async dispatch, 30 s offer expiry, concurrency safety | Done | `tests/test_dispatch.py` (parallel dispatch -> 1 offer, capacity cap, late accept 409 -> next rider, cooldown round 2, silent skipped) |
| M5 | Live tracking (SSE) and ETA | Done | `tests/test_tracking.py` (ETA unit tests, SSE `snapshot`/`status`/`location`/`eta`, no DB conn held, auto-close, missed pub/sub recovery) |
| M6 | Signed, idempotent payment webhook | Done | `tests/test_payments.py` (raw-body HMAC-SHA256, 10 concurrent replays, forged/stale/ignored/404/422 rollback, `REFUND_REQUIRED`) |
| M7 | AI support (`POST /api/support/ask`) and delay reasons | Done | `tests/test_support.py` (all 10 delay reasons, exact 4 tool names, JWT-scoped prompt-injection block, hallucination/timeout fallback, `GET /api/admin/delays`) |
| G1 | Dispatch race integration tests | Done | `tests/test_dispatch.py` (10 parallel workers on 1 order, capacity race, accept vs expiry x10, accept vs cancel x10, derived load invariant) |
| G2 | Simulator (`scripts/simulate.py`, 100 riders / 200+ orders) | Done | `python -m scripts.simulate --base-url http://api:8000 --load` exit `0` (300/300 delivered, 51 ignored/expired, 0 violations) |
| B1 | Rate limiting | Done | `app/infra/rate_limit.py`, `tests/test_bonus.py` (atomic Redis Lua window, 429 + `Retry-After`) |
| B2 | Surge-aware assignment | Done | `app/domain/surge.py`, `tests/test_bonus.py` (longest-waiting priority, widened radius, near-tie load ranking, `GET /api/admin/metrics` `surge`) |
| B3 | Order batching | Done | `migrations/002_batching.sql`, `app/domain/batching.py`, `tests/test_bonus.py` (<=500 m rest gap, detour cap, 4-stop sequence, ETA includes extra stops) |

## API usage

OpenAPI docs are served at `/docs` (`GET /` redirects there). Every failure uses one JSON envelope (`400` overrides FastAPI's default `422` for validation failures):

```json
{
  "error": {
    "code": "ILLEGAL_TRANSITION",
    "message": "Cannot transition order from DELIVERED to CANCELLED",
    "details": {}
  },
  "request_id": "..."
}
```

### Order state transition table

| From | To | Who |
|---|---|---|
| `PLACED` | `ACCEPTED` | Owning restaurant, only if `payment_status == "SUCCEEDED"` |
| `ACCEPTED` | `READY` | Owning restaurant (enqueues `dispatch` job in same TX) |
| `READY` | `PICKED_UP` | Assigned rider |
| `PICKED_UP` | `DELIVERED` | Assigned rider (decrements `riders.load` in same TX) |
| `PLACED` | `CANCELLED` | Owning customer, owning restaurant, admin |
| `ACCEPTED`, `READY` | `CANCELLED` | Owning restaurant, admin (cancels live offer, frees load, deletes job) |

Everything else (repeats, skipped states, post-delivery/post-cancel changes) returns `409 ILLEGAL_TRANSITION`.

### SSE tracking event format (`GET /api/orders/:id/track`)

Authenticated with `Authorization: Bearer <customer-or-admin-token>`. Streams `text/event-stream`, sends `: heartbeat` every 15 s, re-emits `snapshot` every 10 s to recover lost pub/sub messages, and closes automatically after `DELIVERED` or `CANCELLED`.

Events: `snapshot`, `status`, `location`, `eta`. Every JSON payload includes `order_id` and `status`:

```text
event: snapshot
data: {"event":"snapshot","order_id":"...","status":"READY","payment_status":"SUCCEEDED","rider_id":null,"rider_location":null,"eta_seconds":512,"excludes_assignment":true,"eta_note":"Estimate excludes rider assignment time.","at":"2026-12-26T12:00:00+00:00"}

event: location
data: {"event":"location","order_id":"...","status":"PICKED_UP","rider_id":"...","lat":12.981,"lng":77.602,"at":"2026-12-26T12:05:05+00:00"}

event: eta
data: {"event":"eta","order_id":"...","status":"PICKED_UP","eta_seconds":240,"excludes_assignment":false,"eta_note":null,"at":"2026-12-26T12:05:05+00:00"}
```

### curl examples

```bash
# 1. Create an order idempotently (customer JWT)
curl -X POST http://localhost:8000/api/orders \
  -H "Authorization: Bearer $CUSTOMER_TOKEN" \
  -H "Idempotency-Key: order-key-001" \
  -H "Content-Type: application/json" \
  -d '{"restaurant_id":"'$REST_ID'","items":[{"name":"Masala Dosa","quantity":2,"unit_price":180}],"delivery":{"lat":12.9784,"lng":77.6408}}'

# 2. Send a signed payment webhook (uses PAYMENT_WEBHOOK_SECRET from your shell env)
TS=$(date +%s)
BODY='{"id":"evt_demo_1","type":"payment.succeeded","data":{"order_id":"'$ORDER_ID'","amount":360}}'
SIG=$(python3 -c 'import hashlib,hmac,os,sys; s=os.environ["PAYMENT_WEBHOOK_SECRET"]; print(hmac.new(s.encode(), f"{sys.argv[1]}.{sys.argv[2]}".encode(), hashlib.sha256).hexdigest())' "$TS" "$BODY")
curl -X POST http://localhost:8000/api/payments/webhook \
  -H "Content-Type: application/json" \
  -H "X-Signature: t=$TS,v1=$SIG" \
  -d "$BODY"

# 3. Stream live tracking updates (SSE with Bearer auth)
curl -N http://localhost:8000/api/orders/$ORDER_ID/track \
  -H "Authorization: Bearer $CUSTOMER_TOKEN"

# 4. Ask AI support (uses tools: get_order, get_order_timeline, get_delay_reason, get_eta)
curl -X POST http://localhost:8000/api/support/ask \
  -H "Authorization: Bearer $CUSTOMER_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"order_id":"'$ORDER_ID'","question":"Where is my order and why is it late?"}'
```

## Key walkthrough questions

- **How double assignment is prevented:** Three independent database layers enforce it: (1) workers claim `jobs` with `FOR UPDATE SKIP LOCKED` and lock the `orders` row first (`job → order → offer → rider`), (2) partial unique index `one_live_offer_per_order` allows at most one `PENDING` or `ACCEPTED` offer per order, and (3) rider capacity is reserved atomically at offer time via `UPDATE riders SET load = load + 1 WHERE id = $1 AND load < capacity RETURNING id` backed by `CHECK (load >= 0 AND load <= capacity)`.
- **What happens when a rider accepts after the 30 s timeout:** `POST /api/riders/:id/offers/:offerId/accept` locks the order and executes `UPDATE offers SET status='ACCEPTED' WHERE id=$1 AND rider_id=$2 AND status='PENDING' AND expires_at > now()`. It matches zero rows even if the 1 s expiry worker hasn't run yet, rolls back, and returns `409 OFFER_EXPIRED`. The expiry worker marks the offer `EXPIRED`, decrements `riders.load`, and requeues a `dispatch` job so the next nearest eligible rider receives the offer.
- **How location writes scale:** `POST /api/riders/:id/location` never touches PostgreSQL (proven by `test_location_ping_does_not_hit_postgres` setting `db_pool = None`). Each ping executes one Redis pipeline (`GEOADD riders:geo`, `ZADD riders:seen`, `SMEMBERS rider:{id}:orders`, `O(log N)`) and publishes only to active orders. Beyond one city, Redis keys shard cleanly by geohash cell.

## Bonus demos

Each bonus feature is toggled via an env flag (all default `true` and tuned so the load test passes cleanly). Reproducible commands and redacted live outputs are in [docs/BONUS_DEMO.md](docs/BONUS_DEMO.md).

1. **Rate limiting (`RATE_LIMIT_ENABLED=true`):** Atomic Redis Lua fixed-window buckets return `429` with `Retry-After` (orders `600/min`, pings `10/s`, support `20/min`, login `10/min` per IP and email).
2. **Surge-aware assignment (`SURGE_ENABLED=true`):** Inspect live state at `GET /api/admin/metrics` (`surge.active`, `surge.ratio`, `surge.effective_radius_km`). In surge, dispatch orders longest-waiting `READY` orders first, widens search radius by `SURGE_RADIUS_MULTIPLIER`, and prefers less-loaded riders within `SURGE_NEAR_TIE_KM`.
3. **Order batching (`BATCHING_ENABLED=true`):** A rider carrying 1 unpicked `READY` order (`load = 1 < capacity`) can receive a 2nd `READY` order if both restaurants are within `0.5 km` and each added detour stays within `1.5 km`. Both orders store shared `batch_group_id` and 4-stop `batch_stops` in `GET /api/orders/:id`, and ETA accounts for extra stops.

## Measured load test results

Command run against the local Docker Compose stack (`api`, `worker`, `postgres:16-alpine`, `redis:7-alpine`):

```bash
python -m scripts.simulate --base-url http://api:8000 --load
```

- **Phase 8 baseline (`RATE_LIMIT`/`SURGE`/`BATCHING` off):** exit `0` in `187.61 s`, `300/300` delivered, `300` `ACCEPTED`, `51` `EXPIRED` (intentionally ignored & reassigned), `86` DB invariant samples, `max_observed_rider_load = 2`, `0` errors, `0` invariant failures.
  - Server-side `POST /api/riders/:id/location` (`n=3107`): p50 **`20.21 ms`**, p95 **`30.36 ms`**, max `163.95 ms` (target: p95 < 50 ms)
  - Server-side `GET /api/riders/:id/offers` (`n=9970`): p50 **`4.53 ms`**, p95 **`10.39 ms`**, max `211.30 ms`
  - DB `READY → first offer` (`n=300`): p50 **`103.12 ms`**, p95 **`194.21 ms`**, max **`215.02 ms`** (target: < 2,000 ms)
  - Client-observed (single `httpx.AsyncClient` loop running 100 rider pollers + order driver): ping p50 `723.88 ms` / p95 `2588.95 ms`; offer observation lag p50 `1476.0 ms` / p95 `4495.44 ms`.
- **Phase 10 re-run (all bonus flags enabled: rate limiting, surge, batching):** exit `0` in `174.92 s`, `300/300` delivered, `300` `ACCEPTED`, `46` `EXPIRED` (intentionally ignored & reassigned), `49` orders batched organically, `79` DB invariant samples, `max_observed_rider_load = 2`, `0` errors, `0` invariant failures.
  - Server-side `POST /api/riders/:id/location` (`n=2394` log window): p50 **`21.06 ms`**, p95 **`32.83 ms`**, max `146.97 ms` (target: p95 < 50 ms)
  - Server-side `GET /api/riders/:id/offers` (`n=7580` log window): p50 **`4.44 ms`**, p95 **`10.23 ms`**, max `119.37 ms`
  - DB `READY → first offer` (`n=300`): p50 **`116.12 ms`**, p95 **`198.78 ms`**, max **`252.00 ms`** (target: < 2,000 ms)
  - Client-observed (single `httpx.AsyncClient` loop): ping p50 `773.42 ms` / p95 `3125.76 ms`; offer observation lag p50 `1499.49 ms` / p95 `4849.77 ms`.
- **Live Oracle Cloud Always Free — Topology B (two `VM.Standard.E2.1.Micro` VMs over private VCN, commit `9a71c5e` with online-only surge fix):**
  - External 100-rider / 300-order `--load` run against `https://129.225.82.170.sslip.io` with DB invariant sampling over an SSH tunnel: exit **`0`** (`212.16 s`), **`300/300`** created (`129.33 s`), **`300/300`** ready, **`300/300`** delivered, `47` intentionally ignored & reassigned, `0` `offers_expired_409`, **`0`** unexpected errors, **`84`** DB invariant samples, **`0`** invariant failures, `max_observed_rider_load = 2`, `/healthz` **`37/37`** `200` (`worker: "ok"`).
  - Client-observed offer lag (`ready_to_first_offer_ms`, `n=300`): p50 `2276.57 ms`, p95 **`7842.45 ms`** (`7.8 s`, above the `2 s` target), max `14794.26 ms`.
  - Client-observed ping (`ping_latency_ms`, `n=3083`): p50 `1287.32 ms`, p95 `5108.87 ms`, max `14932.89 ms`.
- **Earlier single-VM Oracle Cloud Always Free (`VM.Standard.E2.1.Micro`, 1 OCPU / 1 GB RAM + 2 GB swap, over public HTTPS):**
  - End-to-end smoke test passed (`200`/`201` across `/docs`, `/healthz`, eval actors, location ping, order create, signed webhook, dispatch, accept, AI support, pickup, deliver).
  - External 100-rider / 300-order `--load` run against `https://129.225.82.170.sslip.io`: DB invariants all **`0`** (`double_accepted=0`, `capacity_violations=0`, `load_drift=0`), `0` container restarts, `48` batched orders, `56` expired & reassigned, `293/299` delivered before drain timeout (`10` transient timeout/`502` errors from 1-OCPU TLS saturation and Caddy/uvicorn keep-alive mismatch — resolved by splitting onto two Always Free VMs and fixing keep-alive).

## Assumptions and known limitations

- **Client-supplied item prices:** Accepted at `POST /api/orders` because there is no menu API; totals are still computed server-side as integers.
- **SSE authentication header:** `GET /api/orders/:id/track` uses `Authorization: Bearer ...` per spec. Standard browser `EventSource` cannot send custom headers, so web UIs should use `fetch()` streaming.
- **AI support provider & data flow:** Live `POST /api/support/ask` uses **Groq** (`openai/gpt-oss-20b` via `https://api.groq.com/openai/v1`) with tool calls (`get_order`, `get_order_timeline`, `get_delay_reason`, `get_eta`). Order data from those tool calls is sent to Groq to generate the explanation (the server still authors the ground-truth status line and enforces JWT customer scoping). If `LLM_API_KEY` is empty, the API errors/times out (> 8 s), or the reply contradicts the DB status, it falls back automatically to the deterministic template (`source: "template"`).
- **Live offer lag under load:** On the two-VM `VM.Standard.E2.1.Micro` Always Free deployment, simulator-measured client-observed offer lag (`ready_to_first_offer_ms`) p95 was **`7.8 s`** (`7842.45 ms`), above the `2 s` target (by comparison, local Docker DB-measured `READY → first offer` p95 was `198.78 ms`).
- **Single-city Redis GEO:** All riders share `riders:geo` and `riders:seen`; multi-city scale requires zone sharding (described in [ARCHITECTURE.md](ARCHITECTURE.md)).
- **Mock payment webhook:** Tests sign events using `PAYMENT_WEBHOOK_SECRET` configured on the deployment host; no real payment gateway is called.

## AI usage log

See [AI_USAGE.md](AI_USAGE.md).
