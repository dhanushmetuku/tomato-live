# AI Usage Log

Honest log of AI-assisted work performed during the build, updated at the end of each phase.

## Phase 1 — Skeleton, Docker, schema, errors, auth, eval hooks, health

- **Date:** 2026-12-26
- **Tool:** Antigravity (Gemini)
- **What I asked:** Build Tomato Live backend phase by phase per the brief and `docs/SPEC.md`, starting with Phase 1.
- **What was generated:**
  - Repo scaffolding: `.gitignore`, `.env.example`, `requirements.txt`, `requirements-dev.txt`, `pyproject.toml`, `Dockerfile`, `docker-compose.yml`, `.github/workflows/ci.yml`.
  - Initial schema migration `migrations/001_initial.sql` (tables, CHECK constraints, unique constraints, partial unique index `one_live_offer_per_order`, and queue/offer/order indexes).
  - Core app: `app/config.py`, `app/logging_config.py`, `app/errors.py`, `app/infra/db.py`, `app/infra/redis_client.py`, `app/infra/security.py`, `app/domain/auth.py`, `app/domain/eval_actors.py`, `app/api/models.py`, `app/api/deps.py`, `app/api/routes/health.py`, `app/api/routes/auth.py`, `app/api/routes/eval.py`, `app/main.py`, `app/worker/main.py`.
  - Scripts: `scripts/migrate.py`, `scripts/seed.py`.
  - Integration tests: `tests/conftest.py`, `tests/test_errors_and_health.py`, `tests/test_auth.py`, `tests/test_eval_hooks.py`, `tests/test_schema_constraints.py`.
  - Docs: `README.md`, `AI_USAGE.md`.
- **What was checked and how:**
  - Environment probe checked Python (`C:\Python314\python.exe`, 3.14.3), `docker` (not found), `git` (not found), `psql` (not found), `redis-server` (not found), `gitleaks` (not found), `wsl` (not installed).
  - Offline Python syntax/bytecode compilation (`python -m compileall`) — result recorded in Phase 1 report.
  - Real PostgreSQL 16 / Redis 7 integration tests, `ruff`, `mypy`, Docker Compose boot, and `gitleaks` were **not** run yet because those tools/services are unavailable in this sandbox.
- **What was wrong and fixed:**
  - Caught during review before finishing Phase 1: `app/main.py` called `create_app()` eagerly at import time (which would crash imports without env vars); changed to lazy module `__getattr__`.
  - Caught during review before finishing Phase 1: Starlette's `ServerErrorMiddleware` wraps `@app.middleware("http")`, so resetting `request_id_var` in `finally` would drop `request_id` on uncaught 500 responses; fixed by storing `request.state.request_id` and reading it inside all exception handlers (and emitting `X-Request-ID`).
  - Noted in `eval_actors.py`: hashing up to 3,000 Argon2 passwords during `POST /api/eval/actors` would be slow; used a non-Argon2 sentinel (`!eval-token-only`) so bulk provisioning stays fast and eval accounts cannot log in via password.
- **My review notes:** _(leave blank for human reviewer)_

## Phase 2 — Orders, idempotency, state machine

- **Date:** 2026-12-26
- **Tool:** Antigravity (Gemini)
- **What I asked:** Proceed with Phase 2 (and omit admin login note from README).
- **What was generated:**
  - Added `run_with_tx_retry` in `app/infra/db.py` for transient deadlock/serialization retries.
  - Added `app/domain/orders.py` (`ORDER_TRANSITIONS` single table, server-side total calculation, canonical request hash, atomic `INSERT ... SELECT ... FROM restaurants ... ON CONFLICT (customer_id, idempotency_key) DO NOTHING`, transactional status changes enforcing lock order `job -> order -> offer -> rider`, `dispatch` job enqueue on `READY`, offer cancellation and `riders.load` updates on `CANCELLED` and `DELIVERED`).
  - Added `app/api/routes/orders.py` (`POST /api/orders`, `GET /api/orders/:id`, `POST /api/orders/:id/status`) and Pydantic models in `app/api/models.py`; wired router in `app/main.py`.
  - Added `tests/test_orders.py` (exhaustive 144-case transition matrix unit test, payment-required test, idempotency replay/mismatch, 50 concurrent creates, full lifecycle + authorization + cancel cleanup).
  - Updated `README.md` (omitted admin login line, updated Phase 2 feature status).
- **What was checked and how:**
  - Checked in the offline sandbox with `compileall` and line-length checks (see Phase 2 report); real PostgreSQL 16 integration tests await Docker Desktop setup.
- **What was wrong and fixed:**
  - Caught during design review before finishing Phase 2: deleting a `dispatch` job inside `CANCELLED` after locking `orders` would invert the `job -> order` lock order with workers; updated `transition_order_status` to lock any `dispatch` job row `FOR UPDATE` before locking `orders`.
  - Added a 32-bit signed integer bound (`2_147_483_647`) in `compute_total` so valid item counts/prices cannot overflow PostgreSQL `INTEGER`.
- **My review notes:** _(leave blank for human reviewer)_

## Phase 3 — Signed payment webhook

- **Date:** 2026-12-26
- **Tool:** Antigravity (Gemini)
- **What I asked:** Verify WSL 2 + Docker Desktop after restart and continue into Phase 3.
- **What was generated:**
  - `app/domain/payments.py`: raw-body HMAC-SHA256 verification (`hmac.compare_digest`), strict `X-Signature: t=<unix>,v1=<hex>` parsing, 300 s timestamp tolerance check (checked after signature verification), transactional `payment_events` idempotency + order lock (`FOR UPDATE`), 404 on unknown order, 422 rollback on amount mismatch, `REFUND_REQUIRED` on late payment for a cancelled order, fail-closed 503 if `PAYMENT_WEBHOOK_SECRET` is unset.
  - `app/api/routes/payments.py`: `POST /api/payments/webhook` reading raw bytes before JSON parsing; rejects booleans/negatives/overflow for `data.amount`; ignores non-`payment.succeeded` event types with 200 `{"status": "ignored"}`.
  - `tests/test_payments.py`: signature unit tests + real-Postgres integration tests (raw-body pretty JSON, 10 concurrent replays, forged/stale/ignored/unknown/mismatch rollback, cancelled-order `REFUND_REQUIRED`, unset-secret fail-closed).
- **What was checked and how:**
  - Verified WSL 2 (`docker-desktop`, v2), Docker Engine `29.10.2`, Docker Compose `v5.8.1`, Git `2.56.1.windows.2`.
  - Booted `docker compose up --build -d` (all healthy; `GET /healthz` returned `200`, `GET /` returned `307`, worker heartbeat logged `postgres: ok, redis: ok`).
  - Ran `ruff check .` (All checks passed), `ruff format --check .` (36 files formatted), `mypy app` (0 errors in 25 files), and `pytest -v` against real PostgreSQL 16 (`tomato_test`) and Redis 7 (DB index `1`): `30 passed in 13.44s`.
- **What was wrong and fixed:**
  - Locked `orders` row before `INSERT INTO payment_events` so unknown orders return `404` instead of triggering a foreign-key violation error; raised `AppError(422, ...)` after `ON CONFLICT DO NOTHING` insert so mismatched amounts roll back `payment_events` cleanly.
  - Verified HMAC signature before checking the 300 s timestamp window so forged requests always receive `401` rather than leaking timestamp checks.
  - Real `ruff` found 3 false-positive `S105`/`S106` warnings on `token_type="bearer"` (scoped `# noqa` added) and 5 `S608` warnings on `f"{_ORDER_COLUMNS}"` in `app/domain/orders.py` (replaced with explicit static SQL column lists).
  - Real `mypy` flagged `Redis.from_url` returning `Any` (scoped `# type: ignore[no-any-return]` added).
  - Real `pytest` caught Pydantic `EmailStr` (`email-validator`) rejecting `.local` TLDs (`@eval.local`, `@test.local`, `@demo.local`) in `test_eval_actors_contract_and_offline_riders` and `test_order_lifecycle_authorization_and_side_effects`; switched to RFC 2606 `@eval.example.com`, `@demo.example.com`, and `admin@example.com`.
  - Set `asyncio_default_fixture_loop_scope = "function"` in `pyproject.toml` to clear the `pytest-asyncio` deprecation warning.
- **My review notes:** _(leave blank for human reviewer)_

## Phase 4 — Rider locations and offline detection

- **Date:** 2026-12-26
- **Tool:** Antigravity (Gemini)
- **What I asked:** Leave git until the end and proceed with Phase 4.
- **What was generated:**
  - `app/domain/locations.py`: Redis-only location ingestion (`GEOADD` with longitude first, `ZADD riders:seen`, `SMEMBERS rider:{id}:orders`, pub/sub fan-out to `order:{id}`), query-time online filtering (`find_nearby_online_riders`), atomic Lua stale-rider eviction (`sweep_stale_riders` in batches of 500), silent-rider flagging for active orders (`flag_silent_active_riders`), drift reconciliation (`rebuild_rider_order_sets`), and best-effort post-commit `SREM`.
  - `app/api/routes/riders.py` & `app/api/models.py`: `POST /api/riders/:id/location` enforcing rider JWT equality with `:id` and Web Mercator latitude bounds (`[-85.05112878, 85.05112878]`).
  - `app/worker/sweeps.py` & `app/worker/main.py`: 5 s offline sweep + silent-rider flagging loop and 30 s `rider:{id}:orders` rebuild loop.
  - `app/api/routes/orders.py`: post-commit `remove_order_from_rider_set` on `DELIVERED` / `CANCELLED`.
  - `app/config.py` & `.env.example`: added `RIDER_OFFLINE_SECONDS=60`.
  - `tests/test_locations.py`: real Redis 7 + PostgreSQL 16 integration tests covering auth, coordinate bounds, `GEOPOS` `(lng, lat)` order, pub/sub delivery, query-time offline filtering, atomic Lua eviction, silent active-order flagging, drift rebuild, post-commit `SREM`, and Postgres independence (`db_pool = None`).
- **What was checked and how:**
  - Ran `ruff check .` (All checks passed), `ruff format --check .` (40 files formatted), `mypy app` (0 errors in 28 files), and `pytest -v` against real PostgreSQL 16 (`tomato_test`) and Redis 7 (DB index `1`): `35 passed in 15.25s`.
  - Rebuilt and restarted `api` and `worker` with `docker compose up --build -d api worker`.
- **What was wrong and fixed:**
  - Validated latitude against Redis GEO's Web Mercator bound (`[-85.05112878, 85.05112878]`) so extreme coordinates return `400` instead of a Redis `500`.
  - Used an atomic Lua script for stale eviction so a rider pinging between `ZRANGEBYSCORE` and `ZREM` cannot be erroneously removed.
  - Real `mypy` flagged 3 `redis.asyncio` `Awaitable[T] | T` union returns in `app/domain/locations.py`; fixed with explicit `cast(Awaitable[...], ...)`.
- **My review notes:** _(leave blank for human reviewer)_

## Phase 5 — Dispatch, offers, expiry, and race tests

- **Date:** 2026-12-26
- **Tool:** Antigravity (Gemini)
- **What I asked:** Continue with Phase 5.
- **What was generated:**
  - `app/domain/dispatch.py`: `process_next_dispatch_job` (`FOR UPDATE SKIP LOCKED` on `jobs`, lock order `job -> order -> offer -> rider`, Redis GEO nearest-online lookup, atomic `UPDATE riders SET load = load + 1 WHERE load < capacity`, 30 s `PENDING` offer, 2 s reschedule when no rider free, cooldown round-2 re-offer so orders are never dropped), `list_pending_offers`, `accept_offer` (order-first lock, conditional offer & order updates rolling back on 0 rows, idempotent repeat accept by winner, load unchanged on accept), and `expire_overdue_offers` (1 s sweep, per-offer tx, frees load, requeues dispatch with `ON CONFLICT DO NOTHING`).
  - `app/api/routes/riders.py` & `app/api/models.py`: added `GET /api/riders/:id/offers` and `POST /api/riders/:id/offers/:offerId/accept` (strict rider ownership check + post-commit `SADD rider:{id}:orders`).
  - `app/worker/sweeps.py` & `app/worker/main.py`: added `run_dispatch_loop` (~200 ms idle poll) and `run_offer_expiry_loop` (1 s).
  - `app/config.py`, `.env.example`, `README.md`: added `DISPATCH_RADIUS_KM`, `DISPATCH_OFFER_TTL_SECONDS`, `DISPATCH_RETRY_SECONDS`, `DISPATCH_ROUND_COOLDOWN_SECONDS`, `DISPATCH_POLL_INTERVAL_MS`, `DISPATCH_CANDIDATE_COUNT`.
  - `tests/test_dispatch.py`: real Postgres/Redis tests for end-to-end dispatch + repeat accept, 10 parallel workers on 1 order, capacity enforcement under parallel dispatch, late accept after expiry returning 409 and moving to next rider, accept racing expiry (10 trials), accept racing cancel (10 trials), silent rider skipping + cooldown round 2.
- **What was checked and how:**
  - Ran `ruff check .` (All checks passed), `ruff format --check .` (42 files formatted), `mypy app` (0 errors in 29 files), and `pytest -v` against real PostgreSQL 16 (`tomato_test`) and Redis 7 (DB index `1`): `42 passed in 22.18s`.
  - Rebuilt and restarted `api` and `worker` with `docker compose up --build -d api worker`.
- **What was wrong and fixed:**
  - Caught unused `$1` parameter bug in `accept_offer`'s `UPDATE orders` SQL (`$2`/`$3` -> `$1`/`$2`) before running tests.
  - Moved `offer_accepted` log outside the retryable transaction block so rolled-back attempts are never logged as accepted.
  - Used `ON CONFLICT (kind, order_id) DO NOTHING` when requeuing dispatch on offer expiry to avoid waiting on any locked job row.
  - Wrapped a 101-character comment line in `tests/test_dispatch.py:537` flagged by `ruff check`.
- **My review notes:** _(leave blank for human reviewer)_

## Phase 6 — Live tracking (SSE) and ETA

- **Date:** 2026-12-26
- **Tool:** Antigravity (Gemini)
- **What I asked:** Proceed with Phase 6 (and confirmed Phase 7 tool names: `get_order`, `get_order_timeline`, `get_delay_reason`, `get_eta`).
- **What was generated:**
  - `app/domain/eta.py`: pure haversine distance, 1.3x road factor, speed-based travel time, remaining prep calculation, pre-pickup (`max(remaining_prep, rider->rest) + rest->drop`), post-pickup (`rider->drop`), unassigned note (`excludes_assignment`), terminal values (`0` delivered, `None` cancelled), never negative.
  - `app/domain/tracking.py`: `load_tracking_context` (brief DB read + Redis `GEOPOS`, releases connection immediately), `stream_order_tracking` (subscribes to `order:{id}` before snapshot, emits `snapshot`/`status`/`location`/`eta`, enriches location pings with cached order status and recomputed ETA without Postgres hits, 10 s recovery snapshot, 15 s heartbeat, closes on `DELIVERED`/`CANCELLED`).
  - `app/infra/events.py`: best-effort post-commit `publish_order_status_event` wired after status changes, offer accept, and payment webhook updates.
  - `app/api/routes/orders.py`: `GET /api/orders/:id/track` (Bearer auth, owning customer or admin, pre-stream authorization for clean JSON errors, `X-Accel-Buffering: no`).
  - `app/config.py`, `.env.example`, `README.md`: added `AVG_SPEED_KMH=20.0`.
  - `tests/test_tracking.py`: ETA unit tests + real Postgres/Redis SSE tests (auth, no DB conn held while streaming, live `snapshot`/`status`/`location`/`eta`, shrinking ETA, terminal auto-close, missed pub/sub recovery).
- **What was checked and how:**
  - Ran full `pytest -v` against real PostgreSQL 16 (`tomato_test`) and Redis 7 (DB index `1`): `47 passed in 25.07s`.
  - After fixing `UP038`, `rider_id` narrowing, and line length in `app/domain/tracking.py`, ran `mypy app` (0 errors in 32 files), `pytest -v tests/test_tracking.py` (`5 passed in 2.79s`), `ruff check .` (All checks passed), and `ruff format --check .` (46 files formatted).
  - Rebuilt and restarted `api` and `worker` with `docker compose up --build -d api worker`.
- **What was wrong and fixed:**
  - Simplified `publish_order_status_event` to publish a single `status` event (instead of both `status` and `eta`) so SSE subscribers do not emit duplicate `eta` frames.
  - Guarded `bool` values out of `isinstance(..., int | float)` coordinate checks in `stream_order_tracking`, narrowed `event_rider_id` to `str | None` for `mypy`, and wrapped line 245 to stay within 100 chars.
- **My review notes:** _(leave blank for human reviewer)_

## Phase 7 — AI support and delay reasons

- **Date:** 2026-12-26
- **Tool:** Antigravity (Gemini)
- **What I asked:** Continue with Phase 7 using confirmed tool names `get_order`, `get_order_timeline`, `get_delay_reason`, `get_eta`.
- **What was generated:**
  - `app/domain/delays.py`: deterministic `classify_delay_reason` covering all 10 canonical reasons plus `list_delays_for_ops` (`GET /api/admin/delays`).
  - `app/infra/llm.py`: OpenAI-compatible tool-calling client using `httpx.AsyncClient` with bounded tool rounds, strict timeout (`LLM_TIMEOUT_SECONDS=8.0`), allowlisted tool execution, and clean fallback on any failure/timeout.
  - `app/domain/support.py`: JWT-scoped tool executor (`get_order`, `get_order_timeline`, `get_delay_reason`, `get_eta` never trust model-supplied customer IDs), server-authored status sentence, `mentions_conflicting_status` hallucination guard, and deterministic template fallback.
  - `app/api/routes/support.py` (`POST /api/support/ask`) and `app/api/routes/admin.py` (`GET /api/admin/delays`).
  - Moved `httpx==0.28.1` from `requirements-dev.txt` into `requirements.txt` so the runtime image includes it.
  - `app/config.py`, `.env.example`, `README.md`: added `LLM_API_KEY`, `LLM_MODEL`, `LLM_API_BASE_URL`, `LLM_TIMEOUT_SECONDS`.
  - `tests/test_support.py`: unit tests for all 10 delay reasons, hallucination guard, exact tool names, plus real Postgres/Redis integration tests (template mode, cross-customer 403, admin delays, tool-calling prompt-injection defense, hallucination fallback, timeout fallback).
- **What was checked and how:**
  - Built updated runtime images including `httpx==0.28.1` and ran full `pytest -v` against real PostgreSQL 16 (`tomato_test`) and Redis 7 (DB index `1`): `52 passed in 26.16s`.
  - After wrapping line 95 in `app/infra/llm.py`, ran `ruff check .` (All checks passed), `ruff format --check .` (52 files formatted), `mypy app` (0 errors in 37 files), and `pytest -v tests/test_support.py` (`5 passed in 1.80s`).
  - Rebuilt and restarted `api` and `worker` with `docker compose up --build -d api worker`.
- **What was wrong and fixed:**
  - Moved `httpx==0.28.1` into `requirements.txt` before building so runtime `app/infra/llm.py` works in the production container.
  - Replaced literal dummy key strings in `tests/test_support.py` with `secrets.token_urlsafe(12)`.
  - Wrapped line 95 in `app/infra/llm.py` to satisfy the 100-char line limit.
- **My review notes:** _(leave blank for human reviewer)_

## Phase 8 — Admin metrics, simulator, and load test

- **Date:** 2026-12-26
- **Tool:** Antigravity (Gemini)
- **What I asked:** Proceed with Phase 8.
- **What was generated:**
  - `app/domain/metrics.py` and `GET /api/admin/metrics` in `app/api/routes/admin.py` (queue depth, oldest waiting order age, pending/accepted/expired offer counts, online riders, silent-flagged riders, total riders & free slots, orders by status).
  - `tests/test_metrics.py`: auth + metrics count test against real Postgres/Redis.
  - `scripts/simulate.py`: 100 moving riders (5 s pings), 200 default / 300 `--load` orders over 120 s, signed webhooks, intentional offer ignores, periodic DB invariant sampler + end check (no double acceptance, load <= capacity, derived load match, no stuck orders when free slots exist).
- **What was checked and how:**
  - `ruff==0.8.6 check .` (All checks passed), `ruff==0.8.6 format --check .` (55 files formatted), `mypy app` (0 errors in 38 files), `pytest -v` (`53 passed in 27.89s`).
  - Ran `python -m scripts.simulate --base-url http://api:8000 --load` against live Docker Compose: exited `0`, `300/300` delivered, `51` ignored offers expired & reassigned, `86` DB samples, `max_observed_rider_load=2`, `0` errors, `0` invariant failures.
  - Measured server-side latencies from API logs (`POST /location` p50 `20.21 ms` / p95 `30.36 ms`, `GET /offers` p50 `4.53 ms` / p95 `10.39 ms`) and DB dispatch latency (`READY -> first offer` p50 `103.12 ms` / p95 `194.21 ms` / max `215.02 ms`).
- **What was wrong and fixed:**
  - First `--load` run hit 300/300 webhook `401` errors because `_sign()` already returned `t=...,v1=...` and the caller wrapped it in `f"t={ts},v1={sig}"`. Fixed to pass `sig_header` directly.
  - Staggered rider initial ping and offer-poll jitter in `scripts/simulate.py` to avoid artificial lockstep thundering herd.
  - Replaced polling sleep loop in `scripts/simulate.py` with `all_delivered_event: asyncio.Event` (`ASYNC110`) and `contextlib.suppress(TimeoutError)` (`SIM105`).
- **My review notes:** _(leave blank for human reviewer)_

## Phase 9 — Bonus: rate limiting, surge-aware assignment, order batching

- **Date:** 2026-12-26
- **Tool:** Antigravity (Gemini)
- **What I asked:** Proceed with Phase 9 (all 3 bonus features).
- **What was generated:**
  - `migrations/002_batching.sql`: added nullable `batch_group_id` and `batch_stops` JSONB columns to `orders`.
  - `app/infra/rate_limit.py`: atomic Redis Lua fixed-window rate limiter returning `429` with `Retry-After` (wired on orders, pings, support, and login per IP + email; fail-open on transient Redis error).
  - `app/domain/surge.py`: demand-to-supply surge computation, longest-waiting dispatch priority (`FOR UPDATE OF j SKIP LOCKED`), radius widening, near-tie lower-load ranking, exposed at `GET /api/admin/metrics`.
  - `app/domain/batching.py`: 2-order route batching (<= 500 m restaurant gap, bounded per-order detour across pickup-before-dropoff sequences, stop sequence stored on accept, ETA updated to include extra stops, fallback to normal dispatch when incompatible).
  - Updated `app/domain/dispatch.py`, `app/domain/eta.py`, `app/domain/orders.py`, `app/domain/tracking.py`, `app/domain/metrics.py`, `app/api/models.py`, `app/api/routes/{auth,orders,riders,support,admin}.py`, `app/config.py`, `.env.example`, `README.md`.
  - `tests/test_bonus.py`: unit + real Postgres/Redis tests for all 3 bonus features.
- **What was checked and how:**
  - Applied `migrations/002_batching.sql` to `tomato_test` and live `tomato` via `scripts.migrate` / Docker Compose `migrate`.
  - Ran `mypy app` (0 errors in 41 files) and `pytest -v` against real PostgreSQL 16 (`tomato_test`) and Redis 7 (DB index `1`): `58 passed in 32.31s`.
  - After removing unused `Any` import in `tests/test_bonus.py`, ran `ruff==0.8.6 check .` (All checks passed) and `ruff==0.8.6 format --check .` (59 files formatted).
  - Rebuilt and restarted `migrate`, `api`, and `worker` with `docker compose up --build -d migrate api worker`.
- **What was wrong and fixed:**
  - Removed unused `typing.Any` import in `tests/test_bonus.py` flagged by `ruff`.
- **My review notes:** _(leave blank for human reviewer)_

## Phase 10 — Architecture, README, submission gate, and final git check

- **Date:** 2026-12-26
- **Tool:** Antigravity (Gemini)
- **What I asked:** Proceed with Phase 10 (`ARCHITECTURE.md`, final `README.md`, re-run `--load` with bonuses enabled, git init, `gitleaks` scan, public repo creation and push).
- **What was generated:**
  - `ARCHITECTURE.md`: Mermaid component diagram, dispatch sequence diagram (offer/accept/expiry), ER diagram, constraints/indexes table, lock order and load invariant, all 7 required trade-offs, time complexity and city-zone sharding plan, observability and failure behaviour.
  - Finalized `README.md`: exact 51-key `.env.example` table, API usage, state transition table, SSE event format, signed webhook `curl` example, walkthrough answers, bonus demos, measured Phase 8 + Phase 10 load results, assumptions/limitations, and link to `AI_USAGE.md`.
- **What was checked and how:**
  - Verified 51/51 `.env.example` keys present in `README.md` and 48/48 app keys present in `app/config.py` (3 compose-only).
  - Verified OpenAPI routes on live `http://127.0.0.1:8000/openapi.json` match the brief character-for-character.
  - Ran `scripts/simulate.py --base-url http://api:8000 --load` with all 3 bonus flags enabled: exit `0`, `300/300` delivered, `46` expired & reassigned, `49` batched orders, `79` DB invariant samples, `0` errors, `0` invariant failures; server-side ping p95 `32.83 ms`, DB `READY -> first offer` p95 `198.78 ms` / max `252.00 ms`.
  - Initialized git on `main` (commit `e05137f`, 72 files, `.env` excluded) and ran `zricethezav/gitleaks:v8.21.2 detect --source /repo --verbose` over the full history: `1 commits scanned`, `no leaks found`.
  - Created public repository `https://github.com/dhanushmetuku/tomato-live`.
- **What was wrong and fixed:** _(none)_
- **My review notes:** _(leave blank for human reviewer)_

## Deployment fix (Oracle Cloud)

- **Date:** 2026-12-26
- **Tool:** Antigravity (Gemini)
- **What was wrong and fixed:** First live boot with `SEED_DEMO=true` on Oracle Cloud (`VM.Standard.E2.1.Micro`, `129.225.82.170`) failed in `app/domain/auth.py` with `KeyError: "Attempt to overwrite 'created' in LogRecord"` because `created` is a reserved attribute on Python's `logging.LogRecord`. Renamed `extra={"created": results}` to `extra={"seeded": results}` and added `test_seed_demo_actors_idempotent` in `tests/test_auth.py`.
- **My review notes:** _(leave blank for human reviewer)_
- **Live load test & keep-alive fix:** External `scripts/simulate.py --base-url https://129.225.82.170.sslip.io --load` hit `double_accepted=0`, `capacity_violations=0`, `load_drift=0`, `0` restarts, `48` batched orders, and `56` expired/reassigned offers, while catching a Caddy/uvicorn keep-alive race (`502 use of closed network connection` because uvicorn defaulted to 5 s vs Caddy 120 s). Fixed by setting Caddy `keepalive 30s` and uvicorn `--timeout-keep-alive 75`. Recorded honestly in `README.md` (`293/299` delivered before drain timeout under 1-OCPU `E2.1.Micro` TLS saturation).

## API & OpenAPI contract fixes

- **Date:** 2026-12-26
- **Tool:** Antigravity (Gemini)
- **What I asked:** Fix 5 API/OpenAPI contract issues (minimal `POST /api/orders` body + zero-total payment check, `400` `ErrorResponse` and remove `HTTPValidationError`, document webhook body while keeping raw-body HMAC verification, mark `Idempotency-Key` required while keeping `400`, document `role` as `customer`/`restaurant`/`rider`), writing a failing test for each first.
- **What was generated:**
  - `tests/test_contract_fixes.py`: 5 regression tests (confirmed failing 5/5 before edits).
  - `app/api/models.py`: optional `items` (default `[]`) and `delivery` (default `None`) on `CreateOrderRequest`; `PaymentWebhookData` and `PaymentWebhookRequest` schema models; `json_schema_extra={"enum": ["customer", "restaurant", "rider"]}` on `RegisterRequest.role` (retaining `403` for `admin`).
  - `app/domain/orders.py` & `app/api/routes/orders.py`: handle `drop_lat`/`drop_lng` as `None` (defaulting delivery near the restaurant via SQL `COALESCE` offset `0.005` lat, rejecting half-specified coordinates), keep `total = 0` valid for payment webhook.
  - `app/api/routes/payments.py`: attach `openapi_extra.requestBody` referencing `#/components/schemas/PaymentWebhookRequest` without parsing JSON before raw-body HMAC verification.
  - `app/main.py`: `custom_openapi` registers `PaymentWebhookRequest`/`PaymentWebhookData` and `ErrorResponse`, converts FastAPI's auto-generated `422 HTTPValidationError` responses to `400 ErrorResponse` (keeping intentional semantic `422`s), removes `HTTPValidationError`/`ValidationError`, and marks `Idempotency-Key` `required: True` in OpenAPI while keeping runtime `400 MISSING_IDEMPOTENCY_KEY`.
- **What was checked and how:**
  - Note: `docs/BRIEF.md` is not present on disk (`docs/` only has `DEPLOY_ORACLE.md`), so the brief pasted in chat was checked (it specifies no `POST /api/orders` body fields beyond the `Idempotency-Key` header).
  - Verified `tests/test_contract_fixes.py` failed 5/5 before implementation edits.
  - Verified in Docker against real PostgreSQL 16 (`tomato_test`) and Redis 7 (DB index `1`): `ruff 0.8.6 check .` (`All checks passed!`), `ruff 0.8.6 format --check .` (`60 files already formatted`), `mypy app` (`Success: no issues found in 41 source files`), `pytest -v` (`64 passed in 57.99s`), plus OpenAPI `$ref`/contract assertion script (`dangling_refs: 0`).
- **What was wrong and fixed:** _(none)_
- **My review notes:** _(leave blank for human reviewer)_

## Worker Redis heartbeat and `/healthz` check

- **Date:** 2026-12-27
- **Tool:** Antigravity (Gemini)
- **What I asked:** As a separate commit, have the worker write a heartbeat to Redis and have `/healthz` report it as a `"worker"` check; test it and ask before redeploying.
- **What was generated:**
  - `app/infra/redis_client.py`: `WORKER_HEARTBEAT_KEY` (`worker:heartbeat`), `WORKER_HEARTBEAT_TTL_SECONDS` (`90`), `record_worker_heartbeat`, `clear_worker_heartbeat`, and `check_worker_health`.
  - `app/worker/main.py`: `_run_heartbeat_loop` writes the Redis heartbeat when Postgres and Redis are healthy; `run_worker` clears it best-effort on clean shutdown.
  - `app/api/models.py` & `app/api/routes/health.py`: added `"worker"` (`"ok" | "error"`) to `HealthChecks` and `/healthz` (returning `503` with `Retry-After: 5` when missing/expired or Redis is down).
  - `tests/test_errors_and_health.py`: updated `/healthz` assertions and added tests for missing heartbeat (`503`) and `_run_heartbeat_loop` TTL write + shutdown clear against real PostgreSQL 16 and Redis 7.
- **What was checked and how:** Verified in Docker against real PostgreSQL 16 (`tomato_test`) and Redis 7 (DB index `1`): `ruff 0.8.6 check --no-cache .` (`All checks passed!`), `ruff 0.8.6 format --no-cache --check .` (`60 files already formatted`), `mypy app` (`Success: no issues found in 41 source files`), `pytest -v` (`66 passed in 56.08s`), and OpenAPI `$ref` check (`dangling_refs: 0`).
- **What was wrong and fixed:** _(none)_
- **My review notes:** _(leave blank for human reviewer)_

## Performance fixes, simulator invariant gate, and Oracle Always Free topologies

- **Date:** 2026-12-27
- **Tool:** Antigravity (Gemini)
- **What I asked:** Stay on Oracle Cloud Always Free; implement fixes 2, 3, 4, 5, and 7 tests-first (one commit each), make `scripts/simulate.py` fail on zero DB invariant samples, profile CPU waste before/after, and prepare A1.Flex ARM64 + two-E2.1.Micro private-VCN deployments in `docs/DEPLOY_ORACLE.md` without pushing or redeploying.
- **What was generated (separate local commits):**
  - `1cc27a9` (Fix 2): `OrderEventSnapshot` / `fetch_order_event_snapshot` + `build_tracking_context` eliminate the second `pool.acquire()` inside `publish_order_status_event` on webhook, status transitions, and offer accept (`tests/test_tracking.py`).
  - `053ac92` (Fix 3): `process_next_dispatch_job` checks for a due `dispatch` job without opening a tx or calling `get_surge_state()`; `SurgeCache(ttl_seconds=1.0)` avoids scanning `riders` per job during bursts (`tests/test_bonus.py`).
  - `20b7843` (Fix 4): `flag_silent_active_riders` accepts `warned_pairs` (held in `run_offline_sweep_loop`) to log once per silence transition and skip redundant Redis set rewrites (`tests/test_locations.py`).
  - `2fa1d49` (Fix 5): `DB_POOL_ACQUIRE_TIMEOUT_MS=3000` + `acquire_connection` (via `id(pool)` registry cleared in `close_pool`) fails fast with `503 DEPENDENCY_UNAVAILABLE` and `Retry-After: 5` (`tests/test_errors_and_health.py`).
  - `a68b9d5` (Fix 7 + invariant gate): `_format_exc` prints exception class names in `scripts/simulate.py`, tracks `orders_creation_elapsed_seconds`, warns when `--database-url` is unset, and fails non-zero with `zero_db_invariant_samples` when `db_invariant_samples == 0` (`tests/test_simulate.py`).
  - `362ff81` (CPU profile): converted `app/api/deps.py` dependencies to `async def` (eliminating `2,400` `anyio.to_thread.run_sync` calls per 200 requests) and skipped `200 /healthz` `http_request` INFO logs.
  - Deployments: `docker-compose.a1.yml`, `docker-compose.edge.yml`, `docker-compose.data.yml`, and updated `docs/DEPLOY_ORACLE.md` (private VCN IPs, Redis `--requirepass`, `scram-sha-256`, no public `5432`/`6379`).
- **What was checked and how:**
  - Every fix test verified failing before implementation and passing after.
  - Full suite in Docker (`python:3.12.16`, real Postgres 16 + Redis 7 DB `1`): `ruff 0.8.6 check .` (`All checks passed!`), `ruff 0.8.6 format --check .` (`61 files already formatted`), `mypy app` (`Success: no issues found in 41 source files`), `pytest -v` (`72 passed in 44.10s`).
  - Before/after CPU profiler (`profile_local.py`): idle 5 s worker CPU `113.55 ms` -> `37.61 ms` (`-66.9%`), idle `riders` seq scans `21` -> `0`, idle `orders` idx scans `21` -> `0`, idle `blks_hit` `1,330` -> `710`, silent-rider warnings over 5 sweeps `100` -> `20`; per-request CPU dropped `61–67%` across all hot routes (`GET /offers` `9.08 -> 2.98 ms`, `POST /location` `10.53 -> 3.60 ms`, `POST /orders` `13.83 -> 5.04 ms`, `POST /webhook` `14.32 -> 5.27 ms`, `POST /status` `15.52–16.85 -> 5.87–6.40 ms`, `POST /accept` `16.69 -> 6.07 ms`).
  - All 3 Compose topologies validated with `docker compose config --quiet`.
  - Local `scripts/simulate.py --base-url http://api:8000 --load` with live DB sampling: exit `0`, `300/300` created (`120.61 s` incl. last order's prep sleep), `300/300` delivered, `85` DB samples, `0` errors, `0` invariant failures; client ping p50 `16.19 ms`, p95 `633.61 ms`, offer lag p50 `461.52 ms`, p95 `1,078.39 ms`.
- **What was wrong and fixed:** Caught `TypeError: cannot create weak reference to 'Pool' object` (`asyncpg.Pool` uses `__slots__`) and `ASYNC109` on `timeout` param name in `acquire_connection`; resolved with `id(pool)` registry + `close_pool` and `acquire_timeout_seconds`.
- **My review notes:** _(leave blank for human reviewer)_
