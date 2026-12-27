# Tomato Live — Architecture

Food order dispatch and live tracking backend designed for 50,000 orders/day in one city. Correctness under concurrency is enforced in PostgreSQL 16; high-frequency telemetry and fan-out live in Redis 7.

## 1. Component Architecture (Two-VM Live Topology)

On Oracle Cloud Always Free (Topology B, \$0/month), the single codebase runs split across two `VM.Standard.E2.1.Micro` VMs inside one private VCN — see [docs/DEPLOY_ORACLE.md](docs/DEPLOY_ORACLE.md) for setup and the optional single-VM `A1.Flex` layout.

```mermaid
flowchart LR
    Cust["Customer / Eval Test"]
    Rest["Restaurant"]
    Rider["Rider"]
    Pay["Payment Provider"]
    Admin["Ops / Admin"]
    LLM["OpenAI-compatible LLM (optional)"]

    subgraph VM1["VM 1: Edge (docker-compose.edge.yml)"]
        Caddy["caddy:2-alpine (:80/:443, flush_interval -1, keepalive 30s)"]
        API["api (FastAPI + uvicorn --timeout-keep-alive 75, pool 1..15)"]
    end

    subgraph VM2["VM 2: Data & Worker (docker-compose.data.yml)"]
        PG[("postgres:16-alpine (DATA_PRIVATE_IP:5432, scram-sha-256, max_connections=40)")]
        Redis[("redis:7-alpine (DATA_PRIVATE_IP:6379, requirepass, 64mb AOF)")]
        Migrate["migrate (one-shot scripts.migrate + seed)"]
        Worker["worker (async loops, pool 1..15, worker:heartbeat)"]
    end

    Cust -->|"HTTPS /api/orders, /track (SSE), /api/support/ask"| Caddy
    Rest -->|"HTTPS POST /api/orders/:id/status"| Caddy
    Rider -->|"HTTPS /location, /offers, /accept"| Caddy
    Pay -->|"HTTPS POST /api/payments/webhook (HMAC)"| Caddy
    Admin -->|"HTTPS GET /api/admin/delays, /metrics"| Caddy
    Caddy -->|"http://api:8000"| API

    API -->|"Private VCN only (API_PRIVATE_IP/32 -> :5432)"| PG
    API -->|"Private VCN only (API_PRIVATE_IP/32 -> :6379 + auth)"| Redis
    API -->|"Tool calls (8s timeout; empty key = template)"| LLM

    Migrate -->|"Startup DDL & seed"| PG
    Worker -->|"FOR UPDATE SKIP LOCKED dispatch, 1s expiry, batching"| PG
    Worker -->|"GEOSEARCH, online IDs, Lua sweep, heartbeat, drift rebuild"| Redis
```

### Two-VM Isolation & Connection Budget

- **Public surface:** Only VM 1 exposes TCP `80`, TCP `443`, and UDP `443` via Caddy automatic TLS. Ports `5432`, `6379`, and `8000` are closed externally on both VMs.
- **Private VCN boundary:** VM 2 binds PostgreSQL and Redis strictly to `${DATA_PRIVATE_IP}` (never `0.0.0.0`). Both the OCI Security List and VM 2 `iptables` (inserted before `REJECT`) allow TCP `5432` and `6379` only from `${API_PRIVATE_IP}/32`.
- **Authentication:** PostgreSQL enforces `scram-sha-256`; Redis enforces `--requirepass` with `noeviction` and AOF enabled.
- **Connection budget:** `api` (`DB_POOL_MAX_SIZE=15`) + `worker` (`DB_POOL_MAX_SIZE=15`) = `30 <= max_connections=40`, leaving headroom for migrations and read-only ops checks.
- **Cross-process health:** `worker` writes `worker:heartbeat` to Redis (90 s TTL, cleared on shutdown) and `GET /healthz` on VM 1 checks PostgreSQL, Redis, and that heartbeat.

## 2. Dispatch Sequence (Offer, Accept, Expiry)

```mermaid
sequenceDiagram
    participant Rest as Restaurant
    participant API as API Process
    participant PG as PostgreSQL 16
    participant W as Dispatch Worker
    participant R as Redis 7
    participant Rider1 as Nearest Rider
    participant Rider2 as Next Rider

    Rest->>API: POST /api/orders/:id/status {"status":"READY"}
    API->>PG: TX: lock order, set READY, insert order_events & dispatch job
    PG-->>API: COMMIT
    API->>R: PUBLISH order:{id} (status)

    W->>PG: TX: SELECT job FOR UPDATE SKIP LOCKED
    W->>PG: Lock order FOR UPDATE (check READY, unassigned, no live offer)
    W->>R: GEOSEARCH riders:geo + ZMSCORE riders:seen (drop silent > 60s)
    W->>PG: UPDATE riders SET load = load + 1 WHERE id = Rider1 AND load < capacity
    W->>PG: INSERT offers (PENDING, expires_at = now() + 30s), DELETE job
    PG-->>W: COMMIT

    alt Rider1 accepts within 30s
        Rider1->>API: POST /api/riders/:id/offers/:offerId/accept
        API->>PG: TX: lock order, UPDATE offer ACCEPTED (expires_at > now()), UPDATE order rider_id
        PG-->>API: COMMIT (load unchanged; already reserved at offer time)
        API->>R: SADD rider:{id}:orders {order_id}
        API->>R: PUBLISH order:{id} (status)
    else Offer expires after 30s (or Rider1 accepts late)
        Rider1->>API: POST .../accept (late)
        API->>PG: TX: UPDATE offers ... WHERE expires_at > now() -> 0 rows
        API-->>Rider1: 409 OFFER_EXPIRED
        W->>PG: 1s expiry TX: lock order, mark EXPIRED, load = load - 1, INSERT dispatch job
        PG-->>W: COMMIT
        W->>PG: Next dispatch TX offers Rider2
    end
```

## 3. Data Model (ER Diagram)

```mermaid
erDiagram
    USERS ||--o| RESTAURANTS : "owns (1:1)"
    USERS ||--o| RIDERS : "owns (1:1)"
    USERS ||--o{ ORDERS : "places"
    RESTAURANTS ||--o{ ORDERS : "fulfills"
    RIDERS ||--o{ ORDERS : "delivers"
    ORDERS ||--o{ ORDER_EVENTS : "logs"
    ORDERS ||--o{ OFFERS : "receives"
    RIDERS ||--o{ OFFERS : "is offered"
    ORDERS ||--o{ JOBS : "queues"
    ORDERS ||--o{ PAYMENT_EVENTS : "records"

    USERS {
        uuid id PK
        text role "CHECK customer|restaurant|rider|admin"
        text email "UNIQUE(lower(email))"
        text password_hash "Argon2id or !eval-token-only"
    }
    RESTAURANTS {
        uuid id PK
        uuid user_id UK,FK
        text name
        double lat "CHECK -90..90"
        double lng "CHECK -180..180"
        int prep_minutes "CHECK >= 0"
    }
    RIDERS {
        uuid id PK
        uuid user_id UK,FK
        int capacity "CHECK >= 1"
        int load "CHECK 0 <= load <= capacity"
    }
    ORDERS {
        uuid id PK
        uuid customer_id FK
        uuid restaurant_id FK
        uuid rider_id FK "nullable"
        text status "CHECK state enum"
        text payment_status "CHECK PENDING|SUCCEEDED|REFUND_REQUIRED"
        int total "CHECK >= 0"
        double drop_lat "CHECK -90..90"
        double drop_lng "CHECK -180..180"
        jsonb items
        text idempotency_key "UNIQUE(customer_id, idempotency_key)"
        text request_hash
        uuid batch_group_id "nullable (002_batching)"
        jsonb batch_stops "nullable (002_batching)"
        timestamptz created_at
        timestamptz ready_at
        timestamptz promised_at
        timestamptz updated_at
    }
    ORDER_EVENTS {
        bigserial id PK
        uuid order_id FK
        text from_status
        text to_status
        text actor
        timestamptz at
    }
    OFFERS {
        uuid id PK
        uuid order_id FK
        uuid rider_id FK
        text status "CHECK PENDING|ACCEPTED|EXPIRED|CANCELLED"
        timestamptz expires_at
        timestamptz created_at
    }
    JOBS {
        bigserial id PK
        text kind
        uuid order_id FK "UNIQUE(kind, order_id)"
        timestamptz run_at
        int priority
        int attempts
    }
    PAYMENT_EVENTS {
        text event_id PK
        uuid order_id FK
        int amount "CHECK >= 0"
        timestamptz received_at
    }
```

### Key Constraints & Indexes

| Constraint / Index | Table | What It Protects |
|---|---|---|
| `users_email_lower_idx` (`UNIQUE (lower(email))`) | `users` | Prevents duplicate accounts differing only by case. |
| `riders_load_bounds` (`CHECK (load >= 0 AND load <= capacity)`) | `riders` | Hard DB guarantee that no rider ever goes negative or over capacity. |
| `orders_customer_idempotency_unique` (`UNIQUE (customer_id, idempotency_key)`) | `orders` | Prevents duplicate orders under 50+ concurrent retries with the same key. |
| `one_live_offer_per_order` (`UNIQUE (order_id) WHERE status IN ('PENDING','ACCEPTED')`) | `offers` | Physical guarantee of at most one pending offer or assigned rider per order. |
| `offers_rider_status_idx` (`(rider_id, status)`) | `offers` | Fast `GET /api/riders/:id/offers` lookups. |
| `offers_pending_expires_idx` (`(expires_at) WHERE status = 'PENDING'`) | `offers` | Small partial index for the 1 s expiry sweep. |
| `offers_order_rider_idx` (`(order_id, rider_id)`) | `offers` | Fast lookup of riders already offered an order. |
| `jobs_claim_idx` (`(priority DESC, run_at)`) | `jobs` | Fast worker queue claims via `FOR UPDATE SKIP LOCKED`. |
| `jobs_kind_order_unique` (`UNIQUE (kind, order_id)`) | `jobs` | Prevents duplicate dispatch jobs for the same order. |
| `payment_events PRIMARY KEY (event_id)` | `payment_events` | Idempotent webhook processing across retries and concurrent replays. |
| `orders_rider_active_idx` | `orders` | Fast `rider:{id}:orders` drift rebuild and active order queries. |
| `orders_batch_group_idx` | `orders` | Fast lookup of paired orders sharing a batched route. |

### Lock Order Rule

Every transaction acquires locks in one fixed order to eliminate deadlock cycles:

**`job → order → offer → rider`**

Additionally, `run_with_tx_retry` retries up to 3 times on transient `DeadlockDetectedError` or `SerializationError`.

### Derived `riders.load` Invariant

```text
riders.load == COUNT(offers WHERE rider_id = r.id AND status = 'PENDING')
             + COUNT(orders WHERE rider_id = r.id AND status NOT IN ('DELIVERED', 'CANCELLED'))
```

Every mutation that creates/expires/cancels a `PENDING` offer, cancels an accepted order, or marks an order `DELIVERED` updates `riders.load` in the exact same PostgreSQL transaction.

## 4. Trade-offs

| Decision | Choice | Alternative | Cost of Our Choice |
|---|---|---|---|
| Dispatch queue | PostgreSQL `jobs` table (`FOR UPDATE SKIP LOCKED`) | Redis Streams / Celery / RabbitMQ | Extra ~1–2 ms SQL polling load and DB writes, instead of keeping queue state out of Postgres. **Why chosen:** order becoming `READY` and enqueueing `dispatch` happen in one ACID transaction — zero dual-write lost jobs. |
| Concurrency control | PostgreSQL row locks, conditional `UPDATE`, and partial unique indexes | Redis distributed locks (Redlock) | Higher contention on hot rows at extreme scale. **Why chosen:** single source of truth; lock leases never silently expire mid-transaction and crash recovery needs zero reconciliation. |
| Realtime tracking | Server-Sent Events (SSE) | WebSockets | Unidirectional only (clients still use REST for writes) and browser `EventSource` cannot attach custom `Authorization` headers. **Why chosen:** simple HTTP semantics, auto-reconnect friendly, clean proxy compatibility (`X-Accel-Buffering: no`), no stateful socket upgrade layer. |
| Rider geospatial store | Redis GEO (`riders:geo`) + sorted set (`riders:seen`) | PostGIS `geography` index | Rider coordinates are ephemeral in Redis (not historically persisted in SQL). **Why chosen:** high-frequency 5 s pings stay completely off PostgreSQL (`~20 ms` p50 / `~30 ms` p95 server-side under load). |
| Capacity reservation | Reserve `riders.load + 1` when creating the `PENDING` offer | Reserve only on `accept` | Slightly lowers effective concurrency while an unaccepted offer sits for up to 30 s. **Why chosen:** a rider never receives two competing offers beyond capacity and accepting an offer never fails because a slot vanished. |
| Lost pub/sub messages | Periodic 10 s snapshot reload from PostgreSQL + Redis | Kafka / Redis Streams with consumer offsets | Up to 10 s catch-up delay if a single pub/sub packet is dropped. **Why chosen:** zero extra broker infrastructure and SSE clients never hold a database connection open while streaming. |
| Deployment topology | One codebase split across two `VM.Standard.E2.1.Micro` VMs over a private VCN (`docker-compose.edge.yml`: `api` + `caddy` on VM 1; `docker-compose.data.yml`: `postgres`, `redis`, `migrate`, `worker` on VM 2) | Single `E2.1.Micro` all-in-one (or separate microservices) | Cross-VM private-VCN RTT on every DB/Redis call, two hosts to deploy/patch, and `E2.1.Micro` burstable CPU limits (versus `A1.Flex` ARM64). **Why chosen:** stays strictly at \$0/month Always Free while isolating TLS/HTTP traffic from DB/Redis/worker; eliminated single-VM `65–77%` CPU steal timeouts (`300/300` delivered, `0` errors on `9a71c5e`). |
| Surge supply count | Sum `capacity - load` strictly across rider IDs currently online in Redis (`riders:seen` within `RIDER_OFFLINE_SECONDS`), cached `1.0 s` in worker (`SurgeCache`) | `SUM(capacity - load)` over all rows in `riders` | One Redis `ZRANGEBYSCORE` per cache miss/metrics call and up to `1 s` surge staleness during sudden bursts. **Why chosen:** historical/offline eval riders no longer inflate `free_rider_slots` and suppress surge when online supply is exhausted. |
| DB pool backpressure | Fail fast via `DB_POOL_ACQUIRE_TIMEOUT_MS` (default `3000 ms`; `10000 ms` on live VM 1) returning `503 DEPENDENCY_UNAVAILABLE` + `Retry-After: 5` | Wait indefinitely until client HTTP timeout | Brief traffic spikes shed excess requests with `503`. **Why chosen:** keeps `api` responsive and surfaces pool exhaustion cleanly in standard `ErrorResponse` format. |
| Proxy & SSE keep-alive | Caddy `flush_interval -1` and `keepalive 30s` paired with uvicorn `--timeout-keep-alive 75` | Default proxy buffering & matched timeouts | Slightly shorter idle connection reuse from Caddy to uvicorn. **Why chosen:** zero SSE buffering and avoids race-condition `502` errors when uvicorn closes an idle socket first. |

## 5. Time Complexity & Scaling

Let **N** = number of online riders in Redis GEO, **K** = `DISPATCH_CANDIDATE_COUNT` (default `100`), **M** = active orders for one rider (typically 0–2):

- **Location write (`POST /api/riders/:id/location`):**
  - `GEOADD riders:geo` — `O(log N)`
  - `ZADD riders:seen` — `O(log N)`
  - `SMEMBERS rider:{id}:orders` — `O(M)`
  - `PUBLISH order:{id}` per active order — `O(M + S)` where `S` = subscribers on that order channel
  - Zero PostgreSQL queries on the hot path.
- **Nearest-rider search (`GEOSEARCH ... ASC COUNT K`):**
  - `O(N + log M)` worst-case scan of covering geohash cells (in practice bounded by the local radius box) + `O(K)` `ZMSCORE` online freshness filter.
- **Dispatch attempt:**
  - `O(log J)` queue claim via `jobs_claim_idx` + `GEOSEARCH` + `O(K)` candidate reservation (`UPDATE riders ... WHERE load < capacity`, usually succeeds on candidate 1).
- **Scaling beyond one city:**
  - Partition `riders:geo` and `riders:seen` by city zone (e.g., geohash precision-5 cells: `riders:geo:{zone}`), querying only the restaurant's cell and its 8 neighbors.
  - Scale `worker` horizontally (safe because of `FOR UPDATE SKIP LOCKED` and DB constraints) and scale `api` behind a load balancer with `DB_POOL_MAX_SIZE` sized to stay under Postgres `max_connections`.

## 6. Observability & Failure Behaviour

- **Structured JSON logs:** Every line carries `ts`, `level`, `logger`, `msg`, plus correlation fields (`request_id`, `order_id`, `offer_id`, `rider_id`) when present. Fields containing `token`, `password`, `secret`, or `authorization` are stripped automatically.
- **Health & ops endpoints:**
  - `GET /healthz`: probes PostgreSQL (`SELECT 1`), Redis (`PING`), and the worker heartbeat key (`worker:heartbeat`, 90 s TTL written by VM 2 `worker`); returns `503` with `Retry-After: 5` if any check fails.
  - `GET /api/admin/metrics`: queue depth, oldest waiting order age, pending/accepted/expired offer counts, online riders, silent-flagged riders, total riders, online-only `free_rider_slots`, and surge state (verified live in [docs/BONUS_DEMO.md](docs/BONUS_DEMO.md)).
  - `GET /api/admin/delays`: counts and orders grouped by canonical delay reason.
- **Failure behaviour:**
  - **Redis down:** `/healthz` returns `503` (including `"worker": "error"` because the heartbeat cannot be verified); location pings fail cleanly without touching Postgres; rate limiting fails open with a warning log; SSE falls back on reconnect; `worker` logs sweep errors and keeps retrying every 5 s; once Redis returns, `rebuild_rider_order_sets` heals any drifted `rider:{id}:orders` sets within 30 s.
  - **Worker restart or crash:** Zero in-memory timers exist. `worker:heartbeat` clears on shutdown (or expires after 90 s), making `/healthz` return `503` until the worker resumes; all pending dispatch jobs (`jobs`), offer expiries (`offers.expires_at`), and assignments (`orders.rider_id`) live in PostgreSQL, so the restarted worker resumes exactly where it left off.
  - **LLM unconfigured, down, slow (> 8 s), or hallucinating a conflicting status:** `POST /api/support/ask` falls back automatically to the deterministic server-side template (`source: "template"`), preserving the exact DB status line. (Live VMs run with `LLM_API_KEY` empty.)
