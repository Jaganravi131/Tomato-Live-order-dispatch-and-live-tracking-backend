# Architecture

Tomato Live is one deployable (`uvicorn app.main:app`) containing the FastAPI HTTP API, the SSE gateway, and an in-process async worker. PostgreSQL is the source of truth; Redis is the speed layer.

## Overview diagram

```text
                         ┌──────────────────────────────────────────────┐
  customers/riders/      │  ONE DEPLOYABLE (Render: uvicorn app.main)   │
  restaurants/eval ──────┤                                              │
  tests                  │  ┌────────────┐   ┌───────────────────────┐  │
                         │  │ FastAPI    │   │ Async worker loop     │  │
                         │  │ HTTP API   │   │ (asyncio task)        │  │
                         │  │ /docs      │   │ • dispatch jobs       │  │
                         │  │ /health    │   │ • offer timeouts      │  │
                         │  │ SSE gateway│   │ • offline sweeper     │  │
                         │  └─────┬──────┘   │ • write-behind flush  │  │
                         │        │          │ • delay classifier    │  │
                         └────────┼──────────┴──────────┬─────────────┘  │
                                  │                     │
                    ┌─────────────▼──────────┐  ┌───────▼──────────────┐
                    │  PostgreSQL (Neon)     │  │  Redis (Upstash)     │
                    │  truth: orders,        │  │  speed: GEO index,   │
                    │  users, assignments,   │  │  last-seen, TTLs,    │
                    │  offers, jobs,         │  │  pub/sub fan-out     │
                    │  payments, events      │  │                      │
                    └────────────────────────┘  └──────────────────────┘
                                  ▲
                                  │ signed webhook
                       ┌──────────┴──────────┐
                       │ Mock payment provider│  (tests sign with
                       │ POST /api/payments/  │   whsec_aiopen_r2_test)
                       │ webhook              │
                       └──────────────────────┘
```

**Module boundaries:** `app/main.py` (app factory/lifespan) · `app/core/` (config, security, errors, deps) · `app/api/` (thin routers) · `app/schemas/` (pydantic/OpenAPI) · `app/models/` (SQLAlchemy tables) · `app/services/` (state machine, dispatch, tracking/ETA, locations, payments, support, delay classification) · `app/db.py`, `app/redis.py` (connections) · `scripts/simulate.py` (G2 black-box simulator).

## Data model

### PostgreSQL tables

```sql
users            id UUID PK, email UNIQUE, password_hash, role ENUM(customer|restaurant|rider|admin),
                 name, created_at
restaurants      id UUID PK, user_id FK, name, lat, lng, prep_minutes INT DEFAULT 10
riders           id UUID PK, user_id FK, capacity INT NOT NULL DEFAULT 2,
                 active_load INT NOT NULL DEFAULT 0,
                 status ENUM(offline|online) DEFAULT offline,
                 last_seen_at TIMESTAMPTZ, last_lat DOUBLE, last_lng DOUBLE,
                 ewma_speed_kmh NUMERIC DEFAULT 20
orders           id UUID PK, customer_id FK, restaurant_id FK,
                 delivery_lat, delivery_lng,
                 status ENUM(PLACED|ACCEPTED|READY|PICKED_UP|DELIVERED|CANCELLED),
                 total INT NOT NULL, payment_status ENUM(pending|succeeded|failed),
                 assigned_rider_id UUID NULL FK, idempotency_key TEXT NOT NULL,
                 cancel_reason TEXT NULL, delay_reason TEXT NULL,
                 created_at, updated_at,
                 UNIQUE (customer_id, idempotency_key)
assignments      id UUID PK, order_id FK, rider_id FK,
                 status ENUM(active|completed|released) DEFAULT active,
                 accepted_at, UNIQUE(order_id) WHERE status='active'
offers           id UUID PK, order_id FK, rider_id FK,
                 status ENUM(pending|accepted|expired|declined) DEFAULT pending,
                 expires_at TIMESTAMPTZ NOT NULL, created_at, accepted_at,
                 UNIQUE(order_id) WHERE status='pending'
order_events     id BIGSERIAL PK, order_id FK, from_status, to_status,
                 actor_role, actor_id, at, meta JSONB
payments         id UUID PK, order_id FK NULL, provider_event_id TEXT UNIQUE,
                 amount INT, status, raw JSONB, received_at
jobs             id BIGSERIAL PK, type TEXT, payload JSONB, run_at TIMESTAMPTZ,
                 status ENUM(pending|done|failed), attempts INT DEFAULT 0,
                 locked_at, locked_by, last_error
```

Indexes: `orders(status)`, `orders(assigned_rider_id)`, `offers(rider_id, status)`, `jobs(status, run_at)`, `order_events(order_id, at)`. The two partial unique indexes (`uq_assignment_active_order`, `uq_offer_pending_order`) are modelled for both PostgreSQL and SQLite test runs.

### Redis keyspace

| Key | Type | Purpose |
|---|---|---|
| `riders:geo` | GEO | `GEOADD lng lat rider_id` on every ping |
| `rider:{id}:lastseen` | ZSET (member=id, score=unix ts) | freshness filter at query time |
| `rider:{id}:alive` | STRING, TTL 60s | O(1) liveness check, refreshed each ping |
| `rider:{id}:pos` | HASH {lat,lng,speed,heading,ts} | latest fix for ETA computation |
| `rider:{id}:load` | INT | fast-path capacity mirror only; DB counter is authoritative |
| `order:{id}:chan` | PUB/SUB channel | fan-out of tracking events to SSE connections |

## State machine

Every status change goes through `transition()` in `app/services/state_machine.py`; nothing else writes `orders.status`. Every transition appends an `order_events` row.

```text
                 payment.succeeded (webhook)
   ┌─────────┐  restaurant marks        ┌──────────┐  restaurant marks  ┌───────┐
   │ PLACED  │─────────────────────────►│ ACCEPTED │──────────────────►│ READY │
   └────┬────┘   ACCEPTED (§9.6 gate)   └────┬─────┘                    └──┬────┘
        │                                    │                             │
        │ customer/restaurant/admin          │ customer/restaurant/admin   │ dispatch job
        │ (until PICKED_UP)                  │ (until PICKED_UP)           │ enqueued (same tx)
        ▼                                    ▼                             ▼
   ┌──────────┐                        ┌──────────┐                 ┌────────────────┐
   │CANCELLED │◄───────────────────────│CANCELLED │                 │ READY → offers │
   └──────────┘   (release rider if     └──────────┘                 │ → assignment  │
                    assigned)                                        └──────┬─────────┘
                                                                           │ rider marks PICKED_UP
                                                                           ▼
                                                                     ┌────────────┐
                                                                     │ PICKED_UP  │
                                                                     └─────┬──────┘
                                                                           │ rider marks DELIVERED
                                                                           ▼
                                                                     ┌────────────┐
                                                                     │ DELIVERED  │  → classify delay job
                                                                     └────────────┘
```

| From → To | Actor | Gate |
|---|---|---|
| *(new)* → PLACED | customer | valid `Idempotency-Key`; `total > 0`; restaurant exists |
| PLACED → ACCEPTED | restaurant / admin | `payment_status = succeeded` else 409 `PAYMENT_REQUIRED` |
| ACCEPTED → READY | restaurant / admin | enqueue dispatch job in same transaction |
| READY → PICKED_UP | assigned rider / restaurant / admin | `assigned_rider_id IS NOT NULL` else 409 `ORDER_NOT_READY` |
| PICKED_UP → DELIVERED | assigned rider / admin | assignment completed, capacity decremented, classify job enqueued |
| PLACED/ACCEPTED/READY → CANCELLED | customer / restaurant / admin | reason required from customer; cancellation allowed until pickup; release rider + kill offers/jobs in same tx |
| PICKED_UP/DELIVERED → * | — | never (409 `ILLEGAL_TRANSITION`) |

## Trade-offs (D1–D13)

| # | Decision | Choice | Alternative considered | Why / trade-off | Upgrade path |
|---|---|---|---|---|---|
| D1 | Stack | Python 3.12 + FastAPI + Uvicorn | Flask/Django, Node | OpenAPI at `/docs` is a contract default; async-native for SSE + worker; small codebase to defend | — |
| D2 | Source of truth | PostgreSQL | Redis-only / in-memory | Durable truth for orders, assignments, payments, jobs; Redis is speed layer only | — |
| D3 | Speed layer | Redis GEO + pub/sub | Postgres-only geo | High-frequency pings need O(log N) writes; Postgres gets batched latest-fix write-behind | Managed Redis scaling |
| D4 | Queue | Postgres job table + `FOR UPDATE SKIP LOCKED` + `LISTEN/NOTIFY` | Kafka / RabbitMQ / Redis queue | Enqueue in same transaction as READY transition → no dual-write/lost-job window; durable across restarts; one less service. Kafka wins above ~1k jobs/s, multiple consumer groups, or replay/retention needs; we run ~0.6 jobs/s | Move to Kafka/RabbitMQ for >k jobs/s or multi-consumer fan-out; handlers are idempotent |
| D5 | Tracking channel | SSE over plain HTTP | WebSocket | Traffic is server→client only; auto-reconnect, works through proxies/free-tier hosts, trivial curl testing. WS would add bidirectional complexity and upgrade handling we do not need | WebSocket for bidirectional chat/control if ever required |
| D6 | Auth | JWT HS256, bcrypt passwords | Opaque sessions / OAuth | Stateless RBAC via `role` claim; eval tokens carry actor claims; bcrypt for storage | Token denylist/refresh tokens in bonus backlog |
| D7 | Double-assignment prevention | Conditional UPDATEs in one tx + partial unique indexes | App-level locks/read-then-write | DB rowcount is the referee; partial unique indexes backstop even code bugs; fixed order-then-rider lock order prevents deadlocks | — |
| D8 | Offer timeout | `expires_at` + durable timeout job at +30s | In-memory `asyncio.sleep` timer | Survives restarts, works with multiple instances, no unbounded timers in memory; conditional UPDATE resolves accept-vs-timeout race so exactly one side effect wins | — |
| D9 | Webhook crypto | stdlib `hmac` + `compare_digest`, ±300s window, unique provider event id | Third-party payment SDK | Raw-body HMAC verified before parsing; constant-time compare; replay/forgery/duplicate protections without adding dependency | Swap in real provider signing with same verifier |
| D10 | AI provider | Groq `llama-3.3-70b-versatile`, temp 0.2, tool loop max 5 + deterministic fallback | OpenAI / local Ollama | Grounding enforced by our tool loop; 128k context prevents tool-result truncation; fallback keeps M7 working if Groq is down; provider swappable | Any OpenAI-compatible tool-calling provider |
| D11 | Hosting | Render web + Neon Postgres + Upstash Redis | Single VPS / serverless functions | Free tier, managed backups/TLS, one deployable; external `/health` cron defeats free-tier sleep | Paid Render/Neon/Upstash plans for production |
| D12 | Money | Integer minor units (paise) | Floats/Decimal | No floating-point rounding errors; DB stores `INT` totals | — |
| D13 | Time | UTC everywhere in DB/API | Local time / IST | Avoids timezone drift; IST only for human docs, webhook freshness uses unix seconds | — |

### Additional implementation trade-offs

- **Haversine × road factor vs routing API:** ETA uses `haversine(rider, target) × 1.3` with EWMA speed clamped to 8–40 km/h and a coarse `prep_remaining`. It is free, deterministic, and needs no external API key; the error margin is acceptable for live ETA and documented rather than hidden. A routing API would improve accuracy but adds cost, latency, and a failure mode on the hot path.
- **Atomic counter vs `COUNT(*)` on every accept:** Accept uses `UPDATE riders SET active_load = active_load + 1 WHERE id = :id AND active_load < capacity` in the same transaction (O(1), rowcount decides under concurrency). `reconcile_rider_loads()` periodically heals drift to `COUNT(active assignments)`, and tests assert `active_load == COUNT(*)` after every race scenario. Counting on every accept would serialize more work on the hot path and make capacity checking harder to collapse into one conditional statement.
- **SSE auth with `?token=`:** Browser `EventSource` cannot set headers, so the same JWT is accepted via header or query parameter with identical validation. Trade-off: query strings can appear in server logs; mitigated by short token TTL and a bonus-bucket upgrade path for short-lived stream tickets.
- **SQLite test engine vs PostgreSQL CI:** Unit tests run fast on SQLite; concurrency/race tests use a file-backed SQLite database with one connection per session so conditional updates and partial unique indexes behave like the real DB. CI additionally runs Alembic migrations on a `postgres:16` service.
- **Location endpoint degrades to Postgres when Redis is unavailable:** `POST /api/riders/{id}/location` writes the atomic Lua ping to Redis when healthy. On Redis connection/timeout/response errors it writes `last_lat`, `last_lng`, `last_seen_at`, EWMA speed, and `status='online'` directly to Postgres in one update and still returns 200. SSE tracking switches to 3s Postgres polling if pub/sub is unavailable, keeping the same event shapes; dispatch uses the Postgres `riders.last_*` fallback. Warnings are throttled to one line per 60s to keep logs quiet during quota exhaustion.
- **C5 — accept-time conditional update is the capacity referee:** Offer-time capacity filters are advisory; under races, correctness comes from the conditional `UPDATE riders SET active_load = active_load + 1 WHERE id = :id AND active_load < capacity` inside `accept_offer`.
- **C9 — write-behind dirty marker lag:** A rider ping adds the rider to `rider:dirty`; the periodic write-behind flush can lag one ping before Postgres `riders.last_*` reflects the latest position.

## Database migrations

Every schema change after the baseline revision is mandatory in a new Alembic revision. Do not rely on `create_all()` to alter existing tables.

- Production deploy start: `alembic upgrade head && uvicorn app.main:app --host 0.0.0.0 --port $PORT`
- Migrations reuse the app engine factory in `app/db.py` and read `DATABASE_URL`.
- The baseline handles existing tables with check-first column/table additions and the follow-up revisions repair enum columns and add dispatch/tracking schema.
- Fresh databases should run `alembic upgrade head` before application startup.
- Local/CI PostgreSQL URLs with no `sslmode` default to asyncpg `"prefer"`, so plaintext CI Postgres and TLS-enabled Neon both work.
