# SPEC — Tomato Live: Order Dispatch & Live Tracking Backend

> **Status:** v0.4 — LOCKED for implementation (Round 2, AccioJob India AI Open)
> **Changelog:** v0.3 = five gap fixes (active_load column · single payment insert · pending+lock job model · ping-driven online · SLA wording) · v0.4 = race-test wording aligned with one-pending-offer invariant · READY→offer latency recorded as measured target · header sync
> **Role of this doc:** single source of truth before any code. Every module, endpoint, and edge case below must be traceable to a requirement (M1–M7, G1–G2, Bonus) or to a senior-design decision (D-#).
> **Hard deadline (internal):** 26 Dec 2026, 11:59 PM IST · **Live link must stay up until 31 Jan 2027.**

---

## 0. Success criteria (mapped to the evaluation checklist)

| Area | Pts | Spec section | Build slice |
|---|---|---|---|
| API design & auth | 10 | §4, §5, §9, §11 | S1 |
| State machine & idempotency | 15 | §6 | S2 |
| Location store | 10 | §7 | S3 |
| Dispatch under concurrency | 20 | §8 | S4 |
| Realtime tracking & ETA | 15 | §10 | S5 |
| Payment webhook | 10 | §9.6 | S2 |
| AI support | 10 | §12 | S6 |
| Engineering (tests/deploy/docs) | 10 | §13, §14 | S7 |
| Bonus (any, working live) | +30 | §15 | S8 (only after S1–S7 green) |

**Non-negotiable gates:** their automated tests hit the *live link*; step-wise marking means each slice must be independently working before the next starts.

---

## 1. Frozen decisions (ADR log)

| # | Decision | Choice | Rationale (walkthrough-ready) |
|---|---|---|---|
| D1 | Stack | **Python 3.12 + FastAPI + Uvicorn** | Contract requires OpenAPI at `/docs` — FastAPI default; async-native for SSE + worker; fewest lines to defend in 20-min walkthrough |
| D2 | Source of truth | **PostgreSQL** (orders, users, assignments, payments, jobs, events) | Durable truth; Redis is speed-layer only (M3/M4) |
| D3 | Speed layer | **Redis** (GEO index, freshness, pub/sub, ETA fan-out) | High-frequency pings + nearest-rider queries per M3 |
| D4 | Queue | **Postgres job table + `FOR UPDATE SKIP LOCKED`**, worker woken by **`LISTEN/NOTIFY`** (100ms poll fallback), in-process async worker | Postgres-backed queues ARE production practice (Graphile Worker, Oban, pgmq run this at scale). Here: enqueue happens **in the same transaction** as the READY transition → zero dual-write/lost-job window; durable across restarts; zero extra infra on free tier. Kafka/RabbitMQ = right tool when >1k jobs/s, multiple consumer types, or replay/retention needs — we have none at 50k orders/day (~0.6 jobs/s). Upgrade path documented in ARCHITECTURE.md |
| D5 | Tracking channel | **SSE** (`GET /api/orders/:id/track`) | Data flows server→client only; SSE stays on plain HTTP, auto-reconnect, no upgrade/proxy issues on free-tier hosts. WS documented as considered-and-rejected in README |
| D6 | Auth | **JWT HS256**, claims `{sub, role, name}`, TTL 24h (configurable; eval tokens 48h), passwords hashed **bcrypt** | Contract mandates JWT; roles = RBAC via claim check per endpoint |
| D7 | Double-assignment prevention | **Conditional UPDATE claim + row locks in one transaction + partial UNIQUE backstop** | See §8.3 — check and act collapsed into atomic DB operations; DB referees |
| D8 | Offer timeout | **`expires_at` on offer row + timeout *job* at +30s** (no in-memory timers) | Durable, survives restarts, works with any instance count; races resolved by conditional UPDATEs (§8.4) |
| D9 | Webhook crypto | **stdlib `hmac` + `compare_digest`**, window ±300s, provider event `id` unique | Forged → bad sig; replayed → stale `t`; double-delivery → idempotent no-op |
| D10 | AI provider | **Groq API** — model **`llama-3.3-70b-versatile`** (top-tier, **128k context window**), temperature 0.2, native tool calling; **deterministic fallback** (template answers from real DB data) if API unreachable | The grounding requirement ("never invent a status") is enforced by **our tool-loop architecture, not the vendor** — provider is swappable. 128k context ⇒ tool results never truncated. Ollama ruled out (no machine on Render). Fallback guarantees M7 passes even if Groq hiccups during their test |
| D11 | Hosting | **Render (web service) + Neon (Postgres) + Upstash (Redis), all free tier** + external keep-alive ping every 10 min to `/health` | Always-on requirement until 31 Jan; free-tier sleep defeated by keep-alive |
| D12 | Money | **integer minor units** (paise), never floats | No floating-point money |
| D13 | Time | **UTC everywhere in DB/API; IST only in docs** | No timezone bugs |

**Deferred to slice S8 (bonus bucket):** token denylist/revocation, rate limiting, batching, surge, rider-silent-after-assignment re-dispatch.

---

## 2. Architecture (one deployable)

```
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
                       │ Mock payment provider│  (their tests sign with
                       │ POST /api/payments/  │   whsec_aiopen_r2_test)
                       │ webhook              │
                       └─────────────────────┘
```

**Modules (import boundaries — one concern each):**

```
app/
├── main.py            # app factory, lifespan (starts worker loops), router mount
├── core/
│   ├── config.py      # env settings (pydantic-settings)
│   ├── security.py    # bcrypt hash/verify, JWT encode/decode, role dependency
│   ├── errors.py      # single error envelope + exception handlers
│   └── deps.py        # auth deps: get_current_user, require_role(...)
├── api/               # thin routers: validate → call service → return
│   ├── auth.py  orders.py  riders.py  offers.py  payments.py
│   ├── support.py  eval.py  track.py  health.py
├── schemas/           # pydantic request/response models (= OpenAPI)
├── models/            # SQLAlchemy tables
├── services/          # business logic (unit-testable, no HTTP)
│   ├── state_machine.py  dispatch.py  tracking.py  eta.py
│   ├── payments.py       support.py   idempotency.py
├── worker/
│   ├── runner.py      # claims jobs (SKIP LOCKED), dispatches by type
│   └── jobs.py        # dispatch_job, offer_timeout, sweeper, write_behind, classify
├── db.py  redis.py    # connections
scripts/
└── simulate.py        # G2: 200 orders, 100 moving riders (black-box, via API)
tests/
├── test_auth.py  test_state_machine.py  test_idempotency.py
├── test_webhook.py  test_dispatch_race.py   # G1
├── test_tracking.py  test_support.py  test_eval_hooks_contract.py
└── conftest.py        # fixtures: test DB, seeded actors, signed-webhook helper
```

---

## 3. Data model

### 3.1 PostgreSQL

```sql
users            id UUID PK, email UNIQUE, password_hash, role ENUM(customer|restaurant|rider|admin),
                 name, created_at
restaurants      id UUID PK, user_id FK, name, lat, lng, prep_minutes INT DEFAULT 10
riders           id UUID PK, user_id FK, capacity INT NOT NULL DEFAULT 2,
                 active_load INT NOT NULL DEFAULT 0,        -- ★ capacity counter (§8.3c/§8.7)
                 status ENUM(offline|online) DEFAULT offline,  -- mirror: write-behind→online, sweeper→offline
                 last_seen_at TIMESTAMPTZ,
                 last_lat DOUBLE, last_lng DOUBLE,          -- write-behind latest fix
                 ewma_speed_kmh NUMERIC DEFAULT 20
orders           id UUID PK, customer_id FK, restaurant_id FK,
                 delivery_lat, delivery_lng,
                 status ENUM(PLACED|ACCEPTED|READY|PICKED_UP|DELIVERED|CANCELLED),
                 total INT NOT NULL,                        -- minor units (D12)
                 payment_status ENUM(pending|succeeded|failed) DEFAULT pending,
                 assigned_rider_id UUID NULL FK,
                 idempotency_key TEXT NOT NULL,
                 cancel_reason TEXT NULL, delay_reason TEXT NULL,
                 created_at, updated_at
                 UNIQUE (customer_id, idempotency_key)       -- idempotent creation
assignments      id UUID PK, order_id FK, rider_id FK,
                 status ENUM(active|completed|released) DEFAULT active,
                 accepted_at, UNIQUE(order_id) WHERE status='active'   -- ★ backstop
offers           id UUID PK, order_id FK, rider_id FK,
                 status ENUM(pending|accepted|expired|declined) DEFAULT pending,
                 expires_at TIMESTAMPTZ NOT NULL, created_at
                 UNIQUE(order_id) WHERE status='pending'     -- ★ one live offer per order
order_events     id BIGSERIAL PK, order_id FK, from_status, to_status,
                 actor_role, actor_id, at, meta JSONB        -- timeline for AI + audit
payments         id UUID PK, order_id FK NULL, provider_event_id TEXT UNIQUE,
                 amount INT, status, raw JSONB, received_at
jobs             id BIGSERIAL PK, type TEXT, payload JSONB,
                 run_at TIMESTAMPTZ, status ENUM(pending|done|failed),
                 -- in-flight marker = status 'pending' AND locked_at fresh — there is NO 'locked' status value
                 attempts INT DEFAULT 0, locked_at, locked_by, last_error
delay_classifications order_id PK FK, reason TEXT, basis JSONB, created_at
```

**Indexes:** `orders(status)` · `orders(assigned_rider_id)` · `offers(rider_id, status)` · `jobs(status, run_at)` · `order_events(order_id, at)`.

### 3.2 Redis keyspace

| Key | Type | Purpose |
|---|---|---|
| `riders:geo` | GEO | `GEOADD lng lat rider_id` on every ping |
| `rider:{id}:lastseen` | ZSET (member=id, score=unix ts) | freshness filter at query time |
| `rider:{id}:alive` | STRING, TTL 60s | O(1) liveness check, refreshed each ping |
| `rider:{id}:pos` | HASH {lat,lng,speed,heading,ts} | latest fix for ETA computation |
| `rider:{id}:load` | INT | approximate active-assignment count (fast-path filter only; authoritative check is in DB tx, §8.3) |
| `order:{id}:chan` | PUB/SUB channel | fan-out of tracking events to SSE connections |
| `dispatch:attempt:{order_id}` | — | (not needed — attempt cursor lives in job payload) |

---

## 4. Auth & roles (M1)

- `POST /api/auth/register` — `{email, password, name, role}`; role ∈ customer|restaurant|rider; **rider requires `capacity` ≥ 1**; restaurant creates its profile with `lat/lng`. Admin seeded from env (`ADMIN_EMAIL`/`ADMIN_PASSWORD`), never via API.
- `POST /api/auth/login` → `{access_token, token_type:"bearer", role, id}`.
- JWT claims: `sub` (user id), `role`, `name`, `iat`, `exp`. Eval tokens: same shape, `exp` +48h, actor id in `sub` **plus** `actor` claim (`rider|restaurant|customer`) because eval riders/users are separate rows (rider id ≠ user id — token carries both: `sub`=user id, `rid`/`rest_id`/`cust_id` as applicable).
- **RBAC matrix (per endpoint):**

| Endpoint | customer | restaurant | rider | admin |
|---|---|---|---|---|
| POST /api/orders | ✅ (own) | ❌ | ❌ | ✅ |
| POST /api/orders/:id/status | cancel own order **until PICKED_UP** | transitions of own restaurant's order | PICKED_UP/DELIVERED on assigned order | ✅ all |
| POST /api/riders/:id/location | ❌ | ❌ | ✅ **only own id** | ✅ |
| POST /api/riders/:id/offers/:offerId/accept | ❌ | ❌ | ✅ own id | ❌ |
| GET /api/orders/:id | ✅ own | ✅ own restaurant's | ✅ assigned | ✅ |
| GET /api/orders/:id/track | ✅ own | ✅ own restaurant's | ✅ assigned | ✅ |
| POST /api/support/ask | ✅ (tools scoped to own orders) | ✅ own | ✅ own assigned | ✅ any |
| POST /api/payments/webhook | — HMAC only, no JWT | | | |
| POST /api/eval/actors | env flag only (`EVAL_ENABLED=true`) → else 404 | | | |

- **Validation:** pydantic strict models; lat ∈ [-90,90], lng ∈ [-180,180]; `total` int > 0; email format; password ≥ 8 chars. Unknown fields → rejected (422).
- **SSE auth (standard safe way):** browsers' `EventSource` **cannot set Authorization headers** — this is a platform limitation, not a design flaw. Accepted solution (used by Stripe/Twilio-style push streams): the same JWT is accepted via **`Authorization` header (preferred, for curl/tests)** *or* **`?token=<jwt>` query param (for EventSource)** — both paths run **identical validation** (signature, expiry, role, order ownership). Trade-off documented: query tokens can appear in server logs → acceptable with 24h TTL at our risk profile; hardened variant (5-min purpose-scoped stream tickets) sits in the bonus bucket.

### 4.1 One consistent error format (every non-2xx, every endpoint)

```json
{ "error": { "code": "ILLEGAL_TRANSITION", "message": "human-readable", "details": [ {"field":"status","issue":"..."} ] } }
```

| HTTP | codes |
|---|---|
| 400 | `VALIDATION_ERROR`, `MISSING_IDEMPOTENCY_KEY`, `PAYMENT_SIGNATURE_INVALID`, `PAYMENT_STALE_TIMESTAMP` |
| 401 | `UNAUTHORIZED`, `TOKEN_EXPIRED` |
| 403 | `FORBIDDEN`, `RIDER_TOKEN_MISMATCH` |
| 404 | `NOT_FOUND`, `EVAL_DISABLED` |
| 409 | `ILLEGAL_TRANSITION`, `IDEMPOTENCY_CONFLICT`, `PAYMENT_REQUIRED`, `OFFER_EXPIRED`, `OFFER_NOT_PENDING`, `ORDER_ALREADY_ASSIGNED`, `CAPACITY_EXCEEDED`, `ORDER_NOT_READY` |
| 422 | pydantic `VALIDATION_ERROR` (same envelope) |
| 429 | `RATE_LIMITED` (bonus only) |
| 503 | `DEPENDENCY_UNAVAILABLE` (Redis down degradation, §16) |

---

## 5. Required contract — exact endpoints

> Contract paths/headers/shapes below are **frozen exactly as the brief demands**. Response *extras* are allowed; required keys are marked ★.

| # | Endpoint | Auth | Success |
|---|---|---|---|
| 1 | `POST /api/orders` **header `Idempotency-Key` required** | customer | **201** order JSON (★`id`,`status`,`total`, + restaurant_id, payment_status, created_at) |
| 2 | `POST /api/orders/:id/status` body `{status, reason?}` | per §4 matrix | **200** updated order JSON |
| 3 | `POST /api/riders/:id/location` body `{lat,lng,speed_kmh?,heading?}` | rider (own id) | **200** `{ok:true, last_seen_at}` |
| 4 | `POST /api/riders/:id/offers/:offerId/accept` | rider (own id) | **200** `{ok:true, order_id, rider_id}` |
| 5 | `GET /api/orders/:id` | owner/assigned/admin | **200** order JSON (+ `rider` obj when assigned, `eta_seconds` when trackable, `delay_reason` if set) |
| 6 | `GET /api/orders/:id/track` **SSE** (`?token=` or header) | owner/assigned/admin | `text/event-stream`, see §10 |
| 7 | `POST /api/payments/webhook` + `X-Signature: t=…,v1=…` | HMAC (D9) | **200** `{received:true}` |
| 8 | `POST /api/support/ask` body `{question, order_id?}` | any authenticated | **200** `{answer, tools_used:[…], delay_reason?}` |
| 9 | `POST /api/eval/actors` body `{riders,restaurants,customers,near:{lat,lng},rider_capacity}` | `EVAL_ENABLED=true` else 404 | **200** ★exact: `{riders:[{id,token,capacity}], restaurants:[{id,token}], customers:[{id,token}]}` — no extra keys inside items |
| 10 | `GET /api/riders/:id/offers` | rider own / eval | **200** ★exact: `{offers:[{offer_id,order_id}]}` — **pending offers only** |
| 11 | `GET /docs` (Swagger UI) · `GET /health` · `GET /api/openapi.json` | public | — |

**Supporting (not in contract, needed for M1/tests/README):** `POST /api/auth/register`, `POST /api/auth/login`.

**Idempotency semantics (M2):**
- Same `(customer, key)` + same payload → return original order, **200**, header `Idempotent-Replayed: true` (no second row).
- Same key + *different* payload → **409 `IDEMPOTENCY_CONFLICT`**.
- Missing header → **400 `MISSING_IDEMPOTENCY_KEY`**.
- Mechanism: `UNIQUE(customer_id, idempotency_key)` + insert-catch-conflict-then-select (race-proof).

---

## 6. Order state machine (M2)

```
                 payment.succeeded (webhook)
   ┌─────────┐  restaurant marks        ┌──────────┐  restaurant marks  ┌───────┐
   │ PLACED  │─────────────────────────►│ ACCEPTED │──────────────────►│ READY │
   └────┬────┘   ACCEPTED (§9.6 gate)   └────┬─────┘                    └──┬────┘
        │                                    │                             │
        │ customer/restaurant/admin          │ customer/restaurant/admin   │ dispatch job
        │ (Zomato-standard: until PICKED_UP) │ (until PICKED_UP)           │ enqueued (same tx)
        ▼                                    ▼                             ▼
   ┌──────────┐                        ┌──────────┐                 ┌────────────────┐
   │CANCELLED │◄───────────────────────│CANCELLED │                 │ READY → offers │
   └──────────┘   (release rider if    └──────────┘                 │ → assignment  │
                    assigned, §8.6)                                 └──────┬─────────┘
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

**Transition table (authoritative — anything not listed is illegal → 409 `ILLEGAL_TRANSITION`):**

| From → To | Actor | Additional gate |
|---|---|---|
| *(new)* → PLACED | customer (POST /api/orders) | valid Idempotency-Key; total > 0; restaurant exists |
| PLACED → ACCEPTED | restaurant (of that restaurant) / admin | **`payment_status = succeeded`** else 409 `PAYMENT_REQUIRED` |
| ACCEPTED → READY | restaurant / admin | **enqueue dispatch job in same tx** |
| READY → PICKED_UP | rider (assigned) / restaurant / admin | `assigned_rider_id IS NOT NULL` else 409 `ORDER_NOT_READY` |
| PICKED_UP → DELIVERED | rider (assigned) / admin | assignment → `completed`, load decrement, delay classification job enqueued |
| PLACED → CANCELLED | customer (own) / restaurant / admin | `reason` required from customer |
| ACCEPTED → CANCELLED | customer / restaurant / admin | `reason` required |
| READY → CANCELLED | customer / restaurant / admin (**Zomato-standard: cancellable until pickup**) | if assigned → release rider + kill offers/jobs in same tx (§8.6) |
| PICKED_UP, DELIVERED → * | — | **never** (409) |

**Cancellation policy (Zomato/Swiggy-standard):** the customer may cancel from **PLACED, ACCEPTED, or READY — i.e., any time before the rider picks up**. After `PICKED_UP`, in-app cancellation is refused (409 `ILLEGAL_TRANSITION`, message: contact support) — matching real food-delivery behavior. Refund flows are out of scope (mock payments); a `refund_pending` note on the payment row is documentation only.

**Implementation:** single function `transition(order, to_status, actor, session)` — validates against table inside the tx, appends `order_events` row, enqueues side-effect jobs (dispatch/classify) **in the same transaction**. Service-layer + API-layer both call it (never raw status UPDATEs elsewhere).

**Every transition writes an `order_events` row** → feeds tracking timeline, AI tools, delay classification, and your walkthrough demo.

---

## 7. Rider locations (M3)

**Ingest path (`POST /api/riders/:id/location`):**
1. Auth: rider token, `sub`-actor id must equal `:id` → else 403 `RIDER_TOKEN_MISMATCH`. Validate lat/lng.
2. **One atomic Redis call** (Lua script): `GEOADD riders:geo lng lat id` + `ZADD rider:{id}:lastseen now id` + `HSET rider:{id}:pos …` + `SET rider:{id}:alive 1 EX 60` + `INCR` ping counter. All O(log N).
3. Respond **200** immediately. *No* synchronous Postgres write on the hot path.
4. **Write-behind (worker, every 5s):** flush latest fix of “dirty” riders into `riders.last_lat/last_lng/last_seen_at/ewma_speed_kmh` in **one batched `UPDATE … FROM unnest(...)`**. Postgres sees latest-point-only, ~20 rows/s at test scale — never 100 pings/s.

**Online definition (frozen):** a rider is *online* ⇔ pinged within 60s — Redis (`alive` + `lastseen` + membership in GEO) is the liveness **authority** used by dispatch. DB `riders.status` is only a mirror: write-behind sets `online` for freshly-pinged riders, the sweeper sets `offline` for stale ones. The hot-path ping never touches Postgres synchronously.

**Nearest-rider query (dispatch):**
```
GEOSEARCH riders:geo FROMLONLAT <restaurant lng lat> BYRADIUS <r> km ASC COUNT 60
  → filter: alive key exists AND lastseen ≤ 60s AND rider.status=online AND load < capacity
  → expanding rings: 3 km → 6 km → 10 km (D: DISPATCH_RADII = [3,6,10])
```

**Offline (60s) — three-layer guarantee:**
1. **Query-time filter** — stale `lastseen` (>60s) excluded on every dispatch *immediately*, even before any job runs.
2. **TTL key** — `rider:{id}:alive` expires 60s after last ping (O(1) check, dies with the rider, no cleanup needed to *stop offers*).
3. **Sweeper job (every 5s)** — riders with `last_seen_at > 60s` → `riders.status='offline'` in DB, `ZREM` from geo, expire pending offers **of offline riders** (their offers go back to dispatch, §8.5).

**Walkthrough Q3 answer:** *“Writes are O(log N) Redis ops batched atomically in one Lua call; Postgres receives batched latest-fix-only updates every 5s; nearest-rider is a geo-indexed radius search with freshness filtered at query time — so hot-path writes never touch disk and stale riders can’t receive offers.”*

---

## 8. Dispatch (M4) — the 20-pointer

### 8.1 Trigger & job
- `ACCEPTED → READY` tx enqueues job `{type:"dispatch", order_id, radius_idx:0, exclude:[]}` with `run_at = now()` — **same transaction** (D4): job exists iff READY committed; no dual-write window.
- **SLA interpretation (frozen):** *"assigned within seconds"* means the **offer is dispatched within ~1–2s of READY commit** (LISTEN/NOTIFY wake → geo query → offer row). The **30s window is the rider's accept time per candidate** (M4) — total time-to-assignment = until the first rider accepts (≤30s × candidates tried). Their 2-minute / 300-order simulator is built around exactly this semantic.
- **Latency is a measured target, not a hard guarantee** (free-tier hosting variance): log `ready_at` (from `order_events`) → `offer_created_at` on every dispatch; simulator asserts p95 READY→offer < 2s and prints the distribution — recorded in README test log as evidence.

### 8.2 Candidate selection (worker)
1. Claim job: `SELECT … WHERE status='pending' AND (locked_at IS NULL OR locked_at < now()−120s) FOR UPDATE SKIP LOCKED LIMIT 1` → set `locked_at=now(), locked_by=worker_id` (in-flight = pending + fresh lock; no 'locked' status exists).
2. Load order; skip if `status != READY` or `assigned_rider_id IS NOT NULL` (stale job).
3. Geo query at `DISPATCH_RADII[radius_idx]`, **excluding `exclude` list** (riders already offered & timed out this attempt — prevents infinite loop on one silent rider).
4. Filter: **Redis liveness is the authority** — in GEO + `alive` exists + `lastseen` ≤ 60s + `load < capacity` (Redis load = fast-path mirror only). DB `riders.status` is a *mirror*, not the gate: write-behind sets `online` for freshly-pinged riders, sweeper sets `offline` for stale ones — so a rider who just pinged is always dispatchable (ping ⇒ in GEO ⇒ alive ⇒ candidate; nobody can be stuck 'offline').
5. Candidates sorted by distance → take first → **create offer** `expires_at = now() + 30s` inside a tx guarded by `UNIQUE(order_id) WHERE status='pending'` (another live offer → abort job, that offer owns the order).
6. Enqueue `{type:"offer_timeout", offer_id, order_id}` with `run_at = expires_at`.
7. **Worker never sleeps/waits** — it returns to the pool. Timeout is an event, not a block.

### 8.3 Acceptance — atomic claim (THE answer to walkthrough Q1)
`POST /api/riders/:id/offers/:offerId/accept` runs **one transaction**, lock order always before rider (fixed lock order ⇒ no deadlocks):

```sql
BEGIN;
-- (a) claim the OFFER (resolves accept-vs-timeout race, §8.4)
UPDATE offers SET status='accepted', accepted_at=now()
 WHERE id=:offer AND rider_id=:rider AND status='pending' AND expires_at > now();
-- 0 rows → determine why (expired? taken?) → ROLLBACK → 409 OFFER_EXPIRED / OFFER_NOT_PENDING

-- (b) claim the ORDER (collapses check+act; rowcount is the referee)
UPDATE orders SET assigned_rider_id=:rider, updated_at=now()
 WHERE id=:order AND status='READY' AND assigned_rider_id IS NULL;
-- 0 rows → ROLLBACK → 409 ORDER_ALREADY_ASSIGNED

-- (c) capacity (atomic conditional counter — production pattern; rowcount decides)
UPDATE riders SET active_load = active_load + 1
 WHERE id=:rider AND active_load < capacity;
-- 0 rows → ROLLBACK → 409 CAPACITY_EXCEEDED
-- counter decremented (floor-guarded) in the SAME tx on DELIVERED / release;
-- reconciliation job periodically sets active_load := COUNT(active assignments)
-- to self-heal any drift → counter can never lie for long

-- (d) persist
INSERT INTO assignments(order_id, rider_id, status) VALUES (:order, :rider, 'active');
UPDATE riders SET status='online' ...;  -- (load mirror updated in Redis too, best-effort)
COMMIT;
```

**Three independent guarantees (defense in depth):**
1. Conditional UPDATEs — only one concurrent accept can flip each `WHERE` (rowcount 1 vs 0).
2. `UNIQUE(order_id) WHERE status='active'` — DB *physically refuses* two active riders per order even if app logic regressed.
3. `UNIQUE(order_id) WHERE status='pending'` — one live offer per order at a time.

**Walkthrough Q1 answer:** *“Check-and-act collapsed into conditional UPDATEs inside one transaction; the database’s rowcount decides the winner. A partial unique index backstops the invariant at the schema level, so even a code bug cannot double-assign. Locks are always taken order-then-rider, so no deadlocks.”*

### 8.4 Timeout & “rider accepts after the timeout” (walkthrough Q2)
- `offer_timeout` job runs at `expires_at`: `UPDATE offers SET status='expired' WHERE id=:offer AND status='pending' AND expires_at <= now()`.
  - **1 row** (we won): order still READY & unassigned? → append rider to job `exclude` → re-enqueue `dispatch` with `radius_idx` unchanged (next candidate) or +1 when candidates exhausted.
  - **0 rows** — offer already accepted (or declined): no-op. Acceptance already owns the order; timeout can’t undo it.
- **The race:** accept and timeout fire simultaneously → both are conditional UPDATEs on the *same offer row* → Postgres serializes them → **exactly one wins**. Rider who accepts at t=30.001s: `expires_at > now()` fails → 409 `OFFER_EXPIRED`, order still READY, dispatch continues with next rider. No zombie assignment, no double.

**Walkthrough Q2 answer:** *“Both paths are conditional updates on the offer row — the database serializes them and exactly one wins. A late accept gets OFFER_EXPIRED and the dispatch loop has already moved to the next candidate; an accept that wins at the last millisecond makes the timeout job a no-op via its own WHERE clause.”*

### 8.5 No-rider / all-exhausted edge
- All candidates excluded → `radius_idx+1` up to 10 km → still none → job `run_at = now() + backoff (5s, 15s, 60s, then every 60s, max attempts 100)`, order keeps `READY`.
- Persistent failure ≥ 3 min → set `delay_reason='NO_RIDER_AVAILABLE'` (visible to ops/AI immediately, not only at delivery).
- Sweep also expires pending offers of riders who went offline mid-offer (§7) → re-dispatch.

### 8.6 Cancellation while assigned (READY + assignment exists)
One tx: `transition → CANCELLED` + `assignments.status='released'` + `UPDATE riders SET active_load = active_load − 1 WHERE id=:rider AND active_load > 0` (floor-guarded) + Redis `rider:{id}:load` mirror DECR (best-effort) + cancel pending offer + cancel pending dispatch jobs for that order.

### 8.7 Capacity semantics
- `capacity` = max **simultaneous active deliveries** — exactly what the brief means by `rider_capacity: 2` ("no rider may take more than they can carry").
- **Production-standard method (frozen):** atomic conditional increment `UPDATE riders SET active_load = active_load + 1 WHERE active_load < capacity` inside the accept tx — one statement, rowcount decides, O(1), fits our conditional-update narrative.
- **Decrement paths (same tx as the state change):** `DELIVERED` → assignment `completed`; cancel/release → assignment `released`. Floor-guarded (`AND active_load > 0`) so it can't go negative.
- **Backstop:** reconciliation job (`active_load := COUNT(active assignments)`) runs periodically → drift self-heals; G1 tests assert counter == COUNT after every race test.
- Redis `rider:{id}:load` is a **fast-path filter mirror only** — never authoritative.

---

## 9. Payments (M6)

`POST /api/payments/webhook` — **raw-body HMAC** (verify before any JSON parsing):

```
X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(WEBHOOK_SECRET, "<t>.<raw body>")>
WEBHOOK_SECRET = whsec_aiopen_r2_test   (set on deployment; from env, never in repo)
```

**Verification pipeline (order matters):**
1. Read **raw bytes** of body (FastAPI: `await request.body()` first — signed payload is exact bytes, re-serialization would break the hash).
2. Parse `t` and `v1` from header → malformed → 400 `PAYMENT_SIGNATURE_INVALID`.
3. **Freshness:** `|now − t| > 300s` → 400 `PAYMENT_STALE_TIMESTAMP` ← **rejects replays of old valid signatures**.
4. Recompute HMAC over `"{t}.{raw_body}"` with secret → `hmac.compare_digest` (constant-time) → mismatch → 400 `PAYMENT_SIGNATURE_INVALID` ← **rejects forgeries**.
5. Parse body; `type != "payment.succeeded"` → record & 200 (ignore non-success events gracefully).
6. Resolve order by `data.order_id` → not found → 404 (logged).
7. **Idempotency:** `INSERT payments(provider_event_id = body.id)` → unique violation → **200 `{received:true, duplicate:true}`**, *no side effects* ← **rejects double-processing**.
8. Success path (one tx): `orders.payment_status='succeeded'` (if not already) + `order_events` row + insert payment row.
9. `amount` stored; mismatch vs `orders.total` → reject 400 `PAYMENT_AMOUNT_MISMATCH` (payment row recorded as rejected, order stays unpaid); signed-but-malformed amount (non-int) → 400, never 500. (v0.5 amendment: strict correct-amount enforcement; mock-provider leniency dropped.)

**Gate:** `PLACED → ACCEPTED` requires `payment_status='succeeded'` (§6) — “only accept the order after payment succeeds.”

**Test expectations:** forged `v1` → 400; replayed old `t` → 400; same event twice → second is 200 no-op with single DB row; valid → 200 and ACCEPTED becomes possible.

---

## 10. Live tracking & ETA (M5)

**Channel:** SSE at `GET /api/orders/:id/track` (D5). Auth: `?token=<jwt>` or `Authorization` header (§4).

**Connect sequence (no lost events):**
1. Auth + authorize (owner/assigned/admin).
2. **Subscribe Redis `order:{id}:chan` FIRST**, then send `event: snapshot` (order, rider position, status, eta) — events published between connect and snapshot can’t fall in a gap.
3. On each publish → forward as events; heartbeat comment `: ping` every 15s; `retry: 3000` on connect.
4. Disconnect → cancel subscription (async context cleanup).

**Event schema:**

| event | data |
|---|---|
| `snapshot` | `{order:{id,status,total,...}, rider:{id,lat,lng}?, eta:{...}}` |
| `location` | `{rider_id, lat, lng, speed_kmh, at}` |
| `status` | `{status, at, actor_role}` |
| `eta` | `{phase, eta_seconds, eta_at, distance_remaining_m, basis}` |

**Flow:** rider ping → Lua Redis write → for each *active order assigned to this rider* → compute ETA → `PUBLISH order:{id}:chan`. Status transitions → publish `status` (+ `eta`) from the transition tx via outbox-style: publish **after commit** (worker on `order_events` / direct publish post-commit — never publish pre-commit data).

**ETA (deterministic code, never LLM):**
```
dist_m = haversine(rider_pos, target) × 1.3          # road factor
speed  = clamp(rider EWMA speed, 8..40) km/h, default 20
phases:
  no rider yet      → eta = restaurant.prep_remaining + typical_wait(3 min)
  assigned, not picked → eta = dist(rider→restaurant)/speed + prep_remaining
  picked up         → eta = dist(rider→customer)/speed
prep_remaining      = max(0, created_at + prep_minutes − now)   # coarse, documented
eta_at = now + eta_seconds
```
Recomputed on every rider ping (~5s) → `eta` event. Constants in config, documented in ARCHITECTURE.md (trade-off: haversine×factor vs routing API — free, no API key, honest about error margin).

---

## 11. OpenAPI & docs

- FastAPI auto-schema from pydantic → Swagger UI at **`/docs`** (contract default ✅), raw spec at `/api/openapi.json`.
- Every route: `summary`, `description` (incl. error codes), response models, `tags` (auth, orders, riders, dispatch, payments, support, eval).
- `Idempotency-Key` header + `X-Signature` header documented via `APIKeyHeader`/`Header(...)` so they appear in the spec.
- SSE endpoint documented (FastAPI marks `responses={200: {"content": {"text/event-stream": ...}}}`) + README curl example with `curl -N`.

---

## 12. AI support (M7)

`POST /api/support/ask` `{question, order_id?}` → tool-call loop → grounded answer.

**Tools (small, distinct, auth-scoped — executed by OUR code):**

| tool | returns | scoping |
|---|---|---|
| `get_order(order_id)` | status, total, payment_status, timestamps, rider_id | WHERE customer_id = caller (admin: any) — **authorization inside the tool** |
| `get_order_timeline(order_id)` | `order_events` rows | same |
| `get_order_eta(order_id)` | current computed ETA or null | same |
| `list_my_orders()` | id + status for caller | by definition scoped |

**Loop:** user question → Groq chat with tool schemas → model emits tool call → **validate** (tool exists? `order_id` ∈ caller's orders? else reject & re-prompt) → execute against DB → append result → repeat (max 5 iterations) → final answer **only from tool results**.

**Hard rules (system prompt + code):**
- “Answer ONLY from tool results. NEVER state a status you did not fetch. If tools cannot answer → say you don't know.”
- Numbers (ETA, times) come from tool JSON verbatim — model never computes.
- `tools_used` returned in response (auditable — great walkthrough prop).
- **Deterministic fallback:** Groq unreachable/429 → same tools run, template renderer composes answer from real fields (M7 never depends on LLM availability).

**Delay classification (ops) — why a closed enum:**
Ops teams don't want free text; they need `GROUP BY delay_reason` dashboards ("how many orders late because kitchen vs dispatch?"). Free text from an LLM = unqueryable **and** a hallucination surface (invented reason names). So: a **fixed, closed list** derived from the exact stages of *our* state machine where lateness can originate — each name maps 1:1 to measurable durations in `order_events`:

| enum value | fires when (measured from real timeline) |
|---|---|
| `NONE` | delivered within promise window |
| `PAYMENT_DELAY` | PLACED → payment.succeeded slow |
| `RESTAURANT_ACCEPT_DELAY` | payment → ACCEPTED slow |
| `KITCHEN_DELAY` | ACCEPTED → READY slow |
| `NO_RIDER_AVAILABLE` | READY → assignment slow (radius retries > 0) |
| `RIDER_ACCEPT_TIMEOUT` | offers expired ≥ 2× before acceptance |
| `TRAFFIC_OR_DISTANCE` | assignment → PICKED_UP slow, everything else normal |

**Pipeline:** job after `DELIVERED` (and immediately when `NO_RIDER_AVAILABLE` triggers) builds structured timeline JSON → rule-based classifier computes stage durations → **LLM confirms/refines into the enum** (must be a member; anything else → keep rule-based result) → stored `orders.delay_reason`. “Why is it late?” answers read this + timeline. Deterministic path works even if Groq is down.

---

## 13. Testing (G1 + Engineering pts)

| Suite | Proves | Notes |
|---|---|---|
| `test_auth.py` | M1: roles, validation, error envelope | wrong-role → 403, bad token → 401 |
| `test_state_machine.py` | M2: every legal ✅ / illegal ❌ transition; cancel rules; payment gate | table-driven from §6 |
| `test_idempotency.py` | M2: N concurrent identical creates → **1 row**; payload mismatch → 409 | `asyncio.gather` × 20 |
| `test_webhook.py` | M6: valid / forged / replayed(stale t) / duplicate / wrong type | signed with test secret |
| **`test_dispatch_race.py` (G1)** | M4: (a) **10 concurrent accepts of the SAME single pending offer** (one-pending-offer-per-order is our invariant, §8.2) → exactly 1 wins, 9 × correct 409 (`OFFER_NOT_PENDING`/`OFFER_EXPIRED`), **exactly one assignment row**; (a2) accept-on-stale-offer racing accept-on-replacement-offer after timeout → at most one assignment; (b) rider at capacity accepts 3rd → `CAPACITY_EXCEEDED`; (c) 50 parallel READY-dispatches for 50 orders × 10 riders → 0 double, capacity never exceeded, `active_load == COUNT(*)` at end; (d) accept vs timeout simultaneous → exactly one side effect | asserts against DB invariants, not just status codes |
| `test_tracking.py` | M5: SSE snapshot + ≥1 location event within 10s; ETA present & decreases | httpx streaming client |
| `test_support.py` | M7: “where is my order” uses tool (assert `tools_used` non-empty, answer contains real status); unknown order → abstains | Groq mocked in CI |
| `test_eval_hooks_contract.py` | exact response shapes of hooks (★keys) | contract regression guard |
| `scripts/simulate.py` (G2) | **black-box via API:** 200 orders, 100 riders (random-walk, ping 5s), restaurants accept/ready, riders poll offers & accept (random delay 1–25s), pay via signed webhook, pickup, deliver → asserts: zero double-assign, capacity never exceeded, all orders reach terminal state, prints summary | doubles as load test for their 300-order/2-min run |

CI (GitHub Actions): lint (ruff) + pytest on push. Test log pasted into README (Engineering pts).

---

## 14. Deployment & repo discipline

- **Repo:** public, created **after 21 Dec 12:00 AM**, commits spread across days (not one dump), **no secrets ever** (pre-commit check: gitleaks or manual grep for `whsec_`, `GROQ`, `DATABASE_URL`).
- **Render:** web service `uvicorn app.main:app --host 0.0.0.0 --port $PORT`, health check `/health`, env vars: `DATABASE_URL, REDIS_URL, JWT_SECRET, WEBHOOK_SECRET=whsec_aiopen_r2_test, EVAL_ENABLED=true, GROQ_API_KEY, JWT_TTL_HOURS=24, DISPATCH_RADII, OFFER_TTL_SECONDS=30, RIDER_OFFLINE_SECONDS=60, PING_INTERVAL_SECONDS=5, ADMIN_EMAIL, ADMIN_PASSWORD`.
- **`.env.example`** committed (names only, no values).
- **Keep-alive:** external cron (e.g., cron-job.org) hits `/health` every 10 min → defeats free-tier sleep; documented in README.
- **README.md** (required sections): setup · env table · test logins (seeded admin + eval flow) · feature status matrix (M1–M7, G1–G2, bonus) · **AI usage log** (where AI was used, what was verified by hand) · SSE usage examples · deployment note.
- **ARCHITECTURE.md** (required): diagram (§2) · data model (§3) · state machine (§6) · **trade-offs** (D1–D13 table: SSE vs WS, PG-queue vs Redis-queue, haversine vs routing API, counter vs COUNT, in-memory timer vs timeout-job).

---

## 15. Bonus backlog (only after S1–S7 green, +30 pts)

1. **Batching:** two READY orders with overlapping routes → same rider if combined capacity allows (geo: both restaurants within 1.5 km, same direction heuristic). New offer carries `order_ids[]`; accept assigns both atomically.
2. **Surge-aware:** per-geohash demand/idle ratio → multiplier written to Redis (TTL 120s) → biases candidate ordering (not pricing).
3. **Rate limiting:** Redis token bucket per token: global 1200/min, location 120/min/rider, support 30/min → 429 `RATE_LIMITED`.
4. Token denylist (Redis, TTL = remaining token life) — instant logout; trade-off documented.
5. Re-dispatch if assigned rider silent > 60s mid-order (release + re-offer) — currently documented as out-of-scope in ARCHITECTURE trade-offs.

---

## 16. Cross-cutting edge cases (senior pass)

| # | Edge case | Handling |
|---|---|---|
| E1 | Double-click “Place order” | Idempotency-Key (§5) |
| E2 | Same key, different cart | 409 `IDEMPOTENCY_CONFLICT` |
| E3 | Webhook arrives before order exists | 404 logged (tests pay after creation; provider would retry) |
| E4 | Webhook `t` far in future/past | ±300s window → 400 |
| E5 | Same webhook delivered 5× | unique `provider_event_id` → 200 no-ops |
| E6 | Accept fires while timeout job runs | conditional UPDATEs serialize (§8.4) |
| E7 | Two offers racing for one order | `UNIQUE pending` per order (§8.3) |
| E8 | Rider at capacity accepts another | conditional counter increment → 0 rows → 409 `CAPACITY_EXCEEDED` (§8.3c) |
| E9 | Rider A's token → rider B's location URL | 403 `RIDER_TOKEN_MISMATCH` |
| E10 | Silent rider holds a pending offer | sweeper expires it → re-dispatch (§7, §8.5) |
| E11 | Assigned rider goes silent | assignment persists (documented trade-off); tracking shows last fix + stale basis; bonus backlog #5 |
| E12 | Order READY, zero riders in city | backoff + `NO_RIDER_AVAILABLE` delay flag (§8.5) |
| E13 | Cancel READY order with assigned rider | release assignment + kill offers/jobs in one tx (§8.6) |
| E14 | ACCEPTED called before payment | 409 `PAYMENT_REQUIRED` (§6) |
| E15 | Illegal transition (DELIVERED→PLACED) | 409 from table, event logged |
| E16 | GET order by stranger | 404 (no existence leak), not 403 |
| E17 | SSE client vanishes mid-stream | async cleanup, subscription cancelled |
| E18 | 18 SSE clients on one order | pub/sub fan-out, each connection independent |
| E19 | Redis down | 503 on location write; dispatch **falls back to Postgres `riders.last_*`** (last-known ≤60s); tracking degrades to status-only events (§ dep. resilience) |
| E20 | Worker crashes mid-job | job stays `pending` with stale `locked_at` → reclaimed when `locked_at < now()−120s` (at-least-once; handlers idempotent) |
| E21 | Duplicate dispatch jobs | job handler re-checks READY & unassigned before acting |
| E22 | Eval disabled in prod-ish deploy | 404 `EVAL_DISABLED` (flag off by default except their test env) |
| E23 | Token expiry during their 2-min test | 24h TTL (48h for eval tokens) |
| E24 | Float money / rounding | integer minor units only (D12) |
| E25 | Clock skew webhook | window + all times UTC (D13) |
| E26 | `GET /offers` after expiry | pending-only → empty list (shape preserved) |
| E27 | Restaurant marks PICKED_UP for unassigned order | 409 `ORDER_NOT_READY` (§6 gate) |
| E28 | Support question, no order_id, vague | model asks clarifying question OR `list_my_orders` tool — never guesses a status |
| E29 | Groq down during their test | deterministic fallback answers from real data (§12) |
| E30 | Their tests run against eval-created actors | eval tokens carry actor claims; all RBAC paths accept them |

---

## 17. Build order (slices — each = code + tests green + commit + one-line “why”)

```
S0  repo, scaffold, error envelope, config, /health, CI, Render+Neon+Upstash wired (deploy early!)
S1  M1: auth, RBAC, validation, /docs polished           → 10 pts
S2  M2+M6: state machine, idempotency, events, webhook   → 15 + 10 pts
S3  M3: location Lua, geo query, sweeper, write-behind   → 10 pts
S4  M4: queue, dispatch, offers, timeout, acceptance     → 20 pts  ★ hardest, needs buffer
S5  M5: SSE gateway, pub/sub, ETA                        → 15 pts
S6  M7: tools, Groq loop, fallback, delay classification → 10 pts
S7  G1 race tests + G2 simulator + README/ARCHITECTURE   → 10 pts
S8  bonus (any)                                          → +30 pts
```

**Rule:** S4 does not start until S2's state machine is rock-solid (dispatch *is* state transitions + offers). Deploy at end of S0 and keep the link alive the whole week — no day-6 deploy surprises.

---

## 18. Review decisions (resolved — 21 Dec, post-review)

1. **D4 queue = Postgres SKIP LOCKED + LISTEN/NOTIFY — CONFIRMED.** Postgres queues are established production practice (Graphile Worker, Oban, pgmq); at ~0.6 jobs/s a broker adds ops burden without benefit; the same-tx enqueue is a *correctness* win Kafka can't give us. Upgrade path documented for scale.
2. **Cancellation = Zomato/Swiggy-standard:** customer cancels from PLACED/ACCEPTED/READY (any time until pickup); restaurant/admin same; post-PICKED_UP → 409 "contact support". *(Updated in §4, §6.)*
3. **SSE auth = same JWT via header OR `?token=`** — both fully validated; standard EventSource workaround. Hardened short-lived stream tickets → bonus bucket. *(Updated in §4.)*
4. **D10 = Groq confirmed**, model **`llama-3.3-70b-versatile`**, **128k context**, temp 0.2. Grounding lives in our tool-loop, not the vendor. *(Updated in D10.)*
5. **Delay enum rationale documented in §12** — closed list derived from our own pipeline stages; names = countable ops categories; LLM can only pick members. Rename any if you dislike them.
6. **Capacity = atomic conditional counter increment** (production standard, O(1), rowcount decides) + floor-guarded decrement in-tx + reconciliation self-heal; brief's `rider_capacity N` = max simultaneous deliveries. *(Updated in §8.3c, §8.7.)*
7. **`GET /offers` = pending-only — CONFIRMED** (only offers awaiting that rider's decision; shape kept exactly `{offers:[{offer_id,order_id}]}`).
8. **Internal deadline: 26 Dec 11:59 PM IST — locked.**
id,order_id}]}`).
8. **Internal deadline: 26 Dec 11:59 PM IST — locked.**
