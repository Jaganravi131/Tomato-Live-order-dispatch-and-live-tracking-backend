# Tomato Live — Order Dispatch & Live Tracking Backend

Tomato Live is a one-deployable backend for food delivery dispatch and live order tracking.
It runs on FastAPI, PostgreSQL (source of truth), Redis (GEO index, pub/sub, and rate limiting), and SSE.
An in-process Postgres-backed job worker handles race-safe dispatch, 30s offer timeouts, and atomic rider capacity checks.
Order transitions are enforced by a state machine with idempotent creation and HMAC-SHA256 signed payment webhooks.
It also streams live tracking with deterministic ETAs over SSE and provides a grounded AI support agent with delay classification.

- API docs: `/docs` (Swagger UI), raw spec: `/api/openapi.json`
- Health check: `GET /health`

## Setup

Prerequisites: Python 3.12+, PostgreSQL 14+ (Neon works), Redis 6+ (Upstash works).

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate
source .venv/bin/activate
pip install -e ".[dev]"
cp .env.example .env   # fill in values from your local Postgres/Redis
alembic upgrade head
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

Run tests and lint:

```bash
python -m ruff check app tests alembic
python -m ruff format --check app tests alembic
python -m pytest -q
```

`TEST_DATABASE_URL` is optional; when set to a real PostgreSQL URL the migration test runs Alembic against Postgres too. CI provisions `postgres:16` and sets it automatically.

## Environment variables

| Name | Required | Default | Purpose |
|---|---|---|---|
| `DATABASE_URL` | yes | — | PostgreSQL URL (`postgresql://...` becomes `postgresql+asyncpg`; `sslmode` is honoured, Neon TLS works) |
| `REDIS_URL` | yes | — | Redis URL for GEO index, liveness keys, and pub/sub (TLS `rediss://` supported) |
| `JWT_SECRET` | yes | — | HS256 signing secret for access/eval tokens; never commit it |
| `WEBHOOK_SECRET` | yes | — | HMAC secret for `/api/payments/webhook`; test value `whsec_aiopen_r2_test` |
| `EVAL_ENABLED` | no | `false` | Enables `POST /api/eval/actors`; when false it returns 404 `EVAL_DISABLED` |
| `GROQ_API_KEY` | no | — | Groq API key for the support agent; missing/unreachable falls back to deterministic answers |
| `JWT_TTL_HOURS` | no | `24` | Normal token lifetime; eval tokens are fixed at 48h |
| `DISPATCH_RADII` | no | `3,6,10` | Expanding dispatch search radii in km |
| `OFFER_TTL_SECONDS` | no | `30` | Offer acceptance window |
| `RIDER_OFFLINE_SECONDS` | no | `60` | Ping freshness / offline threshold |
| `PING_INTERVAL_SECONDS` | no | `5` | Expected rider ping cadence |
| `RATE_LIMIT_ENABLED` | no | `true` | Master switch for Redis token-bucket rate limiting |
| `RATE_LIMIT_GLOBAL` | no | `1200` | Global tokens per minute per authenticated JWT subject |
| `RATE_LIMIT_LOCATION` | no | `120` | Location ping tokens per minute per rider id |
| `RATE_LIMIT_SUPPORT` | no | `30` | Support ask tokens per minute per JWT subject |
| `ADMIN_EMAIL` | yes for deploy | — | Seeded admin login email (created at startup if missing; not updated on restart) |
| `ADMIN_PASSWORD` | yes for deploy | — | Seeded admin password |
| `PORT` | no | `8000` | Local listen port |

`.env.example` contains the variable names only; no real secrets are stored in the repo.

## Test logins & eval flow

- **Admin:** seeded at startup from `ADMIN_EMAIL` / `ADMIN_PASSWORD`. Log in with `POST /api/auth/login` and `{ "email": "...", "password": "..." }`.
- **Customer / restaurant / rider:** self-register at `POST /api/auth/register`. Rider registration requires `capacity >= 1`; restaurant registration requires `lat`/`lng`.
- **Eval actors:** with `EVAL_ENABLED=true`, create clustered actors and receive 48h JWTs in one call:

```bash
curl -s -X POST "$BASE/api/eval/actors" \
  -H "Content-Type: application/json" \
  -d '{"riders":100,"restaurants":5,"customers":200,"near":{"lat":12.9716,"lng":77.5946},"rider_capacity":2}'
```

Response shape is fixed: `{riders:[{id,token,capacity}], restaurants:[{id,token}], customers:[{id,token}]}`.

## Feature status matrix

| Code | Feature | Status | Evidence |
|---|---|---|---|
| M1 | Auth, RBAC, validation, error envelope, `/docs` | ✅ Done | `tests/test_auth.py`, `tests/test_error_envelope.py` |
| M2 | State machine, idempotent order creation, order events | ✅ Done | `tests/test_state_machine.py`, `tests/test_idempotency.py` |
| M3 | Redis location pings, geo nearest-rider, write-behind, offline sweeper | ✅ Done | `tests/test_locations.py`, `tests/test_rider_location.py` |
| M4 | Postgres job queue, dispatch, offers, timeout, atomic accept/capacity | ✅ Done | `tests/test_dispatch_race.py` |
| M5 | SSE tracking stream + deterministic ETA | ✅ Done | `tests/test_tracking.py` |
| M6 | Signed payment webhook (HMAC, replay/duplicate protection) | ✅ Done | `tests/test_webhook.py` |
| M7 | Grounded AI support tools + deterministic fallback + delay classification | ✅ Done | `tests/test_support.py` |
| G1 | Concurrency/race test suite with DB invariants | ✅ Done | `tests/test_dispatch_race.py` (a, a2, b, c, d) |
| G2 | Black-box HTTP simulator (`scripts/simulate.py`) | ✅ Done | `tests/test_simulator_smoke.py` |
| S8a | Bonus: Redis token-bucket rate limiting (global/location/support) | ✅ Done | `tests/test_rate_limit.py` |
| S8b | Bonus: surge-aware candidate ordering (geohash demand/idle ratio) | ✅ Done | `tests/test_surge.py` |
| S8c | Bonus: Batched offers (2 orders / 1 rider) — `batch_with` pairing, atomic all-or-nothing accept, sweeper expiry | ✅ Done | `tests/test_batching.py` |
| V4 | Redis-optional degraded mode (Postgres fallback for location, sweeper, SSE polling, throttled logs) | ✅ Done | `tests/test_v4_degraded.py` |

## AI usage log

I defined the requirements and made all system-design decisions
(the ADR log D1–D13), with AI used to draft the spec and challenge
gaps. Code was written by AI coding agents (OpenCode and Arena
Agent Mode) under slice-locked prompts from that spec. I verified
each slice myself — running the full test suite, the load
simulator, and manual API checks — and approved every change before
merge. All deployment, environment configuration, and operations
were done manually by me.


- **Coding assistant:** OpenCode with the DeepSeek V4.1 Flash (free) model was used throughout slices S1–S7 as a pair-programmer for code generation and final edits and modification with llmarena Agent mode for test scaffolding, debugging, and documentation drafts.
- **Runtime product AI:** Groq `llama-3.3-70b-versatile` (temperature 0.2) for the `POST /api/support/ask` tool-calling loop and delay-reason classification confirmation. The deterministic fallback runs the same scoped tools and template renderer when Groq is unavailable, so M7 never depends on model availability.
- **Verified by hand:**
  - Every code change was reviewed and exercised through local `pytest`, `ruff check`, and `ruff format --check`.
  - Dispatch race tests and DB invariants (`active_load == COUNT(active)`, single active assignment per order, capacity bounds) were run locally and on CI.
  - Migrations were verified against a local PostgreSQL 19 instance (`alembic upgrade head` from empty DB) and in CI against `postgres:16`.
  - No secrets were generated or committed by AI; `.env.example` lists names only.
  - The simulator was smoke-tested against the in-process ASGI app (`tests/test_simulator_smoke.py`).

For the later bonus and hardening rounds (S8a–S8c and V1–V7), I used AI coding assistants to draft code, migrations, regression tests, and documentation updates covering Redis token-bucket rate limiting, surge-aware candidate ordering, batched offers (`batch_with`), payment and eval fixes, retry/index hardening, Redis-optional degraded mode, SSE session release and monotonic heartbeat fixes, and the simulator foreign-order guard. I reviewed every diff under strict scope guards, required prove-fail-first tests for bug fixes, and gated every pull request on local `pytest`/`ruff` checks and GitHub CI (including the PostgreSQL migration job). All live verification, deployment decisions, and final sign-off remained mine, and every line ships with my review.

## SSE usage examples

`GET /api/orders/{id}/track` accepts the JWT in the `Authorization` header (preferred for curl/tests) or in `?token=` for browser `EventSource`.

```bash
# Header auth
curl -N -H "Authorization: Bearer $TOKEN" \
  "$BASE/api/orders/$ORDER_ID/track"

# Query-token auth (EventSource-style)
curl -N "$BASE/api/orders/$ORDER_ID/track?token=$TOKEN"
```

Events: `snapshot`, `location`, `status`, `eta`; heartbeat comment `: ping` every 15s; reconnect hint `retry: 3000`.

## Simulator (G2)

Black-box via HTTP. Defaults to 200 orders, 100 riders, 5 restaurants, capacity 2; requires `EVAL_ENABLED=true` on the target.

`--db-url` is optional and defaults to `DATABASE_URL` when set. Supply it (or export `DATABASE_URL`) to enable the read-only DB invariant checks; without either, those checks are skipped.

### Two run modes

**Local full suite (recommended for evaluators):** run against `http://localhost:8000` with your own `.env.local` `DATABASE_URL`:

```powershell
# PowerShell
$db=((Get-Content .env.local | Where-Object {$_ -like 'DATABASE_URL=*'}) -replace 'DATABASE_URL=','' -replace '"','');
python scripts/simulate.py --base http://localhost:8000 --orders 200 --riders 100 --db-url $db
```

(all assertions including p95 are enforced here, because `--db-url` gives DB timestamps via SPEC §8.1)

**Live deployment:** use the wake command above + `/docs` and the documented endpoints. DB-invariant and p95 checks require `--db-url` to be the SAME database the target API uses, so they only apply when testing your own deployment.

Riders random-walk and ping, restaurants progress orders to READY, customers pay through the signed webhook, riders poll offers and accept after a random 1–25s delay, then pick up and deliver. The script asserts zero double assignments, capacity never exceeded, all orders DELIVERED, `active_load == COUNT(active)` when `--db-url` (or `DATABASE_URL`) is supplied, and p95 READY→offer < 2s, then prints a summary table. With `--db-url`, p95 READY→offer uses DB timestamps (SPEC §8.1, the authoritative metric); without it, p95 is approximate offer-discovery latency.

## Test log

Local run (`pytest -q`):

```text
.............................................s.......................... [ 75%]
.......................                                                  [100%]
100 passed, 1 skipped
```

(Exact count updates with new tests; CI runs the same suite on push with `ruff check app tests`.)

CI workflow: `.github/workflows/ci.yml` runs Ruff and pytest against SQLite + a `postgres:16` service (used by the PostgreSQL migration test).

### Simulator run (live) — 2026-12-22

Target: `https://tomato-live-api-6e68.onrender.com` (Render free instance, Singapore).

```powershell
python scripts/simulate.py --base https://tomato-live-api-6e68.onrender.com --orders 200 --riders 100 --db-url "$env:DATABASE_URL"
```

```text
Tomato Live simulation summary
-----------------------------------------------
orders                          : 200
riders                          : 100
delivered                       : 200/200
assignments                     : 200
double assignments              : 0
capacity violations             : 0
READY->offer samples            : 200
p50 READY->offer (s)            : 0.698
p95 READY->offer (s)            : 1.586
max READY->offer (s)            : 2.11
DB double assignment rows       : 0
DB active_load != COUNT(active) : 0
DB over-capacity riders         : 0
DB orders not DELIVERED         : 0
-----------------------------------------------
ASSERT zero double assignments: PASS (0)
ASSERT capacity never exceeded: PASS (0)
ASSERT all orders DELIVERED: PASS (200/200)
ASSERT p95 READY->offer < target: PASS (1.586s < 2.0s)
ASSERT DB double assignment == 0: PASS (0)
ASSERT DB capacity OK: PASS (0)
ASSERT DB active_load == COUNT(active): PASS (0)
ASSERT DB all orders DELIVERED: PASS (0)
RESULT: PASS
```

## Deployment notes

Render web service (one deployable):

- Build: `pip install -e .`
- Start: `alembic upgrade head && uvicorn app.main:app --host 0.0.0.0 --port $PORT`
- Health check path: `/health`
- Set all required env vars from the table above; keep `EVAL_ENABLED=true` for the evaluation window and `WEBHOOK_SECRET=whsec_aiopen_r2_test`.
- Free-tier keep-alive: the instance sleeps after ~15 minutes without traffic; an external cron (for example cron-job.org) pings `/health` every 10 minutes until 31 Jan 2027. If you receive a 502, the instance is waking up — wait ~60 seconds and retry, or wake it explicitly:

**PowerShell (Windows):**
`1..6 | ForEach-Object { try { Invoke-WebRequest -Uri https://tomato-live-api-6e68.onrender.com/health -UseBasicParsing | Out-Null; break } catch { Start-Sleep 15 } }; "service awake"`

**Bash (macOS/Linux):**
`until curl -fsS https://tomato-live-api-6e68.onrender.com/health >/dev/null 2>&1; do sleep 15; done; echo "service awake"`

Live deployment: use the wake command above + `/docs` and the documented endpoints. DB-invariant and p95 checks require `--db-url` to be the SAME database the target API uses, so they only apply when testing your own deployment.
- In-process worker loops (dispatch jobs, offer timeouts, write-behind, sweeper, delay classifier) start automatically in the FastAPI lifespan; no separate worker dyno is required.
- Redis is a speed layer: when Redis is down or quota-exhausted, rider location pings fall back to a direct Postgres `riders` update (still 200), dispatch uses Postgres `riders.last_*`, tracking polls Postgres every 3s with the same SSE events, the offline sweeper still marks stale riders offline, and write-behind/sweeper warnings are throttled to one line per 60s. PostgreSQL remains the source of truth.
- Rate limiter Redis errors fail open (allow the request and log a warning): availability over strictness.
