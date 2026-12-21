# BUILD_PROMPTS.md — paste-ready prompts for OpenCode (one per session, in order)

> Usage: new repo session → paste the **kickoff**, then one **slice prompt** per fresh session.
> Files must be in repo: `AGENTS.md` (auto-loaded), `SPEC.md`, this file optional.
> Model tip (Copilot premium): fast/cheap model for S0, S1, S3 scaffolding · **top model for S2, S4, S5, S6** (state machine, concurrency, SSE, tool-loop) · S7 medium.

---

## KICKOFF (paste once, session 1)

```
Read AGENTS.md fully, then SPEC.md sections §0–§5 and §17 only.
Confirm in ≤10 lines: (1) build order S0–S8, (2) the 11 contract endpoints
and their ★exact response shapes, (3) Definition of Done per slice.
Then run slice S0 only and stop for my review.
Do not start S1 in this session.
```

---

## S0 — scaffold + first deploy (goal: boring green pipeline)

```
Slice S0 per AGENTS.md. Read SPEC §1, §2, §14.
Create: FastAPI app skeleton with module layout exactly as SPEC §2,
pydantic-settings config from .env.example, error-envelope handlers (§4.1),
GET /health, empty router mounts, SQLAlchemy+Redis connection modules,
pytest harness with test DB fixture, GitHub Actions CI (ruff + pytest),
Dockerfile-free Render-ready uvicorn entrypoint.
Tests: test_health.py + test_error_envelope.py pass; CI green.
Then: give me the exact Render/Neon/Upstash setup steps and env var list
to configure manually (I will click the dashboards). Commit in 2–3 small commits.
Report in DoD format. Stop.
```

---

## S1 — auth + RBAC + validation (10 pts)

```
Slice S1 per AGENTS.md. Read SPEC §4 and §5 (auth rows only), §6 (register/login).
Implement: register (customer|restaurant|rider, rider requires capacity ≥1,
restaurant requires lat/lng), login → JWT HS256 (claims sub, role, name),
bcrypt hashing, get_current_user + require_role deps, RBAC matrix from §4,
pydantic strict validation, error envelope for 401/403/422.
Tests (test_auth.py): every role allowed/denied path in the §4 matrix,
bad token → 401, wrong role → 403, validation → 422 with envelope shape.
Full suite green → commit → DoD report. Stop. Do not touch orders yet.
```

---

## S2 — state machine + idempotency + payments (15 + 10 pts)

```
Slice S2 per AGENTS.md. Read SPEC §3 (tables), §5 (endpoints 1,2,7),
§6 fully, §9 fully, §16 (E1–E6, E14, E15).
Implement: orders tables + order_events; transition() table-driven from §6;
POST /api/orders with Idempotency-Key semantics (unique constraint,
replay → 200 + Idempotent-Replayed, mismatch → 409);
POST /api/orders/:id/status with actor rules + payment gate + READY→enqueue
job in same tx; webhook raw-body HMAC, ±300s window, provider_event_id
idempotency; jobs table ready (type dispatch/classify stubs ok).
Tests: test_state_machine.py (table-driven legal/illegal),
test_idempotency.py (20 concurrent creates → 1 row),
test_webhook.py (valid/forged/stale/duplicate → §9 outcomes).
Full suite green → commit → DoD report. Stop.
```

---

## S3 — locations (10 pts)

```
Slice S3 per AGENTS.md. Read SPEC §3.2, §7, §16 (E9, E10, E19).
Implement: POST /api/riders/:id/location (own-id check → 403),
Lua atomic write (GEOADD + lastseen ZSET + pos hash + alive TTL 60),
nearest query helper with freshness filter + expanding radii 3/6/10 km,
offline sweeper job (60s → status offline + ZREM + expire that rider's
pending offers), write-behind batch flush every 5s to riders.last_*,
ewma speed update.
Tests: test_tracking.py partial (ping → geo updated; stale rider excluded;
sweeper marks offline; wrong-rider token → 403).
Full suite green → commit → DoD report. Stop.
```

---

## S4 — dispatch ★ THE 20-POINTER (top model, extra time)

```
Slice S4 per AGENTS.md. Read SPEC §8 FULLY, §6 (READY row), §3 (offers,
assignments, jobs), §16 (E6, E7, E8, E12, E13, E21). This is the highest-
value slice — correctness over speed.
Implement: worker runner (SKIP LOCKED + LISTEN/NOTIFY, crash reclaim 120s,
idempotent handlers); dispatch job (candidate query, exclude list, radius
expansion, backoff §8.5); offer create with UNIQUE pending-per-order;
timeout job with conditional expire; accept endpoint EXACTLY as §8.3
(one tx: offer claim → order claim → capacity counter → assignment,
lock order-before-rider, all rollback paths → correct 409 codes);
cancel-with-assignment release path §8.6; Redis load mirror best-effort.
Tests: test_dispatch_race.py per §13 (a–d cases) — assert DB invariants
(zero double assignment, capacity never exceeded, counter == COUNT at end).
Full suite green → commit → DoD report. Stop. Do not start S5.
```

---

## S5 — SSE tracking + ETA (15 pts)

```
Slice S5 per AGENTS.md. Read SPEC §10, §5 (endpoint 6), §16 (E17, E18).
Implement: GET /api/orders/:id/track SSE (header or ?token= auth,
subscribe-before-snapshot, events snapshot|location|status|eta, :ping
heartbeat 15s, retry 3000, clean disconnect); post-commit publish on
transitions; rider-ping fan-out via Redis pub/sub; deterministic ETA per
§10 formula (haversine ×1.3, EWMA clamp 8–40, default 20, three phases).
Tests: test_tracking.py — SSE connect receives snapshot, ≥1 location
event ≤10s, ETA present with phase+eta_seconds, unauthorized → 401.
Full suite green → commit → DoD report. Stop.
```

---

## S6 — AI support (10 pts)

```
Slice S6 per AGENTS.md. Read SPEC §12 fully, §5 (endpoint 8).
Implement: 4 tools per §12 (auth-scoped INSIDE tool: customer_id = caller,
admin any); Groq loop (llama-3.3-70b-versatile, temp 0.2, max 5 iters,
validate tool exists + order_id ownership before execute);
system rules: answer only from tool results, never invent status, abstain
when no tool matches; response {answer, tools_used, delay_reason?};
deterministic template fallback when GROQ_API_KEY missing/unreachable;
delay classification job (rule-based stage timings → LLM refines → enum
validation → orders.delay_reason).
Tests: test_support.py with Groq mocked: grounded answer contains real
status from seeded order + tools_used non-empty; unknown order → abstain;
fallback path works with API disabled; enum validator rejects junk.
Full suite green → commit → DoD report. Stop.
```

---

## S7 — G1 G2 + docs + eval contract (10 pts)

```
Slice S7 per AGENTS.md. Read SPEC §11, §13, §14, §5 (endpoints 9,10).
Implement: eval hooks EXACT shapes (EVAL_ENABLED gate, 48h tokens);
GET /api/riders/:id/offers pending-only exact shape; scripts/simulate.py
(black-box via API: 200 orders, 100 riders random-walk ping 5s, restaurants
accept/ready, riders poll+accept 1–25s delay, signed webhooks, pickup,
deliver; asserts zero double-assign + capacity + terminal states; CLI args
--orders --riders); README.md with ALL §14 required sections incl. AI usage
log (list: OpenCode prompts, what you verified by hand); ARCHITECTURE.md
with §2 diagram + §1 D1–D13 trade-off table; OpenAPI review pass (§11:
every route documented, error codes listed).
Tests: full suite + run simulator once locally, paste its summary output
into README test log.
Full suite green → commit → DoD report. Stop. Then we review before S8.
```

---

## S8 — bonus (only after S1–S7 green on LIVE link)

```
Slice S8 per AGENTS.md. Read SPEC §15. Choose ONE, cheapest-to-prove first:
rate limiting (Redis token bucket, 429 RATE_LIMITED) OR token denylist
(Redis TTL, instant logout) — then batching if time remains.
Must have its own test + work on the deployed link. Report DoD. Stop.
```

---

## Session hygiene (for you, the human)
- Fresh session per slice → smaller context → cheaper + fewer drift errors.
- After each slice: `git log --oneline` should show 2–5 commits that day.
- Never let the agent "just quickly fix" a failing test by weakening it — read the diff.
- Before final submit: run simulator against the LIVE link, open `/docs` in incognito, verify no secrets in `git log -p | grep -i whsec`.
