# AGENTS.md — Tomato Live (AccioJob Round 2)

You are the build agent for **Tomato Live**: a food-dispatch & live-tracking backend (FastAPI + PostgreSQL + Redis + SSE). One deployable. Solo project. Public repo.

## Source of truth
- **`SPEC.md`** — the frozen spec. Sections: §0 scoring map · §1 decisions D1–D13 · §2 architecture/modules · §3 data model · §4 auth/RBAC/errors · §5 exact API contract · §6 state machine · §7 locations · §8 dispatch · §9 payments · §10 SSE/ETA · §11 docs · §12 AI support · §13 tests · §14 deploy · §15 bonus · §16 edge cases E1–E30 · §17 build order.
- **If SPEC.md and this file disagree, SPEC.md wins.** If the brief (problem statement) and SPEC.md disagree, STOP and ask.
- Read ONLY the SPEC sections the current slice needs. Never re-read the whole file.

## Hard rules (never violate)
1. **Contract is frozen**: paths, header names (`Idempotency-Key`, `X-Signature: t=…,v1=…`), eval-hook JSON shapes (★exact), `/docs`, order JSON keys `id, status, total`. No renames, no extras inside ★ shapes.
2. **One error envelope everywhere**: `{"error":{"code","message","details"}}`. Codes per SPEC §4.1.
3. **State changes ONLY via `transition()`** (SPEC §6). Never raw `UPDATE orders SET status=…` elsewhere.
4. **Races**: check+act must be a single conditional UPDATE / one transaction (SPEC §8.3). No app-level locks, no read-then-write.
5. **Secrets never in code or git**: JWT_SECRET, WEBHOOK_SECRET, DATABASE_URL, REDIS_URL, GROQ_API_KEY from env only. `.env` gitignored; commit `.env.example` (names only).
6. Money = integer minor units. Times = UTC.
7. Roles: customer | restaurant | rider | admin. RBAC per SPEC §4 matrix.
8. **Commit hygiene**: small conventional commits (`feat(s4): offer timeout job`), never one giant dump, never `git add .` blindly (check `git status` first). Spread work across the week — commit history is read by judges.
9. Tests: pytest. New behavior = new test. **A slice is not done until its tests pass.** Run targeted tests while working (`pytest tests/test_x.py -q`), full suite (`pytest -q`) before every commit.
10. Do not install heavy/new dependencies without checking SPEC §1/§14 stack; ask if unsure.

## Workflow — one slice at a time (SPEC §17)
`S0 scaffold/deploy → S1 auth → S2 state machine+payments → S3 locations → S4 dispatch ★ → S5 SSE/ETA → S6 AI support → S7 tests+simulator+docs → S8 bonus (only if S1–S7 green)`
- Never start slice N+1 while slice N's tests fail.
- If the current slice's spec section is ambiguous → STOP, ask, wait. Do not improvise contract behavior.

## Definition of Done (per slice)
1. Code implemented per SPEC section for that slice
2. Tests written and passing (targeted + full suite green)
3. Committed with conventional message
4. Report (keep it SHORT):
```
SLICE: S? — status: DONE | BLOCKED
tests: X passed
files: <key files touched>
deviations: <none | what+why (needs SPEC update)>
next: <next slice or blocker>
```

## Token discipline
- Grep/`read_file` with offsets for specifics; don't dump whole files.
- No re-explaining architecture you already wrote — reference file paths.
- One slice per session; start a fresh session for a new slice (keeps context lean).
- Keep replies under ~30 lines unless asked for depth.

## Key facts (so you don't re-query)
- Queue: Postgres jobs table + `FOR UPDATE SKIP LOCKED`, woken by LISTEN/NOTIFY (D4)
- Offer TTL 30s via timeout *job*; rider offline 60s; ping every 5s; radii 3→6→10 km
- Webhook: HMAC-SHA256 over `"{t}.{raw_body}"`, window ±300s, secret from env (`whsec_aiopen_r2_test` set on deployment)
- SSE at `GET /api/orders/:id/track` — JWT via header **or** `?token=`
- AI: Groq `llama-3.3-70b-versatile`, tool loop max 5 iters, deterministic fallback (SPEC §12)
- Eval hooks gated by `EVAL_ENABLED=true` else 404
- Host: Render + Neon + Upstash; `/health` for keep-alive ping
