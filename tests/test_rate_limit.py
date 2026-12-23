"""Prove-first tests for S8a bonus rate limiting (Redis token bucket)."""

import math
import time

import pytest
from httpx import ASGITransport, AsyncClient

from app.core.config import get_settings
from app.core.deps import CurrentUser, get_current_user
from app.core.security import encode_jwt
from app.db import get_db
from app.main import create_app


class FakeBucketRedis:
    """In-memory stand-in for the Redis token-bucket Lua script."""

    def __init__(self):
        self.buckets: dict[str, tuple[float, float]] = {}
        self.calls: list[tuple[str, tuple]] = []
        self.fail = False

    async def eval(self, script, numkeys, key, *args):
        self.calls.append((key, args))
        if self.fail:
            raise ConnectionError("redis down")
        limit = float(args[0])
        now = float(args[1])
        capacity = limit
        refill = limit / 60.0
        tokens, last = self.buckets.get(key, (capacity, now))
        elapsed = max(0.0, now - last)
        tokens = min(capacity, tokens + elapsed * refill)
        if tokens >= 1.0:
            tokens -= 1.0
            allowed = 1
            retry_after = 0
        else:
            allowed = 0
            retry_after = math.ceil((1.0 - tokens) / refill)
        self.buckets[key] = (tokens, now)
        return [allowed, retry_after, tokens]


@pytest.fixture
def limiter(monkeypatch):
    monkeypatch.setenv("RATE_LIMIT_ENABLED", "true")
    monkeypatch.delenv("RATE_LIMIT_GLOBAL", raising=False)
    monkeypatch.delenv("RATE_LIMIT_LOCATION", raising=False)
    monkeypatch.delenv("RATE_LIMIT_SUPPORT", raising=False)
    get_settings.cache_clear()
    fake = FakeBucketRedis()
    monkeypatch.setattr("app.redis.get_client", lambda: fake)
    yield fake
    get_settings.cache_clear()


def _set_limits(monkeypatch, *, global_limit=None, location_limit=None, support_limit=None):
    if global_limit is not None:
        monkeypatch.setenv("RATE_LIMIT_GLOBAL", str(global_limit))
    if location_limit is not None:
        monkeypatch.setenv("RATE_LIMIT_LOCATION", str(location_limit))
    if support_limit is not None:
        monkeypatch.setenv("RATE_LIMIT_SUPPORT", str(support_limit))
    get_settings.cache_clear()


def _rider_app(monkeypatch):
    app = create_app()

    async def override_user():
        return CurrentUser("rider-user", "rider", "Rider", {"rid": "rider-a"})

    app.dependency_overrides[get_current_user] = override_user

    async def fake_ingest(client, rider_id, lat, lng, speed, heading):
        return time.time()

    monkeypatch.setattr("app.api.riders.ingest_location", fake_ingest)
    monkeypatch.setattr("app.redis.get_client", lambda: _current_fake)
    monkeypatch.setattr("app.api.riders.get_client", lambda: _current_fake)
    return app


_current_fake: FakeBucketRedis | None = None


def _support_app(monkeypatch, test_db):
    app = create_app()

    async def override_db():
        async with test_db() as session:
            yield session

    app.dependency_overrides[get_db] = override_db

    async def fake_answer(session, caller, question, order_id=None):
        return {"answer": "ok", "tools_used": [], "delay_reason": None}

    monkeypatch.setattr("app.api.support.answer_question", fake_answer)
    return app


@pytest.mark.asyncio
async def test_location_burst_returns_429_envelope_and_retry_after(test_db, monkeypatch, limiter):
    global _current_fake
    _current_fake = limiter
    _set_limits(monkeypatch, location_limit=3, global_limit=1200, support_limit=30)
    app = _rider_app(monkeypatch)

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        for _ in range(3):
            response = await client.post(
                "/api/riders/rider-a/location", json={"lat": 12.9, "lng": 77.6}
            )
            assert response.status_code == 200, response.text

        blocked = await client.post("/api/riders/rider-a/location", json={"lat": 12.9, "lng": 77.6})

    assert blocked.status_code == 429, blocked.text
    body = blocked.json()
    assert body["error"]["code"] == "RATE_LIMITED"
    assert "message" in body["error"]
    retry_after = int(blocked.headers["Retry-After"])
    assert 1 <= retry_after <= 60
    assert "rl:location:rider-a" in limiter.buckets


@pytest.mark.asyncio
async def test_support_burst_returns_429(test_db, monkeypatch, limiter):
    _set_limits(monkeypatch, support_limit=2, global_limit=1200, location_limit=120)
    app = _support_app(monkeypatch, test_db)
    token = encode_jwt(user_id="cust-1", role="customer", name="Customer")
    headers = {"Authorization": f"Bearer {token}"}

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        for _ in range(2):
            response = await client.post(
                "/api/support/ask", headers=headers, json={"question": "Where?"}
            )
            assert response.status_code == 200, response.text
        blocked = await client.post(
            "/api/support/ask", headers=headers, json={"question": "Where?"}
        )

    assert blocked.status_code == 429
    assert blocked.json()["error"]["code"] == "RATE_LIMITED"
    assert int(blocked.headers["Retry-After"]) >= 1
    assert "rl:support:cust-1" in limiter.buckets


@pytest.mark.asyncio
async def test_global_burst_returns_429(test_db, monkeypatch, limiter):
    _set_limits(monkeypatch, global_limit=2, support_limit=30, location_limit=120)
    app = _support_app(monkeypatch, test_db)
    token = encode_jwt(user_id="cust-global", role="customer", name="Customer")
    headers = {"Authorization": f"Bearer {token}"}

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        for _ in range(2):
            response = await client.post(
                "/api/support/ask", headers=headers, json={"question": "Where?"}
            )
            assert response.status_code == 200, response.text
        blocked = await client.post(
            "/api/support/ask", headers=headers, json={"question": "Where?"}
        )

    assert blocked.status_code == 429
    assert blocked.json()["error"]["code"] == "RATE_LIMITED"
    assert "rl:global:cust-global" in limiter.buckets


@pytest.mark.asyncio
async def test_scope_isolation_support_exhaustion_leaves_other_buckets(
    test_db, monkeypatch, limiter
):
    global _current_fake
    _current_fake = limiter
    _set_limits(monkeypatch, global_limit=1200, location_limit=2, support_limit=2)
    app = _rider_app(monkeypatch)
    # Use the same subject id for support and global scope to prove key separation.
    app.dependency_overrides[get_current_user] = lambda: CurrentUser(
        "shared-subject", "rider", "Rider", {"rid": "rider-a"}
    )
    token = encode_jwt(user_id="shared-subject", role="rider", name="Rider", rid="rider-a")

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        # Exhaust support bucket through the support path on a second app sharing the fake redis.
        support_app = _support_app(monkeypatch, test_db)
        async with AsyncClient(
            transport=ASGITransport(app=support_app), base_url="http://test"
        ) as support_client:
            headers = {"Authorization": f"Bearer {token}"}
            for _ in range(2):
                response = await support_client.post(
                    "/api/support/ask", headers=headers, json={"question": "Where?"}
                )
                assert response.status_code == 200, response.text
            blocked = await support_client.post(
                "/api/support/ask", headers=headers, json={"question": "Where?"}
            )
            assert blocked.status_code == 429

        assert "rl:location:shared-subject" not in limiter.buckets
        assert "rl:location:rider-a" not in limiter.buckets
        global_tokens, _ = limiter.buckets["rl:global:shared-subject"]
        assert global_tokens > 1190

        for _ in range(2):
            response = await client.post(
                "/api/riders/rider-a/location", json={"lat": 12.9, "lng": 77.6}
            )
            assert response.status_code == 200, response.text
        blocked_location = await client.post(
            "/api/riders/rider-a/location", json={"lat": 12.9, "lng": 77.6}
        )
        assert blocked_location.status_code == 429


@pytest.mark.asyncio
async def test_bucket_refills_after_window(test_db, monkeypatch, limiter):
    global _current_fake
    _current_fake = limiter
    clock = {"now": 1_000_000.0}
    monkeypatch.setattr("app.services.rate_limit.time.time", lambda: clock["now"])
    _set_limits(monkeypatch, location_limit=1, global_limit=1200, support_limit=30)
    app = _rider_app(monkeypatch)

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        first = await client.post("/api/riders/rider-a/location", json={"lat": 12.9, "lng": 77.6})
        assert first.status_code == 200, first.text
        blocked = await client.post("/api/riders/rider-a/location", json={"lat": 12.9, "lng": 77.6})
        assert blocked.status_code == 429
        assert int(blocked.headers["Retry-After"]) == 60

        clock["now"] += 61.0
        recovered = await client.post(
            "/api/riders/rider-a/location", json={"lat": 12.9, "lng": 77.6}
        )

    assert recovered.status_code == 200, recovered.text


@pytest.mark.asyncio
async def test_global_default_accommodates_eval_300_orders_in_2_minutes(limiter, monkeypatch):
    from app.services.rate_limit import check_rate_limit

    monkeypatch.delenv("RATE_LIMIT_GLOBAL", raising=False)
    get_settings.cache_clear()
    assert get_settings().rate_limit_global == 1200

    start = 2_000_000.0
    for index in range(300):
        now = start + index * (120.0 / 300.0)
        allowed, _ = await check_rate_limit(limiter, "global", "single-eval-token", 1200, now=now)
        assert allowed, f"request {index} unexpectedly limited"


@pytest.mark.asyncio
async def test_limiter_redis_error_fails_open_and_logs_warning(
    test_db, monkeypatch, limiter, caplog
):
    _set_limits(monkeypatch, support_limit=1, global_limit=1, location_limit=1)
    limiter.fail = True
    app = _support_app(monkeypatch, test_db)
    token = encode_jwt(user_id="cust-failopen", role="customer", name="Customer")
    headers = {"Authorization": f"Bearer {token}"}

    with caplog.at_level("WARNING", logger="tomato.rate_limit"):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.post(
                "/api/support/ask", headers=headers, json={"question": "Where?"}
            )

    assert response.status_code == 200, response.text
    assert any("rate limit" in record.message.lower() for record in caplog.records)
