"""Prove-first tests for V2 verification fixes."""

import hashlib
import hmac
import json
import time
from datetime import UTC, datetime

import pytest
from fastapi import HTTPException
from httpx import ASGITransport, AsyncClient
from sqlalchemy import select

from app.api import eval as eval_module
from app.core.config import get_settings
from app.core.deps import CurrentUser
from app.db import get_db
from app.main import create_app
from app.models.auth import Restaurant, Rider, User
from app.models.orders import Job, Offer, Order, Payment
from app.schemas.eval import EvalActorsRequest, NearPoint
from app.services.dispatch import handle_dispatch
from app.services.locations import nearest_rider
from app.services.state_machine import transition
from app.services.tracking import haversine_m


def _signed_body(secret: str, timestamp: int, body: dict) -> tuple[bytes, str]:
    raw = json.dumps(body, separators=(",", ":")).encode("utf-8")
    signature = hmac.new(
        secret.encode("utf-8"), str(timestamp).encode("ascii") + b"." + raw, hashlib.sha256
    ).hexdigest()
    return raw, f"t={timestamp},v1={signature}"


class _NoRedis:
    async def get(self, key):
        return None

    async def incr(self, key):
        return 1


class _FakeGeoRedis:
    def __init__(self):
        self.geo: dict[str, tuple[float, float]] = {}
        self.values: dict[str, object] = {}

    def register_script(self, lua):
        client = self

        class _Script:
            async def __call__(self, keys=None, args=None):
                geo_key, lastseen_key, pos_key, alive_key, _pings_key = keys
                lng, lat, rider_id, now, speed, heading = args
                client.geo[str(rider_id)] = (float(lng), float(lat))
                client.values[f"{lastseen_key}:{rider_id}"] = float(now)
                client.values[pos_key] = {
                    "lat": lat,
                    "lng": lng,
                    "speed": speed,
                    "heading": heading,
                    "ts": now,
                }
                client.values[alive_key] = 1
                return 1

        return _Script()

    async def geosearch(self, name, *, longitude, latitude, radius, unit, sort=None, count=60):
        entries = []
        for rider_id, (r_lng, r_lat) in self.geo.items():
            distance_km = haversine_m(latitude, longitude, r_lat, r_lng) / 1000.0
            if distance_km <= radius:
                entries.append((distance_km, rider_id))
        entries.sort()
        return [rider_id for _, rider_id in entries][:count]

    async def exists(self, key):
        return 1 if self.values.get(key) else 0

    async def zscore(self, key, member):
        return self.values.get(f"{key}:{member}")

    async def get(self, key):
        return self.values.get(key)

    async def incr(self, key):
        self.values[key] = int(self.values.get(key, 0)) + 1
        return self.values[key]

    def pipeline(self, transaction=False):
        client = self

        class _Pipeline:
            def __init__(self):
                self.ops = []

            def exists(self, key):
                self.ops.append(("exists", key))

            def zscore(self, key, member):
                self.ops.append(("zscore", key, member))

            def hgetall(self, key):
                self.ops.append(("hgetall", key))

            async def execute(self):
                results = []
                for op in self.ops:
                    if op[0] == "exists":
                        results.append(1 if client.values.get(op[1]) else 0)
                    elif op[0] == "hgetall":
                        results.append(client.values.get(op[1], {}))
                    else:
                        results.append(client.values.get(f"{op[1]}:{op[2]}"))
                return results

        return _Pipeline()


@pytest.mark.asyncio
async def test_rider_b_cannot_deliver_rider_a_assigned_order(test_db):
    async with test_db() as session:
        customer = User(
            email="v2-cust@example.com", password_hash="x", role="customer", name="Customer"
        )
        rest_user = User(
            email="v2-rest@example.com", password_hash="x", role="restaurant", name="Restaurant"
        )
        rider_a_user = User(
            email="v2-rid-a@example.com", password_hash="x", role="rider", name="Rider A"
        )
        rider_b_user = User(
            email="v2-rid-b@example.com", password_hash="x", role="rider", name="Rider B"
        )
        session.add_all([customer, rest_user, rider_a_user, rider_b_user])
        await session.flush()
        restaurant = Restaurant(user_id=rest_user.id, name="Rest", lat=12.9, lng=77.6)
        rider_a = Rider(user_id=rider_a_user.id, capacity=2, active_load=1, status="online")
        rider_b = Rider(user_id=rider_b_user.id, capacity=2, active_load=0, status="online")
        session.add_all([restaurant, rider_a, rider_b])
        await session.flush()
        order = Order(
            customer_id=customer.id,
            restaurant_id=restaurant.id,
            delivery_lat=12.9,
            delivery_lng=77.6,
            total=100,
            idempotency_key="v2-rider-identity",
            status="PICKED_UP",
            payment_status="succeeded",
            assigned_rider_id=rider_a.id,
        )
        session.add(order)
        await session.commit()

        rider_b_actor = CurrentUser(
            rider_b_user.id, "rider", "Rider B", {"rid": rider_b.id, "actor": "rider"}
        )
        with pytest.raises(HTTPException) as exc:
            await transition(order, "DELIVERED", rider_b_actor, session)
        assert exc.value.status_code == 403
        assert exc.value.detail["code"] == "FORBIDDEN"
        assert order.status == "PICKED_UP"


@pytest.mark.asyncio
async def test_restaurant_can_mark_assigned_order_picked_up(test_db):
    async with test_db() as session:
        customer = User(
            email="v2-cust2@example.com", password_hash="x", role="customer", name="Customer"
        )
        rest_user = User(
            email="v2-rest2@example.com", password_hash="x", role="restaurant", name="Restaurant"
        )
        rider_user = User(
            email="v2-rid-c@example.com", password_hash="x", role="rider", name="Rider"
        )
        session.add_all([customer, rest_user, rider_user])
        await session.flush()
        restaurant = Restaurant(user_id=rest_user.id, name="Rest2", lat=12.9, lng=77.6)
        rider = Rider(user_id=rider_user.id, capacity=2, active_load=1, status="online")
        session.add_all([restaurant, rider])
        await session.flush()
        order = Order(
            customer_id=customer.id,
            restaurant_id=restaurant.id,
            delivery_lat=12.9,
            delivery_lng=77.6,
            total=100,
            idempotency_key="v2-restaurant-pickup",
            status="READY",
            payment_status="succeeded",
            assigned_rider_id=rider.id,
        )
        session.add(order)
        await session.commit()

        restaurant_actor = CurrentUser(
            rest_user.id, "restaurant", "Restaurant", {"rest_id": restaurant.id}
        )
        await transition(order, "PICKED_UP", restaurant_actor, session)
        assert order.status == "PICKED_UP"


@pytest.mark.asyncio
async def test_webhook_rejects_amount_mismatch_and_non_integer_amounts(test_db, monkeypatch):
    monkeypatch.setenv("WEBHOOK_SECRET", "whsec_aiopen_r2_test")
    get_settings.cache_clear()
    app = create_app()

    async def override_db():
        async with test_db() as session:
            yield session

    app.dependency_overrides[get_db] = override_db

    async with test_db() as session:
        customer = User(
            email="v2-pay-c@example.com", password_hash="x", role="customer", name="Customer"
        )
        rest_user = User(
            email="v2-pay-r@example.com", password_hash="x", role="restaurant", name="Restaurant"
        )
        session.add_all([customer, rest_user])
        await session.flush()
        restaurant = Restaurant(user_id=rest_user.id, name="Rest", lat=12.9, lng=77.6)
        session.add(restaurant)
        await session.flush()
        order = Order(
            customer_id=customer.id,
            restaurant_id=restaurant.id,
            delivery_lat=12.9,
            delivery_lng=77.6,
            total=500,
            idempotency_key="v2-payment-amount",
            status="PLACED",
            payment_status="pending",
        )
        session.add(order)
        await session.commit()
        order_id = order.id

    transport = ASGITransport(app=app, raise_app_exceptions=False)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        mismatch_body = {
            "id": "evt-v2-mismatch",
            "type": "payment.succeeded",
            "data": {"order_id": order_id, "amount": 499},
        }
        raw, signature = _signed_body("whsec_aiopen_r2_test", int(time.time()), mismatch_body)
        mismatch = await client.post(
            "/api/payments/webhook", content=raw, headers={"X-Signature": signature}
        )
        assert mismatch.status_code == 400, mismatch.text
        assert mismatch.json()["error"]["code"] == "PAYMENT_AMOUNT_MISMATCH"

        for index, bad_amount in enumerate(["abc", "500", 500.0, True, None]):
            bad_body = {
                "id": f"evt-v2-invalid-{index}",
                "type": "payment.succeeded",
                "data": {"order_id": order_id, "amount": bad_amount},
            }
            raw, signature = _signed_body("whsec_aiopen_r2_test", int(time.time()), bad_body)
            invalid = await client.post(
                "/api/payments/webhook", content=raw, headers={"X-Signature": signature}
            )
            assert invalid.status_code == 400, invalid.text
            assert invalid.json()["error"]["code"] == "VALIDATION_ERROR"

    async with test_db() as session:
        stored_order = await session.scalar(select(Order).where(Order.id == order_id))
        assert stored_order.payment_status == "pending"

        rejected = await session.scalar(
            select(Payment).where(Payment.provider_event_id == "evt-v2-mismatch")
        )
        assert rejected is not None
        assert rejected.status == "rejected"
        assert rejected.amount == 499
        assert rejected.order_id == order_id

        invalid_count = await session.scalar(
            select(Payment).where(Payment.provider_event_id.like("evt-v2-invalid-%"))
        )
        assert invalid_count is None


@pytest.mark.asyncio
async def test_eval_actors_seed_redis_geo_for_dispatch_without_pings(test_db, monkeypatch):
    monkeypatch.setenv("EVAL_ENABLED", "true")
    get_settings.cache_clear()
    fake_redis = _FakeGeoRedis()
    monkeypatch.setattr("app.redis.get_client", lambda: fake_redis)

    app = create_app()

    async def override_db():
        async with test_db() as session:
            yield session

    app.dependency_overrides[get_db] = override_db

    near = {"lat": 12.9716, "lng": 77.5946}
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post(
            "/api/eval/actors",
            json={
                "riders": 2,
                "restaurants": 1,
                "customers": 1,
                "near": near,
                "rider_capacity": 2,
            },
        )
    assert response.status_code == 200, response.text
    body = response.json()
    rider_ids = [rider["id"] for rider in body["riders"]]
    assert set(fake_redis.geo) == set(rider_ids)
    for rider in body["riders"]:
        assert fake_redis.values[f"rider:{rider['id']}:alive"] == 1
        assert fake_redis.values[f"rider:{rider['id']}:lastseen:{rider['id']}"]

    nearest = await nearest_rider(fake_redis, near["lng"], near["lat"], radii=(3,))
    assert set(nearest) == set(rider_ids)

    async with test_db() as session:
        order = Order(
            customer_id=body["customers"][0]["id"],
            restaurant_id=body["restaurants"][0]["id"],
            delivery_lat=near["lat"],
            delivery_lng=near["lng"],
            total=100,
            idempotency_key="v2-eval-dispatch",
            status="READY",
            payment_status="succeeded",
        )
        session.add(order)
        await session.flush()
        job = Job(
            type="dispatch",
            payload={
                "order_id": order.id,
                "radius_idx": 0,
                "exclude": [],
                "attempts": 0,
                "first_attempt_at": datetime.now(UTC).isoformat(),
            },
            run_at=datetime.now(UTC),
        )
        session.add(job)
        await session.commit()
        order_id = order.id
        restaurant = await session.scalar(
            select(Restaurant).where(Restaurant.id == body["restaurants"][0]["id"])
        )
        riders = (await session.scalars(select(Rider))).all()
        expected = min(
            riders,
            key=lambda rider: haversine_m(
                float(rider.last_lat),
                float(rider.last_lng),
                float(restaurant.lat),
                float(restaurant.lng),
            ),
        )

        await handle_dispatch(job, session)
        offer = await session.scalar(select(Offer).where(Offer.order_id == order_id))
        assert offer is not None
        assert offer.rider_id == expected.id


@pytest.mark.asyncio
async def test_eval_actors_commit_failure_does_not_mint_tokens(test_db, monkeypatch):
    monkeypatch.setenv("EVAL_ENABLED", "true")
    get_settings.cache_clear()
    calls = []
    original_encode = eval_module.encode_jwt

    def spy_encode(**kwargs):
        calls.append(kwargs)
        return original_encode(**kwargs)

    monkeypatch.setattr(eval_module, "encode_jwt", spy_encode)

    class _FailingCommitSession:
        def __init__(self, inner):
            self.inner = inner

        def add(self, instance):
            return self.inner.add(instance)

        def add_all(self, instances):
            return self.inner.add_all(instances)

        async def commit(self):
            raise RuntimeError("commit failed")

    payload = EvalActorsRequest(
        riders=1,
        restaurants=1,
        customers=1,
        near=NearPoint(lat=12.9, lng=77.6),
        rider_capacity=2,
    )
    async with test_db() as session:
        with pytest.raises(RuntimeError):
            await eval_module.create_eval_actors(payload, _FailingCommitSession(session))
    assert calls == []


@pytest.mark.asyncio
async def test_dispatch_db_fallback_sorted_by_haversine_before_capacity(test_db, monkeypatch):
    async with test_db() as session:
        customer = User(
            email="v2-disp-c@example.com", password_hash="x", role="customer", name="Customer"
        )
        rest_user = User(
            email="v2-disp-r@example.com", password_hash="x", role="restaurant", name="Restaurant"
        )
        far_user = User(
            email="v2-disp-far@example.com", password_hash="x", role="rider", name="Far"
        )
        near_full_user = User(
            email="v2-disp-near@example.com", password_hash="x", role="rider", name="NearFull"
        )
        mid_user = User(
            email="v2-disp-mid@example.com", password_hash="x", role="rider", name="Mid"
        )
        session.add_all([customer, rest_user, far_user, near_full_user, mid_user])
        await session.flush()
        restaurant = Restaurant(user_id=rest_user.id, name="Rest", lat=12.9716, lng=77.5946)
        now = datetime.now(UTC)
        far = Rider(
            user_id=far_user.id,
            capacity=2,
            active_load=0,
            status="online",
            last_seen_at=now,
            last_lat=13.05,
            last_lng=77.65,
        )
        near_full = Rider(
            user_id=near_full_user.id,
            capacity=1,
            active_load=1,
            status="online",
            last_seen_at=now,
            last_lat=12.9717,
            last_lng=77.5947,
        )
        mid = Rider(
            user_id=mid_user.id,
            capacity=2,
            active_load=0,
            status="online",
            last_seen_at=now,
            last_lat=12.99,
            last_lng=77.61,
        )
        session.add_all([restaurant, far, near_full, mid])
        await session.flush()
        order = Order(
            customer_id=customer.id,
            restaurant_id=restaurant.id,
            delivery_lat=12.9716,
            delivery_lng=77.5946,
            total=100,
            idempotency_key="v2-fallback-order",
            status="READY",
            payment_status="succeeded",
        )
        session.add(order)
        await session.flush()
        job = Job(
            type="dispatch",
            payload={
                "order_id": order.id,
                "radius_idx": 0,
                "exclude": [],
                "attempts": 0,
                "first_attempt_at": now.isoformat(),
            },
            run_at=now,
        )
        session.add(job)
        await session.commit()
        order_id = order.id
        mid_id = mid.id

        async def fake_nearest(*args, **kwargs):
            return []

        monkeypatch.setattr("app.services.locations.nearest_rider", fake_nearest)
        monkeypatch.setattr("app.redis.get_client", lambda: _NoRedis())

        await handle_dispatch(job, session)
        offer = await session.scalar(select(Offer).where(Offer.order_id == order_id))
        assert offer is not None
        assert offer.rider_id == mid_id
