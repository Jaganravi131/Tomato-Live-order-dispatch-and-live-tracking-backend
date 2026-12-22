from datetime import UTC, datetime, timedelta

import pytest
from httpx import ASGITransport, AsyncClient

from app.core.config import get_settings
from app.core.security import decode_jwt
from app.db import get_db
from app.main import create_app
from app.models.auth import Restaurant, Rider, User
from app.models.orders import Offer, Order


def _client(test_db):
    app = create_app()

    async def override_db():
        async with test_db() as session:
            yield session

    app.dependency_overrides[get_db] = override_db
    return app


@pytest.mark.asyncio
async def test_eval_actors_exact_contract_shape(test_db, monkeypatch):
    monkeypatch.setenv("EVAL_ENABLED", "true")
    get_settings.cache_clear()
    app = _client(test_db)

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post(
            "/api/eval/actors",
            json={
                "riders": 2,
                "restaurants": 1,
                "customers": 1,
                "near": {"lat": 12.9716, "lng": 77.5946},
                "rider_capacity": 3,
            },
        )

    assert response.status_code == 200, response.text
    body = response.json()
    assert set(body.keys()) == {"riders", "restaurants", "customers"}
    assert len(body["riders"]) == 2
    assert len(body["restaurants"]) == 1
    assert len(body["customers"]) == 1

    for rider in body["riders"]:
        assert set(rider.keys()) == {"id", "token", "capacity"}
        assert rider["capacity"] == 3
        claims = decode_jwt(rider["token"])
        assert claims["role"] == "rider"
        assert claims["rid"] == rider["id"]
        assert claims["actor"] == "rider"
        ttl = claims["exp"] - claims["iat"]
        assert 47 * 3600 <= ttl <= 48 * 3600 + 5

    for restaurant in body["restaurants"]:
        assert set(restaurant.keys()) == {"id", "token"}
        claims = decode_jwt(restaurant["token"])
        assert claims["role"] == "restaurant"
        assert claims["rest_id"] == restaurant["id"]
        assert claims["actor"] == "restaurant"

    for customer in body["customers"]:
        assert set(customer.keys()) == {"id", "token"}
        claims = decode_jwt(customer["token"])
        assert claims["role"] == "customer"
        assert claims["sub"] == customer["id"]
        assert claims["cust_id"] == customer["id"]
        assert claims["actor"] == "customer"


@pytest.mark.asyncio
async def test_eval_actors_disabled_returns_404_envelope(test_db, monkeypatch):
    monkeypatch.setenv("EVAL_ENABLED", "false")
    get_settings.cache_clear()
    app = _client(test_db)

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post(
            "/api/eval/actors",
            json={
                "riders": 1,
                "restaurants": 0,
                "customers": 1,
                "near": {"lat": 12.9, "lng": 77.6},
                "rider_capacity": 2,
            },
        )

    assert response.status_code == 404
    assert response.json()["error"]["code"] == "EVAL_DISABLED"


@pytest.mark.asyncio
async def test_rider_offers_endpoint_exact_shape_pending_only(test_db):
    async with test_db() as session:
        customer = User(email="hook-c@example.com", password_hash="x", role="customer", name="C")
        rest_user = User(email="hook-r@example.com", password_hash="x", role="restaurant", name="R")
        rider_user = User(email="hook-d@example.com", password_hash="x", role="rider", name="D")
        session.add_all([customer, rest_user, rider_user])
        await session.flush()
        restaurant = Restaurant(user_id=rest_user.id, name="R", lat=12.9, lng=77.6)
        rider = Rider(user_id=rider_user.id, capacity=2, active_load=0, status="online")
        session.add_all([restaurant, rider])
        await session.flush()
        order = Order(
            customer_id=customer.id,
            restaurant_id=restaurant.id,
            delivery_lat=12.9,
            delivery_lng=77.6,
            status="READY",
            total=100,
            payment_status="succeeded",
            idempotency_key="hook-order",
        )
        session.add(order)
        await session.flush()
        pending = Offer(
            order_id=order.id,
            rider_id=rider.id,
            status="pending",
            expires_at=datetime.now(UTC) + timedelta(minutes=5),
        )
        expired = Offer(
            order_id=order.id,
            rider_id=rider.id,
            status="expired",
            expires_at=datetime.now(UTC) - timedelta(minutes=5),
        )
        session.add_all([pending, expired])
        await session.commit()
        rider_id = rider.id
        pending_id = pending.id
        order_id = order.id

    from app.core.security import encode_jwt

    token = encode_jwt(user_id=rider_user.id, role="rider", name="D", rid=rider_id)
    app = _client(test_db)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get(
            f"/api/riders/{rider_id}/offers", headers={"Authorization": f"Bearer {token}"}
        )

    assert response.status_code == 200
    body = response.json()
    assert body == {"offers": [{"offer_id": pending_id, "order_id": order_id}]}


@pytest.mark.asyncio
async def test_openapi_marks_idempotency_key_required_and_has_summaries(test_db):
    app = create_app()
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get("/api/openapi.json")

    assert response.status_code == 200
    schema = response.json()
    post_order = schema["paths"]["/api/orders"]["post"]
    header = next(
        item
        for item in post_order["parameters"]
        if item["in"] == "header" and item["name"] == "Idempotency-Key"
    )
    assert header["required"] is True

    for path, methods in schema["paths"].items():
        for method, operation in methods.items():
            if method not in {"get", "post", "put", "patch", "delete"}:
                continue
            assert operation.get("summary"), f"missing summary on {method} {path}"
            assert operation.get("description"), f"missing description on {method} {path}"
