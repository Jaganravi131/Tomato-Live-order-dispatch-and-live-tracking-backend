import asyncio

import pytest
from httpx import ASGITransport, AsyncClient

from app.core.security import encode_jwt
from app.db import get_db
from app.main import create_app
from app.models.auth import Restaurant, User


@pytest.mark.asyncio
async def test_concurrent_identical_order_create(test_db):
    app = create_app()

    async def override_db():
        async with test_db() as session:
            yield session

    app.dependency_overrides[get_db] = override_db

    async with test_db() as setup:
        customer = User(
            email="customer@example.com", password_hash="unused", role="customer", name="Customer"
        )
        restaurant_user = User(
            email="restaurant@example.com",
            password_hash="unused",
            role="restaurant",
            name="Restaurant",
        )
        setup.add_all([customer, restaurant_user])
        await setup.flush()
        restaurant = Restaurant(user_id=restaurant_user.id, name="Rest", lat=12.9, lng=77.6)
        setup.add(restaurant)
        await setup.commit()
        customer_id = customer.id
        restaurant_id = restaurant.id

    token = encode_jwt(user_id=customer_id, role="customer", name="Customer")

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        payload = {
            "restaurant_id": restaurant_id,
            "delivery_lat": 12.9,
            "delivery_lng": 77.6,
            "total": 500,
        }

        async def create():
            return await client.post(
                "/api/orders",
                headers={"Authorization": f"Bearer {token}", "Idempotency-Key": "same-key"},
                json=payload,
            )

        responses = await asyncio.gather(*[create() for _ in range(20)])

    successes = [response for response in responses if response.status_code in {201, 200}]
    assert len(successes) == 20

    async with test_db() as session:
        from sqlalchemy import func, select

        from app.models.orders import Order

        count = await session.scalar(select(func.count()).select_from(Order))
        assert count == 1


@pytest.mark.asyncio
async def test_idempotency_payload_mismatch(test_db):
    app = create_app()

    async def override_db():
        async with test_db() as session:
            yield session

    app.dependency_overrides[get_db] = override_db

    async with test_db() as setup:
        customer = User(
            email="customer2@example.com", password_hash="unused", role="customer", name="Customer"
        )
        restaurant_user = User(
            email="restaurant2@example.com",
            password_hash="unused",
            role="restaurant",
            name="Restaurant",
        )
        setup.add_all([customer, restaurant_user])
        await setup.flush()
        restaurant = Restaurant(user_id=restaurant_user.id, name="Rest", lat=12.9, lng=77.6)
        setup.add(restaurant)
        await setup.commit()
        token = encode_jwt(user_id=customer.id, role="customer", name="Customer")
        restaurant_id = restaurant.id

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        headers = {"Authorization": f"Bearer {token}", "Idempotency-Key": "conflict-key"}
        first = await client.post(
            "/api/orders",
            headers=headers,
            json={
                "restaurant_id": restaurant_id,
                "delivery_lat": 12.9,
                "delivery_lng": 77.6,
                "total": 500,
            },
        )
        second = await client.post(
            "/api/orders",
            headers=headers,
            json={
                "restaurant_id": restaurant_id,
                "delivery_lat": 12.9,
                "delivery_lng": 77.6,
                "total": 600,
            },
        )

    assert first.status_code == 201
    assert second.status_code == 409
    assert second.json()["error"]["code"] == "IDEMPOTENCY_CONFLICT"
