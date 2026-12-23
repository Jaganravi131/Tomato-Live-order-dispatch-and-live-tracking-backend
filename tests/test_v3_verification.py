"""Prove-first tests for V3 verification fixes."""

from datetime import UTC, datetime, timedelta

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import select

from app.core.security import encode_jwt
from app.db import get_db
from app.main import create_app
from app.models.auth import Restaurant, User
from app.models.orders import Job, Order, OrderEvent
from app.services.ai_tools import Caller
from app.services.dispatch import run_job_once
from app.services.groq import GroqUnavailable
from app.services.support import answer_question


def _aware(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value


async def _seed_support_order(
    test_db,
    *,
    status: str = "READY",
    delay_minutes: int = 30,
    order_key: str = "v3-support-order",
    created_at: datetime | None = None,
):
    async with test_db() as session:
        customer = User(
            email=f"v3-cust-{order_key}@example.com",
            password_hash="x",
            role="customer",
            name="Customer",
        )
        other = User(
            email=f"v3-other-{order_key}@example.com",
            password_hash="x",
            role="customer",
            name="Other",
        )
        restaurant_user = User(
            email=f"v3-rest-{order_key}@example.com",
            password_hash="x",
            role="restaurant",
            name="Restaurant",
        )
        session.add_all([customer, other, restaurant_user])
        await session.flush()
        restaurant = Restaurant(
            user_id=restaurant_user.id, name="R", lat=12.9, lng=77.6, prep_minutes=10
        )
        session.add(restaurant)
        await session.flush()

        now = datetime.now(UTC)
        created = created_at or (now - timedelta(minutes=delay_minutes))
        order = Order(
            customer_id=customer.id,
            restaurant_id=restaurant.id,
            delivery_lat=13.0,
            delivery_lng=77.7,
            status=status,
            total=49900,
            payment_status="succeeded",
            idempotency_key=order_key,
            created_at=created,
        )
        session.add(order)
        await session.flush()

        accepted_at = created + timedelta(seconds=60)
        ready_at = accepted_at + timedelta(minutes=25)
        session.add_all(
            [
                OrderEvent(
                    order_id=order.id,
                    from_status=None,
                    to_status="PLACED",
                    actor_role="customer",
                    actor_id=customer.id,
                    at=created,
                    meta={},
                ),
                OrderEvent(
                    order_id=order.id,
                    from_status="PLACED",
                    to_status="ACCEPTED",
                    actor_role="restaurant",
                    actor_id=restaurant_user.id,
                    at=accepted_at,
                    meta={},
                ),
                OrderEvent(
                    order_id=order.id,
                    from_status="ACCEPTED",
                    to_status="READY",
                    actor_role="restaurant",
                    actor_id=restaurant_user.id,
                    at=ready_at,
                    meta={},
                ),
            ]
        )
        await session.commit()
        return customer.id, other.id, order.id


@pytest.mark.asyncio
async def test_transient_job_exception_retries_with_backoff_then_fails(test_db, monkeypatch):
    async def failing_handler(job, session):
        raise RuntimeError("transient boom")

    monkeypatch.setattr("app.services.dispatch.handle_dispatch", failing_handler)

    async with test_db() as session:
        job = Job(
            type="dispatch",
            payload={"order_id": "missing-order"},
            run_at=datetime.now(UTC) - timedelta(seconds=5),
            status="pending",
            attempts=0,
        )
        session.add(job)
        await session.commit()
        job_id = job.id

    before = datetime.now(UTC)
    assert await run_job_once(session_factory=test_db) is False

    async with test_db() as session:
        stored = await session.scalar(select(Job).where(Job.id == job_id))
        assert stored.status == "pending"
        assert stored.attempts == 1
        assert "transient boom" in (stored.last_error or "")
        assert stored.locked_at is None
        delay_seconds = (_aware(stored.run_at) - before).total_seconds()
        assert 1.0 <= delay_seconds <= 5.0

        stored.attempts = 4
        stored.run_at = datetime.now(UTC) - timedelta(seconds=5)
        await session.commit()

    assert await run_job_once(session_factory=test_db) is False

    async with test_db() as session:
        stored = await session.scalar(select(Job).where(Job.id == job_id))
        assert stored.status == "failed"
        assert stored.attempts == 5
        assert "transient boom" in (stored.last_error or "")


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["READY", "PICKED_UP"])
async def test_why_late_midflight_uses_rule_based_classifier(test_db, monkeypatch, status):
    customer_id, _, order_id = await _seed_support_order(test_db, status=status)

    async def unavailable(*args, **kwargs):
        raise GroqUnavailable("disabled in test")

    monkeypatch.setattr("app.services.support.chat_completion", unavailable)

    async with test_db() as session:
        result = await answer_question(
            session,
            Caller(user_id=customer_id, role="customer"),
            "Why is my order late?",
            order_id=order_id,
        )

    assert result.get("delay_reason") == "KITCHEN_DELAY"
    assert "KITCHEN_DELAY" in result["answer"]
    assert status in result["answer"]


@pytest.mark.asyncio
async def test_support_without_order_id_uses_latest_order(test_db, monkeypatch):
    customer_id, _, old_order_id = await _seed_support_order(
        test_db,
        status="DELIVERED",
        order_key="v3-old-order",
        created_at=datetime.now(UTC) - timedelta(hours=2),
    )
    async with test_db() as session:
        customer = await session.scalar(select(User).where(User.id == customer_id))
        restaurant = await session.scalar(select(Restaurant).where(Restaurant.name == "R"))
        latest = Order(
            customer_id=customer.id,
            restaurant_id=restaurant.id,
            delivery_lat=13.0,
            delivery_lng=77.7,
            status="READY",
            total=12300,
            payment_status="succeeded",
            idempotency_key="v3-latest-order",
            created_at=datetime.now(UTC) - timedelta(minutes=5),
        )
        session.add(latest)
        await session.commit()
        latest_id = latest.id

    async def unavailable(*args, **kwargs):
        raise GroqUnavailable("disabled in test")

    monkeypatch.setattr("app.services.support.chat_completion", unavailable)

    async with test_db() as session:
        result = await answer_question(
            session,
            Caller(user_id=customer_id, role="customer"),
            "Where is my order?",
            order_id=None,
        )

    assert latest_id in result["answer"]
    assert old_order_id not in result["answer"]
    assert "READY" in result["answer"]


@pytest.mark.asyncio
async def test_llm_content_without_tool_calls_is_discarded(test_db, monkeypatch):
    customer_id, _, order_id = await _seed_support_order(test_db)
    calls = {"n": 0}

    async def ungrounded_chat(messages, *, tools=None, temperature=0.2):
        calls["n"] += 1
        return {
            "role": "assistant",
            "content": "Your order is DELIVERED with free dessert!",
        }

    monkeypatch.setattr("app.services.support.chat_completion", ungrounded_chat)

    async with test_db() as session:
        result = await answer_question(
            session,
            Caller(user_id=customer_id, role="customer"),
            "Where is my order?",
            order_id=order_id,
        )

    assert calls["n"] == 1
    assert "DELIVERED" not in result["answer"]
    assert "free dessert" not in result["answer"]
    assert "READY" in result["answer"]
    assert "get_order" in result["tools_used"]


@pytest.mark.asyncio
async def test_order_creation_writes_initial_placed_event(test_db):
    app = create_app()

    async def override_db():
        async with test_db() as session:
            yield session

    app.dependency_overrides[get_db] = override_db

    async with test_db() as session:
        customer = User(
            email="v3-order-customer@example.com",
            password_hash="x",
            role="customer",
            name="Customer",
        )
        restaurant_user = User(
            email="v3-order-rest@example.com",
            password_hash="x",
            role="restaurant",
            name="Restaurant",
        )
        session.add_all([customer, restaurant_user])
        await session.flush()
        restaurant = Restaurant(user_id=restaurant_user.id, name="V3 Rest", lat=12.9, lng=77.6)
        session.add(restaurant)
        await session.commit()
        customer_id = customer.id
        restaurant_id = restaurant.id

    token = encode_jwt(user_id=customer_id, role="customer", name="Customer")
    headers = {"Authorization": f"Bearer {token}", "Idempotency-Key": "v3-order-key"}
    payload = {
        "restaurant_id": restaurant_id,
        "delivery_lat": 13.0,
        "delivery_lng": 77.7,
        "total": 25000,
    }
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post("/api/orders", headers=headers, json=payload)
        assert response.status_code == 201, response.text
        order_id = response.json()["id"]

        replay = await client.post("/api/orders", headers=headers, json=payload)
        assert replay.status_code in {200, 201}
        assert replay.headers.get("Idempotent-Replayed") == "true"

    async with test_db() as session:
        events = (
            await session.scalars(
                select(OrderEvent).where(OrderEvent.order_id == order_id).order_by(OrderEvent.at)
            )
        ).all()
        assert len(events) == 1
        assert events[0].from_status is None
        assert events[0].to_status == "PLACED"
        assert events[0].actor_role == "customer"
        assert events[0].actor_id == customer_id


@pytest.mark.asyncio
async def test_admin_cannot_create_order_through_customer_endpoint(test_db):
    app = create_app()

    async def override_db():
        async with test_db() as session:
            yield session

    app.dependency_overrides[get_db] = override_db

    async with test_db() as session:
        admin = User(email="v3-admin@example.com", password_hash="x", role="admin", name="Admin")
        restaurant_user = User(
            email="v3-admin-rest@example.com",
            password_hash="x",
            role="restaurant",
            name="Restaurant",
        )
        session.add_all([admin, restaurant_user])
        await session.flush()
        restaurant = Restaurant(user_id=restaurant_user.id, name="Admin Rest", lat=12.9, lng=77.6)
        session.add(restaurant)
        await session.commit()
        admin_id = admin.id
        restaurant_id = restaurant.id

    token = encode_jwt(user_id=admin_id, role="admin", name="Admin")
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post(
            "/api/orders",
            headers={
                "Authorization": f"Bearer {token}",
                "Idempotency-Key": "v3-admin-order",
            },
            json={
                "restaurant_id": restaurant_id,
                "delivery_lat": 13.0,
                "delivery_lng": 77.7,
                "total": 100,
            },
        )

    assert response.status_code == 403, response.text
    assert response.json()["error"]["code"] == "FORBIDDEN"
