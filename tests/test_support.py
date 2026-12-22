import json
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import select

from app.models.auth import Restaurant, Rider, User
from app.models.orders import Order, OrderEvent
from app.services.ai_tools import Caller, ToolError, execute_tool
from app.services.delay import DELAY_REASONS, classify_timeline, coerce_llm_reason
from app.services.support import answer_question


async def _seed_order(test_db):
    async with test_db() as session:
        customer = User(
            email="support-customer@example.com",
            password_hash="x",
            role="customer",
            name="Customer",
        )
        other = User(
            email="support-other@example.com", password_hash="x", role="customer", name="Other"
        )
        restaurant_user = User(
            email="support-rest@example.com",
            password_hash="x",
            role="restaurant",
            name="Restaurant",
        )
        rider_user = User(
            email="support-rider@example.com", password_hash="x", role="rider", name="Rider"
        )
        session.add_all([customer, other, restaurant_user, rider_user])
        await session.flush()
        restaurant = Restaurant(
            user_id=restaurant_user.id, name="R", lat=12.9, lng=77.6, prep_minutes=10
        )
        rider = Rider(user_id=rider_user.id, capacity=2, active_load=1, status="online")
        session.add_all([restaurant, rider])
        await session.flush()
        order = Order(
            customer_id=customer.id,
            restaurant_id=restaurant.id,
            delivery_lat=13.0,
            delivery_lng=77.7,
            status="READY",
            total=49900,
            payment_status="succeeded",
            idempotency_key="support-order",
            assigned_rider_id=rider.id,
        )
        session.add(order)
        await session.flush()
        session.add(
            OrderEvent(
                order_id=order.id,
                from_status="ACCEPTED",
                to_status="READY",
                actor_role="restaurant",
                actor_id=restaurant_user.id,
                at=datetime.now(UTC) - timedelta(minutes=2),
                meta={},
            )
        )
        await session.commit()
        return customer.id, other.id, order.id


@pytest.mark.asyncio
async def test_grounded_answer_uses_real_status(test_db, monkeypatch):
    customer_id, _, order_id = await _seed_order(test_db)

    calls = {"n": 0}

    async def fake_chat(messages, *, tools=None, temperature=0.2):
        calls["n"] += 1
        if calls["n"] == 1:
            return {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": "call-1",
                        "type": "function",
                        "function": {
                            "name": "get_order",
                            "arguments": json.dumps({"order_id": order_id}),
                        },
                    }
                ],
            }
        return {"role": "assistant", "content": "Your order is currently READY."}

    monkeypatch.setattr("app.services.support.chat_completion", fake_chat)

    async with test_db() as session:
        result = await answer_question(
            session,
            Caller(user_id=customer_id, role="customer"),
            "What is my order status?",
            order_id=order_id,
        )

    assert "READY" in result["answer"]
    assert result["tools_used"] == ["get_order"]


@pytest.mark.asyncio
async def test_unknown_order_abstains(test_db, monkeypatch):
    customer_id, other_id, _ = await _seed_order(test_db)

    async with test_db() as session:
        foreign_order = Order(
            customer_id=other_id,
            restaurant_id=(
                await session.scalar(select(Restaurant).where(Restaurant.name == "R"))
            ).id,
            delivery_lat=13.0,
            delivery_lng=77.7,
            status="PLACED",
            total=100,
            payment_status="pending",
            idempotency_key="foreign-order",
        )
        session.add(foreign_order)
        await session.commit()
        foreign_id = foreign_order.id

    async def fake_chat(messages, *, tools=None, temperature=0.2):
        return {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "call-x",
                    "type": "function",
                    "function": {
                        "name": "get_order",
                        "arguments": json.dumps({"order_id": foreign_id}),
                    },
                }
            ],
        }

    monkeypatch.setattr("app.services.support.chat_completion", fake_chat)

    async with test_db() as session:
        result = await answer_question(
            session,
            Caller(user_id=customer_id, role="customer"),
            "Where is order " + foreign_id,
            order_id=foreign_id,
        )

    assert "could not find" in result["answer"].lower()
    assert foreign_id not in result["answer"]


@pytest.mark.asyncio
async def test_fallback_works_without_groq_key(test_db, monkeypatch):
    customer_id, _, order_id = await _seed_order(test_db)
    monkeypatch.delenv("GROQ_API_KEY", raising=False)
    monkeypatch.setattr(
        "app.services.groq.get_settings", lambda: type("S", (), {"groq_api_key": None})()
    )

    async with test_db() as session:
        result = await answer_question(
            session,
            Caller(user_id=customer_id, role="customer"),
            "What is my order status?",
            order_id=order_id,
        )

    assert "READY" in result["answer"]
    assert "get_order" in result["tools_used"]


def test_enum_validator_rejects_junk():
    assert coerce_llm_reason("traffic_jam", "NONE") == "NONE"
    assert coerce_llm_reason("KITCHEN_DELAY", "NONE") == "KITCHEN_DELAY"
    assert coerce_llm_reason(None, "NONE") == "NONE"
    assert coerce_llm_reason("TRAFFIC_OR_DISTANCE.", "NONE") == "TRAFFIC_OR_DISTANCE"
    for value in DELAY_REASONS:
        assert coerce_llm_reason(value, "NONE") == value


@pytest.mark.asyncio
async def test_tool_scoping_blocks_foreign_order(test_db):
    customer_id, other_id, order_id = await _seed_order(test_db)

    async with test_db() as session:
        with pytest.raises(ToolError):
            await execute_tool(
                session,
                Caller(user_id=other_id, role="customer"),
                "get_order",
                {"order_id": order_id},
            )

        result = await execute_tool(
            session,
            Caller(user_id=customer_id, role="customer"),
            "get_order",
            {"order_id": order_id},
        )
    assert result["status"] == "READY"


def test_rule_based_classification_flags_kitchen_delay():
    now = datetime.now(UTC)
    timeline = {
        "prep_minutes": 10,
        "expired_offers": 0,
        "marks": {
            "placed_at": now,
            "paid_at": now + timedelta(seconds=5),
            "accepted_at": now + timedelta(seconds=30),
            "ready_at": now + timedelta(seconds=30 + 1500),
            "assigned_at": now + timedelta(seconds=30 + 1560),
            "picked_up_at": now + timedelta(seconds=30 + 1600),
            "delivered_at": now + timedelta(seconds=30 + 2000),
        },
    }
    reason, durations = classify_timeline(timeline)
    assert reason == "KITCHEN_DELAY"
    assert durations["kitchen_seconds"] == 1500


@pytest.mark.asyncio
async def test_classify_job_writes_delay_reason_without_llm(test_db, monkeypatch):
    from app.models.orders import Job
    from app.services.dispatch import run_job_once
    from app.services.groq import GroqUnavailable

    async def unavailable(*args, **kwargs):
        raise GroqUnavailable("disabled in test")

    monkeypatch.setattr("app.services.delay.chat_completion", unavailable)

    customer_id, _, order_id = await _seed_order(test_db)
    async with test_db() as session:
        session.add(Job(type="classify", payload={"order_id": order_id}, run_at=datetime.now(UTC)))
        await session.commit()

    assert await run_job_once(session_factory=test_db) is True

    async with test_db() as session:
        order = await session.scalar(select(Order).where(Order.id == order_id))
        assert order.delay_reason in DELAY_REASONS
        assert order.delay_reason == "NONE"


@pytest.mark.asyncio
async def test_support_endpoint_returns_answer(test_db, monkeypatch):
    from app.api.support import ask_support
    from app.core.deps import CurrentUser
    from app.schemas.support import SupportQuestion

    customer_id, _, order_id = await _seed_order(test_db)

    async def unavailable(*args, **kwargs):
        raise RuntimeError("groq disabled in test")

    monkeypatch.setattr("app.services.support.chat_completion", unavailable)

    async with test_db() as session:
        result = await ask_support(
            SupportQuestion(question="Where is my order?", order_id=order_id),
            CurrentUser(user_id=customer_id, role="customer", name="Customer", claims={}),
            session,
        )

    assert result.answer
    assert result.tools_used


def test_rule_based_classification_flags_no_rider():
    now = datetime.now(UTC)
    timeline = {
        "prep_minutes": 10,
        "expired_offers": 0,
        "marks": {
            "placed_at": now,
            "paid_at": now + timedelta(seconds=5),
            "accepted_at": now + timedelta(seconds=30),
            "ready_at": now + timedelta(seconds=400),
            "assigned_at": now + timedelta(seconds=900),
            "picked_up_at": None,
            "delivered_at": None,
        },
    }
    reason, _ = classify_timeline(timeline)
    assert reason == "NO_RIDER_AVAILABLE"
