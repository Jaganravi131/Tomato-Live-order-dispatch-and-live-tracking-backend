"""Delay classification: rule-based stage durations, optionally confirmed by LLM.

The rule-based result is authoritative. The LLM may only echo a member of the
closed enum; anything else is discarded.
"""

import logging
from datetime import UTC, datetime

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.auth import Restaurant
from app.models.orders import Assignment, Offer, Order, OrderEvent, Payment
from app.services.groq import GroqUnavailable, chat_completion

logger = logging.getLogger("tomato.delay")

DELAY_REASONS = (
    "NONE",
    "PAYMENT_DELAY",
    "RESTAURANT_ACCEPT_DELAY",
    "KITCHEN_DELAY",
    "NO_RIDER_AVAILABLE",
    "RIDER_ACCEPT_TIMEOUT",
    "TRAFFIC_OR_DISTANCE",
)

PAYMENT_SLOW_SECONDS = 60
RESTAURANT_ACCEPT_SLOW_SECONDS = 120
KITCHEN_SLACK_SECONDS = 300
NO_RIDER_SLOW_SECONDS = 180
PICKUP_SLOW_SECONDS = 600
EXPIRED_OFFER_LIMIT = 2


def is_valid_delay_reason(value: str | None) -> bool:
    return isinstance(value, str) and value in DELAY_REASONS


def _seconds(start: datetime | None, end: datetime | None) -> float | None:
    if start is None or end is None:
        return None
    if start.tzinfo is None:
        start = start.replace(tzinfo=UTC)
    if end.tzinfo is None:
        end = end.replace(tzinfo=UTC)
    return max(0.0, (end - start).total_seconds())


async def build_timeline(session: AsyncSession, order: Order) -> dict:
    events = (
        await session.scalars(
            select(OrderEvent).where(OrderEvent.order_id == order.id).order_by(OrderEvent.at)
        )
    ).all()

    marks: dict[str, datetime] = {}
    for event in events:
        marks.setdefault(event.to_status, event.at)

    payment = await session.scalar(
        select(Payment)
        .where(Payment.order_id == order.id, Payment.status == "succeeded")
        .order_by(Payment.received_at)
        .limit(1)
    )
    assignment = await session.scalar(
        select(Assignment)
        .where(Assignment.order_id == order.id)
        .order_by(Assignment.accepted_at)
        .limit(1)
    )
    expired_offers = await session.scalar(
        select(func.count(Offer.id)).where(Offer.order_id == order.id, Offer.status == "expired")
    )

    restaurant = await session.scalar(
        select(Restaurant).where(Restaurant.id == order.restaurant_id)
    )
    prep_minutes = int(getattr(restaurant, "prep_minutes", 10) or 10)

    return {
        "order_id": order.id,
        "status": order.status,
        "prep_minutes": prep_minutes,
        "marks": {
            "placed_at": marks.get("PLACED") or order.created_at,
            "paid_at": payment.received_at if payment else None,
            "accepted_at": marks.get("ACCEPTED"),
            "ready_at": marks.get("READY"),
            "assigned_at": assignment.accepted_at if assignment else None,
            "picked_up_at": marks.get("PICKED_UP"),
            "delivered_at": marks.get("DELIVERED"),
        },
        "expired_offers": int(expired_offers or 0),
        "events": [
            {
                "from_status": event.from_status,
                "to_status": event.to_status,
                "at": event.at.isoformat() if event.at else None,
                "actor_role": event.actor_role,
            }
            for event in events
        ],
    }


def classify_timeline(timeline: dict) -> tuple[str, dict]:
    marks = timeline["marks"]
    prep_minutes = timeline["prep_minutes"]

    payment_seconds = _seconds(marks.get("placed_at"), marks.get("paid_at"))
    accept_seconds = _seconds(marks.get("paid_at"), marks.get("accepted_at"))
    kitchen_seconds = _seconds(marks.get("accepted_at"), marks.get("ready_at"))
    dispatch_seconds = _seconds(marks.get("ready_at"), marks.get("assigned_at"))
    pickup_seconds = _seconds(marks.get("assigned_at"), marks.get("picked_up_at"))

    durations = {
        "payment_seconds": payment_seconds,
        "restaurant_accept_seconds": accept_seconds,
        "kitchen_seconds": kitchen_seconds,
        "dispatch_seconds": dispatch_seconds,
        "pickup_seconds": pickup_seconds,
        "expired_offers": timeline["expired_offers"],
        "prep_minutes": prep_minutes,
    }

    reason = "NONE"
    if payment_seconds is not None and payment_seconds > PAYMENT_SLOW_SECONDS:
        reason = "PAYMENT_DELAY"
    elif accept_seconds is not None and accept_seconds > RESTAURANT_ACCEPT_SLOW_SECONDS:
        reason = "RESTAURANT_ACCEPT_DELAY"
    elif (
        kitchen_seconds is not None and kitchen_seconds > prep_minutes * 60 + KITCHEN_SLACK_SECONDS
    ):
        reason = "KITCHEN_DELAY"
    elif dispatch_seconds is not None and dispatch_seconds > NO_RIDER_SLOW_SECONDS:
        reason = "NO_RIDER_AVAILABLE"
    elif timeline["expired_offers"] >= EXPIRED_OFFER_LIMIT:
        reason = "RIDER_ACCEPT_TIMEOUT"
    elif pickup_seconds is not None and pickup_seconds > PICKUP_SLOW_SECONDS:
        reason = "TRAFFIC_OR_DISTANCE"

    return reason, durations


def coerce_llm_reason(raw: str | None, fallback: str) -> str:
    """Accept only exact closed-enum members; otherwise keep the rule-based value."""
    if not isinstance(raw, str):
        return fallback
    candidate = raw.strip().strip(".,\"'`").upper()
    return candidate if candidate in DELAY_REASONS else fallback


async def confirm_with_llm(durations: dict, rule_reason: str) -> str:
    messages = [
        {
            "role": "system",
            "content": (
                "You classify food-delivery lateness. Reply with exactly one token from: "
                + ", ".join(DELAY_REASONS)
                + ". No prose. If the numbers do not justify a specific delay, reply NONE."
            ),
        },
        {
            "role": "user",
            "content": f"Stage durations (seconds) and rule-based guess: {durations} -> {rule_reason}",
        },
    ]
    try:
        message = await chat_completion(messages, temperature=0.2)
    except GroqUnavailable:
        return rule_reason
    except Exception:
        logger.exception("delay classification LLM call failed")
        return rule_reason
    return coerce_llm_reason(message.get("content"), rule_reason)


async def classify_order_delay(session: AsyncSession, order: Order, *, use_llm: bool = True) -> str:
    timeline = await build_timeline(session, order)
    rule_reason, durations = classify_timeline(timeline)
    reason = await confirm_with_llm(durations, rule_reason) if use_llm else rule_reason
    order.delay_reason = reason
    return reason
