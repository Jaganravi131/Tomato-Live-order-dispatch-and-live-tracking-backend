"""Authorization-scoped read tools used by the support agent.

Every tool re-checks ownership against the caller. A tool never returns a row
the caller is not allowed to see, so the LLM cannot leak foreign orders even if
it invents an order id.
"""

from dataclasses import dataclass
from datetime import UTC, datetime

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.auth import Restaurant
from app.models.orders import Order, OrderEvent
from app.services.tracking import build_tracking_snapshot

TOOL_NAMES = ("get_order", "get_order_timeline", "get_order_eta", "list_my_orders")

TOOL_SCHEMAS = [
    {
        "type": "function",
        "function": {
            "name": "get_order",
            "description": "Fetch one order's status, total, payment status and timestamps.",
            "parameters": {
                "type": "object",
                "properties": {"order_id": {"type": "string"}},
                "required": ["order_id"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_order_timeline",
            "description": "Fetch the status-change timeline (order_events) for one order.",
            "parameters": {
                "type": "object",
                "properties": {"order_id": {"type": "string"}},
                "required": ["order_id"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_order_eta",
            "description": "Fetch the current computed ETA payload for one order.",
            "parameters": {
                "type": "object",
                "properties": {"order_id": {"type": "string"}},
                "required": ["order_id"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "list_my_orders",
            "description": "List the caller's own orders with id and status.",
            "parameters": {"type": "object", "properties": {}, "required": []},
        },
    },
]


@dataclass(frozen=True)
class Caller:
    user_id: str
    role: str
    rider_id: str | None = None
    restaurant_id: str | None = None

    @property
    def is_admin(self) -> bool:
        return self.role == "admin"


class ToolError(Exception):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message


def _iso(value: datetime | None) -> str | None:
    if value is None:
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return value.isoformat()


async def _restaurant_owned_by(session: AsyncSession, caller: Caller) -> str | None:
    if caller.restaurant_id:
        return caller.restaurant_id
    restaurant = await session.scalar(
        select(Restaurant).where(Restaurant.user_id == caller.user_id)
    )
    return restaurant.id if restaurant else None


async def authorize_order(session: AsyncSession, caller: Caller, order_id: str) -> Order:
    """Return the order only when the caller may see it, else raise ToolError."""
    order = await session.scalar(select(Order).where(Order.id == order_id))
    if order is None:
        raise ToolError("ORDER_NOT_FOUND", f"No order {order_id} for this caller")

    if caller.is_admin:
        return order
    if caller.role == "customer" and str(order.customer_id) == str(caller.user_id):
        return order
    if caller.role == "restaurant":
        restaurant_id = await _restaurant_owned_by(session, caller)
        if restaurant_id and str(order.restaurant_id) == str(restaurant_id):
            return order
    if caller.role == "rider":
        rider_id = caller.rider_id
        if rider_id and str(order.assigned_rider_id or "") == str(rider_id):
            return order

    raise ToolError("ORDER_NOT_FOUND", f"No order {order_id} for this caller")


async def _caller_orders(session: AsyncSession, caller: Caller, limit: int = 20) -> list[Order]:
    query = select(Order).order_by(Order.created_at.desc()).limit(limit)
    if caller.is_admin:
        return list((await session.scalars(query)).all())
    if caller.role == "customer":
        query = query.where(Order.customer_id == caller.user_id)
    elif caller.role == "restaurant":
        restaurant_id = await _restaurant_owned_by(session, caller)
        if not restaurant_id:
            return []
        query = query.where(Order.restaurant_id == restaurant_id)
    elif caller.role == "rider":
        if not caller.rider_id:
            return []
        query = query.where(Order.assigned_rider_id == caller.rider_id)
    else:
        return []
    return list((await session.scalars(query)).all())


async def get_order(session: AsyncSession, caller: Caller, order_id: str) -> dict:
    order = await authorize_order(session, caller, order_id)
    return {
        "id": order.id,
        "status": order.status,
        "total": order.total,
        "payment_status": order.payment_status,
        "restaurant_id": order.restaurant_id,
        "assigned_rider_id": order.assigned_rider_id,
        "delay_reason": order.delay_reason,
        "created_at": _iso(order.created_at),
        "updated_at": _iso(order.updated_at),
    }


async def get_order_timeline(session: AsyncSession, caller: Caller, order_id: str) -> dict:
    order = await authorize_order(session, caller, order_id)
    events = (
        await session.scalars(
            select(OrderEvent).where(OrderEvent.order_id == order.id).order_by(OrderEvent.at)
        )
    ).all()
    return {
        "order_id": order.id,
        "events": [
            {
                "from_status": event.from_status,
                "to_status": event.to_status,
                "actor_role": event.actor_role,
                "at": _iso(event.at),
                "meta": event.meta or {},
            }
            for event in events
        ],
    }


async def get_order_eta(session: AsyncSession, caller: Caller, order_id: str) -> dict:
    order = await authorize_order(session, caller, order_id)
    snapshot = await build_tracking_snapshot(session, order)
    return {"order_id": order.id, "eta": snapshot.get("eta")}


async def list_my_orders(session: AsyncSession, caller: Caller) -> dict:
    orders = await _caller_orders(session, caller)
    return {
        "orders": [{"id": order.id, "status": order.status} for order in orders],
        "count": len(orders),
    }


async def execute_tool(session: AsyncSession, caller: Caller, name: str, arguments: dict) -> dict:
    if name not in TOOL_NAMES:
        raise ToolError("UNKNOWN_TOOL", f"Tool {name} does not exist")

    if name == "list_my_orders":
        return await list_my_orders(session, caller)

    order_id = str(arguments.get("order_id") or "").strip()
    if not order_id:
        raise ToolError("INVALID_ARGUMENTS", "order_id is required")

    if name == "get_order":
        return await get_order(session, caller, order_id)
    if name == "get_order_timeline":
        return await get_order_timeline(session, caller, order_id)
    if name == "get_order_eta":
        return await get_order_eta(session, caller, order_id)
    raise ToolError("UNKNOWN_TOOL", f"Tool {name} does not exist")
