from datetime import UTC, datetime

from fastapi import HTTPException
from sqlalchemy import select, text, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.deps import CurrentUser
from app.models.orders import Job, Order, OrderEvent


def _error(status_code: int, code: str, message: str, details=None) -> HTTPException:
    return HTTPException(
        status_code=status_code, detail={"code": code, "message": message, "details": details or []}
    )


async def transition(
    order: Order,
    to_status: str,
    actor: CurrentUser,
    session: AsyncSession,
    reason: str | None = None,
) -> Order:
    from_status = order.status

    # ── E27: READY→PICKED_UP requires an assigned rider ──────────────────────
    if from_status == "READY" and to_status == "PICKED_UP":
        if not order.assigned_rider_id:
            raise _error(
                409,
                "ORDER_NOT_READY",
                "Order has no assigned rider; restaurant must assign a rider first",
            )
    # ── E47: PICKED_UP/DELIVERED only by assigned rider or admin ──────────────
    # Restaurant may mark READY→PICKED_UP for its own order (SPEC §6); it may
    # never mark DELIVERED. Riders must match the order's assigned rider id.
    if to_status in {"PICKED_UP", "DELIVERED"}:
        if actor.role == "admin":
            pass
        elif actor.role == "restaurant" and to_status == "PICKED_UP":
            pass
        elif actor.role == "rider":
            rider_id = actor.claims.get("rid") if hasattr(actor.claims, "get") else None
            if not rider_id or str(order.assigned_rider_id or "") != str(rider_id):
                raise _error(403, "FORBIDDEN", "Rider is not assigned to this order")
        else:
            raise _error(
                403,
                "FORBIDDEN",
                f"{to_status} only available to the assigned rider, restaurant (pickup), or admin",
            )

    allowed = {
        ("PLACED", "ACCEPTED"),
        ("ACCEPTED", "READY"),
        ("READY", "PICKED_UP"),
        ("PICKED_UP", "DELIVERED"),
        ("PLACED", "CANCELLED"),
        ("ACCEPTED", "CANCELLED"),
        ("READY", "CANCELLED"),
    }
    if (from_status, to_status) not in allowed:
        message = (
            "Post-pickup cancellation is not allowed; contact support"
            if from_status in {"PICKED_UP", "DELIVERED"}
            else "Illegal state transition"
        )
        raise _error(409, "ILLEGAL_TRANSITION", message)

    if actor.role == "restaurant":
        allowed_restaurants = getattr(actor.claims, "get", lambda _key, _default=None: _default)(
            "rest_id"
        )
        if allowed_restaurants and str(allowed_restaurants) != str(order.restaurant_id):
            raise _error(403, "FORBIDDEN", "Restaurant cannot change this order")

    if from_status == "PLACED" and to_status == "ACCEPTED":
        if actor.role not in {"restaurant", "admin"}:
            raise _error(403, "FORBIDDEN", "Only the restaurant or admin can accept this order")
        if order.payment_status != "succeeded":
            raise _error(409, "PAYMENT_REQUIRED", "Payment success is required")

    if from_status == "ACCEPTED" and to_status == "READY":
        if actor.role not in {"restaurant", "admin"}:
            raise _error(403, "FORBIDDEN", "Only the restaurant or admin can mark this order ready")

    if to_status in {"CANCELLED"}:
        if actor.role == "customer":
            if reason is None or not reason.strip():
                raise _error(
                    400,
                    "VALIDATION_ERROR",
                    "Cancellation reason is required",
                    [{"field": "reason", "issue": "required"}],
                )

    # ── Atomic transition: UPDATE … WHERE id=:id AND status=:from ────────────
    # Mirrors the accept_offer pattern (dispatch.py §590–597): rowcount 0 ⇒ 409.
    rows_updated = await session.execute(
        update(Order)
        .where(
            Order.id == order.id,
            Order.status == from_status,
        )
        .values(status=to_status, updated_at=datetime.now(UTC))
    )
    if rows_updated.rowcount != 1:
        raise _error(409, "ILLEGAL_TRANSITION", "Order status changed by concurrent modification")

    order.status = to_status
    order.updated_at = datetime.now(UTC)
    if to_status == "CANCELLED":
        order.cancel_reason = reason

    # Write order_event only when the atomic update succeeded (rowcount = 1)
    session.add(
        OrderEvent(
            order_id=order.id,
            from_status=from_status,
            to_status=to_status,
            actor_role=actor.role,
            actor_id=actor.user_id,
            at=datetime.now(UTC),
            meta={"reason": reason} if reason else {},
        )
    )

    if from_status == "ACCEPTED" and to_status == "READY":
        session.add(
            Job(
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
        )
        if session.bind.dialect.name == "postgresql":
            await session.execute(text("SELECT pg_notify('dispatch_jobs', '')"))

    if from_status == "PICKED_UP" and to_status == "DELIVERED":
        from app.models.auth import Rider
        from app.models.orders import Assignment

        row = (
            await session.execute(
                select(Assignment, Rider)
                .join(Rider, Rider.id == Assignment.rider_id)
                .where(
                    Assignment.order_id == order.id,
                    Assignment.status == "active",
                )
            )
        ).first()
        if row:
            active_assignment, rider = row
            await session.execute(
                update(Rider)
                .where(Rider.id == rider.id, Rider.active_load > 0)
                .values(active_load=Rider.active_load - 1)
            )
            try:
                redis_module = __import__("app.redis", fromlist=["get_client"])
                redis = redis_module.get_client()
                await redis.execute_command("DECR", f"rider:{rider.id}:load")
            except Exception:
                pass
            active_assignment.status = "completed"
        session.add(Job(type="classify", payload={"order_id": order.id}, run_at=datetime.now(UTC)))

    if from_status == "READY" and to_status == "CANCELLED":
        from app.models.orders import Assignment, Offer

        active_assignment = await session.scalar(
            select(Assignment).where(
                Assignment.order_id == order.id,
                Assignment.status == "active",
            )
        )
        if active_assignment:
            from app.models.auth import Rider

            rider = await session.scalar(
                select(Rider).where(Rider.id == active_assignment.rider_id)
            )
            if rider:
                await session.execute(
                    update(Rider)
                    .where(Rider.id == rider.id, Rider.active_load > 0)
                    .values(active_load=Rider.active_load - 1)
                )
                try:
                    redis_module = __import__("app.redis", fromlist=["get_client"])
                    redis = redis_module.get_client()
                    await redis.execute_command("DECR", f"rider:{rider.id}:load")
                except Exception:
                    pass
            active_assignment.status = "released"

        pending_offers = (
            await session.scalars(
                select(Offer).where(Offer.order_id == order.id, Offer.status == "pending")
            )
        ).all()
        for offer in pending_offers:
            offer.status = "declined"

        pending_jobs = (await session.scalars(select(Job).where(Job.status == "pending"))).all()
        for job in pending_jobs:
            if job.payload.get("order_id") == order.id:
                job.status = "done"
                job.last_error = "cancelled"

    await session.flush()
    return order
