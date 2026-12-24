import json
import math
from datetime import UTC, datetime, timedelta

from sqlalchemy import select


def haversine_m(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    radius_m = 6_371_000.0
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    delta_phi = math.radians(lat2 - lat1)
    delta_lambda = math.radians(lng2 - lng1)
    value = (
        math.sin(delta_phi / 2) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(delta_lambda / 2) ** 2
    )
    return radius_m * 2 * math.atan2(math.sqrt(value), math.sqrt(max(0.0, 1 - value)))


def prep_remaining_seconds(
    created_at: datetime, prep_minutes: int, now: datetime | None = None
) -> int:
    now = now or datetime.now(UTC)
    if created_at.tzinfo is None:
        created_at = created_at.replace(tzinfo=UTC)
    ready_at = created_at + timedelta(minutes=prep_minutes)
    return max(0, int((ready_at - now).total_seconds()))


def eta_payload(
    *,
    status: str,
    rider_position: tuple[float, float] | None,
    rider_ewma_speed: float | None,
    restaurant: tuple[float, float] | None,
    delivery: tuple[float, float] | None,
    created_at: datetime,
    prep_minutes: int,
) -> dict:
    now = datetime.now(UTC)
    prep_remaining = prep_remaining_seconds(created_at, prep_minutes, now)

    if status in {"DELIVERED", "CANCELLED"}:
        phase = status.lower()
        eta_seconds = 0
        distance_m = 0.0
        basis = "terminal state"
    elif status in {"PLACED", "ACCEPTED", "READY"} and rider_position is None:
        phase = "no_rider"
        eta_seconds = prep_remaining + 180
        distance_m = 0.0
        basis = "prep_remaining + typical_wait_3m"
    elif status in {"READY", "PICKED_UP"} and rider_position is not None:
        if status == "PICKED_UP":
            phase = "picked_up"
            target = delivery
            base_distance_m = (
                haversine_m(rider_position[0], rider_position[1], target[0], target[1])
                if target
                else 0.0
            )
            prep_remaining = 0
        else:
            phase = "assigned_not_picked"
            target = restaurant
            base_distance_m = (
                haversine_m(rider_position[0], rider_position[1], target[0], target[1])
                if target
                else 0.0
            )
        distance_m = base_distance_m * 1.3
        speed = max(8.0, min(40.0, float(rider_ewma_speed or 20.0)))
        eta_seconds = int((distance_m / 1000.0) / speed * 3600) + prep_remaining
        basis = f"haversine*1.3; ewma_speed={speed:.1f}kmh"
    else:
        phase = "no_rider"
        eta_seconds = prep_remaining + 180
        distance_m = 0.0
        basis = "prep_remaining + typical_wait_3m"

    eta_seconds = max(0, eta_seconds)
    return {
        "phase": phase,
        "eta_seconds": eta_seconds,
        "eta_at": (now + timedelta(seconds=eta_seconds)).isoformat(),
        "distance_remaining_m": round(distance_m, 1),
        "basis": basis,
    }


async def build_tracking_snapshot(session, order) -> dict:
    from app.models.auth import Restaurant, Rider

    row = (
        await session.execute(
            select(Restaurant, Rider)
            .outerjoin(Rider, Rider.id == order.assigned_rider_id)
            .where(Restaurant.id == order.restaurant_id)
        )
    ).first()
    restaurant = row[0] if row else None
    rider = row[1] if row and order.assigned_rider_id else None
    rider_position = None
    rider_speed = 20.0
    if rider:
        rider_speed = rider.ewma_speed_kmh or 20.0
        if rider.last_lat is not None and rider.last_lng is not None:
            rider_position = (float(rider.last_lat), float(rider.last_lng))

    eta = eta_payload(
        status=order.status,
        rider_position=rider_position,
        rider_ewma_speed=rider_speed,
        restaurant=(float(restaurant.lat), float(restaurant.lng)) if restaurant else None,
        delivery=(float(order.delivery_lat), float(order.delivery_lng)),
        created_at=order.created_at,
        prep_minutes=int(getattr(restaurant, "prep_minutes", 10) or 10) if restaurant else 10,
    )

    result = {
        "order": {
            "id": order.id,
            "status": order.status,
            "total": order.total,
            "restaurant_id": order.restaurant_id,
            "payment_status": order.payment_status,
            "created_at": order.created_at.isoformat(),
            "assigned_rider_id": order.assigned_rider_id,
            "delay_reason": order.delay_reason,
        },
        "eta": eta,
    }
    if rider:
        result["rider"] = {
            "id": rider.id,
            "lat": rider.last_lat,
            "lng": rider.last_lng,
        }
    return result


async def publish_tracking_event(order_id: str, event: str, data: dict) -> None:
    try:
        from app.redis import get_client

        await get_client().publish(
            f"order:{order_id}:chan",
            json.dumps({"event": event, "data": data}, separators=(",", ":")),
        )
    except Exception:
        return


async def publish_rider_ping(
    session, rider_id: str, lat: float, lng: float, speed: float | None
) -> None:
    from app.models.auth import Restaurant, Rider
    from app.models.orders import Assignment, Order

    redis = None
    mirror = None
    try:
        from app.redis import get_client

        redis = get_client()
        mirror = await redis.get(f"rider:{rider_id}:load")
    except Exception:
        pass
    if mirror is not None:
        try:
            if int(mirror) <= 0:
                return
        except (TypeError, ValueError):
            pass

    rows = (
        await session.execute(
            select(
                Order.id,
                Order.status,
                Order.delivery_lat,
                Order.delivery_lng,
                Order.created_at,
                Rider.ewma_speed_kmh,
                Restaurant.lat,
                Restaurant.lng,
                Restaurant.prep_minutes,
            )
            .select_from(Assignment)
            .join(Order, Order.id == Assignment.order_id)
            .join(Rider, Rider.id == Assignment.rider_id)
            .outerjoin(Restaurant, Restaurant.id == Order.restaurant_id)
            .where(Assignment.rider_id == rider_id, Assignment.status == "active")
        )
    ).all()
    if not rows:
        if redis is not None and mirror is None:
            try:
                await redis.set(f"rider:{rider_id}:load", 0, ex=3600)
            except Exception:
                pass
        return

    at = datetime.now(UTC).isoformat()
    for (
        order_id,
        order_status,
        delivery_lat,
        delivery_lng,
        created_at,
        ewma_speed,
        rest_lat,
        rest_lng,
        prep_minutes,
    ) in rows:
        eta = eta_payload(
            status=order_status,
            rider_position=(lat, lng),
            rider_ewma_speed=ewma_speed,
            restaurant=(float(rest_lat), float(rest_lng)) if rest_lat is not None else None,
            delivery=(float(delivery_lat), float(delivery_lng)),
            created_at=created_at,
            prep_minutes=int(prep_minutes or 10),
        )
        await publish_tracking_event(
            order_id,
            "location",
            {"rider_id": rider_id, "lat": lat, "lng": lng, "speed_kmh": speed or 0.0, "at": at},
        )
        await publish_tracking_event(order_id, "eta", eta)


async def publish_status_and_eta(session, order, actor_role: str) -> None:
    now = datetime.now(UTC)
    snapshot = await build_tracking_snapshot(session, order)
    await publish_tracking_event(
        order.id,
        "status",
        {"status": order.status, "at": now.isoformat(), "actor_role": actor_role},
    )
    await publish_tracking_event(order.id, "eta", snapshot["eta"])
