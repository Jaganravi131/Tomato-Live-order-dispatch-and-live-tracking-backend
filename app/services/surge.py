import logging
import time

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.auth import Restaurant
from app.models.orders import Order

logger = logging.getLogger("tomato.surge")
WARN_INTERVAL_SECONDS = 60.0
_warn_time: float | None = None


def _warn_throttled(message: str, *args) -> None:
    global _warn_time
    now = time.monotonic()
    if _warn_time is not None and now - _warn_time < WARN_INTERVAL_SECONDS:
        return
    _warn_time = now
    logger.warning(message, *args)


GEOHASH_BASE32 = "0123456789bcdefghjkmnpqrstuvwxyz"
SURGE_PRECISION = 5
SURGE_TTL_SECONDS = 120


def geohash_encode(lat: float, lng: float, precision: int = 5) -> str:
    lat_interval = [-90.0, 90.0]
    lng_interval = [-180.0, 180.0]
    bits = (16, 8, 4, 2, 1)
    bit = 0
    ch = 0
    even = True
    chars: list[str] = []
    while len(chars) < precision:
        if even:
            mid = (lng_interval[0] + lng_interval[1]) / 2
            if lng >= mid:
                ch |= bits[bit]
                lng_interval[0] = mid
            else:
                lng_interval[1] = mid
        else:
            mid = (lat_interval[0] + lat_interval[1]) / 2
            if lat >= mid:
                ch |= bits[bit]
                lat_interval[0] = mid
            else:
                lat_interval[1] = mid
        even = not even
        if bit < 4:
            bit += 1
        else:
            chars.append(GEOHASH_BASE32[ch])
            bit = 0
            ch = 0
    return "".join(chars)


def surge_multiplier(demand: int, idle: int) -> float:
    return max(1.0, min(2.0, 1.0 + demand / max(idle, 1)))


def order_candidates_by_surge(
    candidates: list[str],
    distances: dict[str, float],
    idle_ids: set[str],
    multiplier: float,
) -> list[str]:
    if multiplier <= 1.0:
        return list(candidates)

    def key(item: tuple[int, str]) -> tuple[float, int]:
        index, rider_id = item
        distance = distances.get(rider_id)
        if distance is None:
            return (float("inf"), index)
        effective = distance / multiplier if rider_id in idle_ids else distance
        return (effective, index)

    return [rider_id for _, rider_id in sorted(enumerate(candidates), key=key)]


async def compute_surge_multiplier(
    session: AsyncSession,
    restaurant: Restaurant,
    active_loads: dict[str, int],
    redis,
) -> tuple[str, float]:
    cell = geohash_encode(float(restaurant.lat), float(restaurant.lng), SURGE_PRECISION)
    rows = (
        await session.execute(
            select(Restaurant.lat, Restaurant.lng)
            .join(Order, Order.restaurant_id == Restaurant.id)
            .where(Order.status == "READY", Order.assigned_rider_id.is_(None))
        )
    ).all()
    demand = sum(
        1 for lat, lng in rows if geohash_encode(float(lat), float(lng), SURGE_PRECISION) == cell
    )
    idle = sum(1 for load in active_loads.values() if int(load) == 0)
    multiplier = surge_multiplier(demand, idle)
    if redis is not None:
        try:
            await redis.setex(f"surge:{cell}", SURGE_TTL_SECONDS, multiplier)
        except Exception:
            _warn_throttled("failed to write surge key for cell=%s", cell)
    return cell, multiplier
