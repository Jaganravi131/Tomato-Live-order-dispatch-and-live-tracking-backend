import asyncio
import logging
import time
from datetime import UTC, datetime, timedelta

from redis.asyncio import Redis
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.db import get_session_factory
from app.models.auth import Rider

logger = logging.getLogger("tomato.locations")


def resolve_session_maker(source) -> async_sessionmaker:
    if isinstance(source, async_sessionmaker):
        return source
    resolved = source()
    if not isinstance(resolved, async_sessionmaker):
        raise TypeError("session factory must return async_sessionmaker")
    return resolved


PING_LUA = """
redis.call('GEOADD', KEYS[1], ARGV[1], ARGV[2], ARGV[3])
redis.call('ZADD', KEYS[2], ARGV[4], ARGV[3])
redis.call('HSET', KEYS[3], 'lat', ARGV[2], 'lng', ARGV[1], 'speed', ARGV[5], 'heading', ARGV[6], 'ts', ARGV[4])
redis.call('SET', KEYS[4], '1', 'EX', 60)
redis.call('INCR', KEYS[5])
redis.call('ZADD', 'rider:dirty', ARGV[4], ARGV[3])
return 1
"""


def ewma_speed(previous: float | None, speed: float | None, alpha: float = 0.2) -> float:
    base = previous if previous is not None else 20.0
    if speed is None:
        return base
    sample = max(0.0, min(40.0, float(speed)))
    return max(8.0, min(40.0, (alpha * sample) + ((1.0 - alpha) * base)))


async def ingest_location(
    client: Redis,
    rider_id: str,
    lat: float,
    lng: float,
    speed: float | None = None,
    heading: float | None = None,
) -> float:
    now = time.time()
    script = client.register_script(PING_LUA)
    await script(
        keys=[
            "riders:geo",
            f"rider:{rider_id}:lastseen",
            f"rider:{rider_id}:pos",
            f"rider:{rider_id}:alive",
            f"rider:{rider_id}:pings",
        ],
        args=[
            lng,
            lat,
            rider_id,
            now,
            speed if speed is not None else 0,
            heading if heading is not None else 0,
        ],
    )
    return now


async def nearest_rider(
    client: Redis, lng: float, lat: float, radii=(3, 6, 10), exclude=(), capacity_limit=None
):
    now = time.time()
    for radius in radii:
        member_ids = await client.geosearch(
            "riders:geo",
            longitude=lng,
            latitude=lat,
            radius=radius,
            unit="km",
            sort="ASC",
            count=60,
        )
        candidates = []
        for member_id in member_ids:
            if member_id in exclude:
                continue
            alive = await client.exists(f"rider:{member_id}:alive")
            if not alive:
                continue
            lastseen_score = await client.zscore(f"rider:{member_id}:lastseen", member_id)
            if lastseen_score is None or now - float(lastseen_score) > 60:
                continue
            candidates.append(member_id)
        if candidates:
            return candidates
    return []


async def write_behind_flush(session_factory=None) -> int:
    redis_module = __import__("app.redis", fromlist=["get_client"])
    redis = redis_module.get_client()
    rider_ids = await redis.zrange("rider:dirty", 0, -1)
    if not rider_ids:
        return 0

    rows = []
    factory = session_factory or get_session_factory
    session_maker = resolve_session_maker(factory)
    async with session_maker() as session:
        for rider_id in rider_ids:
            pos = await redis.hgetall(f"rider:{rider_id}:pos")
            if not pos:
                continue
            rider = await session.scalar(select(Rider).where(Rider.id == rider_id))
            if rider is None:
                continue
            speed = ewma_speed(
                rider.ewma_speed_kmh,
                float(pos.get("speed", 0)) if float(pos.get("speed", 0)) > 0 else None,
            )
            ts = float(pos.get("ts", time.time()))
            rows.append(
                (
                    rider_id,
                    float(pos["lat"]),
                    float(pos["lng"]),
                    datetime.fromtimestamp(ts, UTC),
                    speed,
                )
            )

        if rows:
            for rider_id, lat, lng, seen_at, ewma in rows:
                rider = await session.scalar(select(Rider).where(Rider.id == rider_id))
                if rider:
                    rider.last_lat = lat
                    rider.last_lng = lng
                    rider.last_seen_at = seen_at
                    rider.ewma_speed_kmh = ewma
                    rider.status = "online"
            await session.commit()

    await redis.zrem("rider:dirty", *rider_ids)
    logger.info("write-behind flushed %d riders", len(rows))
    return len(rows)


async def sweeper(session_factory=None) -> int:
    cutoff = datetime.now(UTC) - timedelta(seconds=60)
    factory = session_factory or get_session_factory
    session_maker = resolve_session_maker(factory)
    async with session_maker() as session:
        riders = (
            await session.scalars(
                select(Rider).where(Rider.status == "online", Rider.last_seen_at < cutoff)
            )
        ).all()
        if not riders:
            return 0

        from app.models.orders import Job, Offer, Order

        for rider in riders:
            rider.status = "offline"
            pending_offers = (
                await session.scalars(
                    select(Offer).where(Offer.rider_id == rider.id, Offer.status == "pending")
                )
            ).all()
            for offer in pending_offers:
                offer.status = "expired"
                order = await session.scalar(select(Order).where(Order.id == offer.order_id))
                if order and order.status == "READY" and order.assigned_rider_id is None:
                    session.add(
                        Job(
                            type="dispatch",
                            payload={
                                "order_id": order.id,
                                "radius_idx": 0,
                                "exclude": [rider.id],
                                "attempts": 0,
                            },
                            run_at=datetime.now(UTC),
                        )
                    )
        await session.commit()

        redis_module = __import__("app.redis", fromlist=["get_client"])
        redis = redis_module.get_client()
        for rider in riders:
            await redis.zrem("riders:geo", rider.id)
            await redis.delete(f"rider:{rider.id}:alive")
        logger.info("offline sweeper marked %d riders offline", len(riders))
        return len(riders)


async def location_loops(stop_event: asyncio.Event | None = None) -> None:
    while stop_event is None or not stop_event.is_set():
        try:
            await write_behind_flush()
        except Exception:
            logger.exception("write-behind flush failed")
        try:
            await sweeper()
        except Exception:
            logger.exception("offline sweeper failed")
        await asyncio.sleep(5)
