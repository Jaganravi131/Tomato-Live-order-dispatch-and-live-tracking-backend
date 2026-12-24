import asyncio
import json
import logging
import time
from datetime import UTC, datetime, timedelta

from redis.asyncio import Redis
from redis.exceptions import (
    ConnectionError as RedisConnectionError,
)
from redis.exceptions import (
    ResponseError,
)
from redis.exceptions import (
    TimeoutError as RedisTimeoutError,
)
from sqlalchemy import select, text, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.db import get_session_factory
from app.models.auth import Rider

logger = logging.getLogger("tomato.locations")
REDIS_ERRORS = (RedisConnectionError, RedisTimeoutError, TimeoutError, ResponseError)
WARN_INTERVAL_SECONDS = 60.0
_warn_times: dict[str, float] = {}


def _warn_throttled(key: str, message: str, *args) -> None:
    now = time.monotonic()
    last = _warn_times.get(key)
    if last is not None and now - last < WARN_INTERVAL_SECONDS:
        return
    _warn_times[key] = now
    logger.warning(message, *args)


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


async def _write_rider_positions(session: AsyncSession, raw_positions: dict[str, dict]) -> int:
    if not raw_positions:
        return 0
    rider_ids = list(raw_positions)
    riders = (await session.scalars(select(Rider).where(Rider.id.in_(rider_ids)))).all()
    riders_by_id = {str(rider.id): rider for rider in riders}
    records = []
    for rider_id in rider_ids:
        pos = raw_positions.get(rider_id) or {}
        rider = riders_by_id.get(rider_id)
        if not pos or rider is None:
            continue
        if pos.get("lat") is None or pos.get("lng") is None:
            continue
        speed_raw = float(pos.get("speed", 0) or 0)
        speed = ewma_speed(rider.ewma_speed_kmh, speed_raw if speed_raw > 0 else None)
        ts = float(pos.get("ts", time.time()))
        records.append(
            {
                "id": rider_id,
                "lat": float(pos["lat"]),
                "lng": float(pos["lng"]),
                "seen_at": datetime.fromtimestamp(ts, UTC),
                "ewma_kmh": speed,
            }
        )

    if records:
        if session.bind.dialect.name == "postgresql":
            payload = json.dumps(
                [
                    {
                        **record,
                        "seen_at": record["seen_at"].isoformat(),
                    }
                    for record in records
                ]
            )
            await session.execute(
                text(
                    "UPDATE riders AS r "
                    "SET last_lat = v.lat, last_lng = v.lng, last_seen_at = v.seen_at, "
                    "ewma_speed_kmh = v.ewma_kmh, status = 'online' "
                    "FROM jsonb_to_recordset(CAST(:payload AS jsonb)) AS v("
                    "id text, lat double precision, lng double precision, "
                    "seen_at timestamptz, ewma_kmh double precision) "
                    "WHERE r.id = v.id"
                ),
                {"payload": payload},
            )
        else:
            for record in records:
                rider = riders_by_id.get(record["id"])
                if rider is None:
                    continue
                rider.last_lat = record["lat"]
                rider.last_lng = record["lng"]
                rider.last_seen_at = record["seen_at"]
                rider.ewma_speed_kmh = record["ewma_kmh"]
                rider.status = "online"
        await session.commit()
    return len(records)


async def _ingest_location_postgres(
    rider_id: str,
    lat: float,
    lng: float,
    speed: float | None,
    now: float,
) -> int:
    raw_positions = {
        rider_id: {
            "lat": lat,
            "lng": lng,
            "speed": speed if speed is not None else 0,
            "ts": now,
        }
    }
    session_maker = resolve_session_maker(get_session_factory)
    async with session_maker() as fallback_session:
        return await _write_rider_positions(fallback_session, raw_positions)


async def ingest_location(
    client: Redis,
    rider_id: str,
    lat: float,
    lng: float,
    speed: float | None = None,
    heading: float | None = None,
) -> float:
    now = time.time()
    try:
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
    except REDIS_ERRORS as exc:
        await _ingest_location_postgres(rider_id, lat, lng, speed, now)
        _warn_throttled(
            "location_pg_fallback",
            "redis location ping failed; wrote Postgres fallback for rider=%s: %s",
            rider_id,
            exc,
        )
    return now


async def nearest_rider(
    client: Redis, lng: float, lat: float, radii=(3, 6, 10), exclude=(), capacity_limit=None
):
    now = time.time()
    excluded = {str(member_id) for member_id in exclude}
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
        ids = [str(member_id) for member_id in member_ids if str(member_id) not in excluded]
        if not ids:
            continue

        # One pipelined round-trip for liveness + freshness on all candidates.
        pipeline = client.pipeline(transaction=False)
        for member_id in ids:
            pipeline.exists(f"rider:{member_id}:alive")
            pipeline.zscore(f"rider:{member_id}:lastseen", member_id)
        results = await pipeline.execute()

        candidates = []
        for index, member_id in enumerate(ids):
            alive = results[index * 2]
            lastseen_score = results[index * 2 + 1]
            if not alive or lastseen_score is None:
                continue
            if now - float(lastseen_score) > 60:
                continue
            candidates.append(member_id)
        if candidates:
            return candidates
    return []


async def write_behind_flush(session_factory=None) -> int:
    redis_module = __import__("app.redis", fromlist=["get_client"])
    try:
        redis = redis_module.get_client()
        rider_ids = [str(rider_id) for rider_id in await redis.zrange("rider:dirty", 0, -1)]
        if not rider_ids:
            return 0

        pipeline = redis.pipeline(transaction=False)
        for rider_id in rider_ids:
            pipeline.hgetall(f"rider:{rider_id}:pos")
        values = await pipeline.execute()
        positions = {
            rider_id: value or {} for rider_id, value in zip(rider_ids, values, strict=False)
        }
    except REDIS_ERRORS as exc:
        _warn_throttled("write_behind_redis", "write-behind skipped: Redis unavailable (%s)", exc)
        return 0

    factory = session_factory or get_session_factory
    session_maker = resolve_session_maker(factory)
    async with session_maker() as session:
        written = await _write_rider_positions(session, positions)

    try:
        await redis.zrem("rider:dirty", *rider_ids)
    except REDIS_ERRORS as exc:
        _warn_throttled(
            "write_behind_zrem", "write-behind cleanup skipped: Redis unavailable (%s)", exc
        )
    logger.info("write-behind flushed %d riders", written)
    return written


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

        handled_offer_ids: set[str] = set()
        redispatched_order_ids: set[str] = set()
        notified = False
        for rider in riders:
            rider.status = "offline"
            pending_offers = (
                await session.scalars(
                    select(Offer).where(Offer.rider_id == rider.id, Offer.status == "pending")
                )
            ).all()
            for offer in pending_offers:
                if offer.id in handled_offer_ids:
                    continue
                expire_result = await session.execute(
                    update(Offer)
                    .where(Offer.id == offer.id, Offer.status == "pending")
                    .values(status="expired")
                )
                if expire_result.rowcount != 1:
                    continue
                handled_offer_ids.add(offer.id)
                expired_batch = [offer]
                if offer.batch_with is not None and offer.batch_with not in handled_offer_ids:
                    sibling_result = await session.execute(
                        update(Offer)
                        .where(Offer.id == offer.batch_with, Offer.status == "pending")
                        .values(status="expired")
                    )
                    if sibling_result.rowcount == 1:
                        sibling = await session.scalar(
                            select(Offer).where(Offer.id == offer.batch_with)
                        )
                        if sibling is not None:
                            handled_offer_ids.add(sibling.id)
                            expired_batch.append(sibling)

                for expired_offer in expired_batch:
                    if expired_offer.order_id in redispatched_order_ids:
                        continue
                    order = await session.scalar(
                        select(Order).where(Order.id == expired_offer.order_id)
                    )
                    if order and order.status == "READY" and order.assigned_rider_id is None:
                        redispatched_order_ids.add(order.id)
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
                        notified = True
        if notified and session.bind is not None and session.bind.dialect.name == "postgresql":
            await session.execute(text("SELECT pg_notify('dispatch_jobs', '')"))
        await session.commit()

        try:
            redis_module = __import__("app.redis", fromlist=["get_client"])
            redis = redis_module.get_client()
            for rider in riders:
                await redis.zrem("riders:geo", rider.id)
                await redis.delete(f"rider:{rider.id}:alive")
        except Exception as exc:
            _warn_throttled(
                "sweeper_redis_cleanup",
                "offline sweeper skipped Redis cleanup: %s",
                exc,
            )
        logger.info("offline sweeper marked %d riders offline", len(riders))
        return len(riders)


async def location_loops(stop_event: asyncio.Event | None = None) -> None:
    while stop_event is None or not stop_event.is_set():
        try:
            await write_behind_flush()
        except Exception as exc:
            _warn_throttled("write_behind_loop", "write-behind flush failed: %s", exc)
        try:
            await sweeper()
        except Exception as exc:
            _warn_throttled("sweeper_loop", "offline sweeper failed: %s", exc)
        await asyncio.sleep(5)
