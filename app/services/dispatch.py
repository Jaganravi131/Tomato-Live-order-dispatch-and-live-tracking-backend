import asyncio
import logging
import time
import uuid
import weakref
from contextlib import asynccontextmanager, suppress
from datetime import UTC, datetime, timedelta

from fastapi import HTTPException
from sqlalchemy import func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.db import get_session_factory
from app.models.auth import Restaurant, Rider
from app.models.orders import Assignment, Job, Offer, Order
from app.services.locations import resolve_session_maker
from app.services.tracking import haversine_m

logger = logging.getLogger("tomato.dispatch")
RADII = (3, 6, 10)
BACKOFF = (5, 15, 60)
BATCH_MAX_DISTANCE_M = 1500.0
WARN_INTERVAL_SECONDS = 60.0
_warn_times: dict[str, float] = {}
_sqlite_offer_locks: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock] = (
    weakref.WeakKeyDictionary()
)


@asynccontextmanager
async def _sqlite_offer_guard(session: AsyncSession):
    if session.bind is not None and session.bind.dialect.name == "sqlite":
        loop = asyncio.get_running_loop()
        lock = _sqlite_offer_locks.get(loop)
        if lock is None:
            lock = asyncio.Lock()
            _sqlite_offer_locks[loop] = lock
        async with lock:
            yield
    else:
        yield


def _warn_throttled(key: str, message: str, *args) -> None:
    now = time.monotonic()
    last = _warn_times.get(key)
    if last is not None and now - last < WARN_INTERVAL_SECONDS:
        return
    _warn_times[key] = now
    logger.warning(message, *args)


class DispatchConflict(Exception):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message


def _http_error(code: str, message: str) -> HTTPException:
    status_code = 409
    if code in {
        "OFFER_EXPIRED",
        "OFFER_NOT_PENDING",
        "ORDER_ALREADY_ASSIGNED",
        "CAPACITY_EXCEEDED",
    }:
        status_code = 409
    return HTTPException(
        status_code=status_code, detail={"code": code, "message": message, "details": []}
    )


async def _notify_job(session: AsyncSession, channel: str = "dispatch_jobs") -> None:
    if session.bind.dialect.name == "postgresql":
        from sqlalchemy import text

        await session.execute(text("SELECT pg_notify(:channel, '')"), {"channel": channel})


async def _claim_job(
    session: AsyncSession, worker_id: str, job_types: tuple[str, ...] | None = None
) -> Job | None:
    now = datetime.now(UTC)
    cutoff = now - timedelta(seconds=120)
    query = select(Job).where(
        Job.status == "pending",
        Job.run_at <= now,
        (Job.locked_at.is_(None)) | (Job.locked_at < cutoff),
    )
    if job_types is not None:
        query = query.where(Job.type.in_(job_types))
    job = (
        await session.scalars(
            query.with_for_update(skip_locked=True).order_by(Job.run_at, Job.id).limit(1)
        )
    ).first()
    if job is None:
        return None
    job.locked_at = now
    job.locked_by = worker_id
    await session.commit()
    return job


async def claim_one_job(session_maker, worker_id: str) -> Job | None:
    async with session_maker() as session:
        return await _claim_job(session, worker_id)


async def _find_batch_partner(
    session: AsyncSession, order: Order, restaurant: Restaurant
) -> Order | None:
    """Find one READY unassigned order awaiting dispatch whose restaurant is within 1.5 km.

    Direction heuristic from SPEC §15.1 is deliberately simplified to
    restaurant-to-restaurant haversine distance only. Only orders with a
    pending dispatch job are eligible so failed/unscheduled READY rows
    (such as orphan test-fixture orders) are never pulled into a batch.
    """
    pending_dispatch_jobs = (
        await session.scalars(
            select(Job.payload).where(Job.type == "dispatch", Job.status == "pending")
        )
    ).all()
    queued_order_ids = {
        str(item["order_id"])
        for item in pending_dispatch_jobs
        if isinstance(item, dict)
        and item.get("order_id")
        and str(item["order_id"]) != str(order.id)
    }
    if not queued_order_ids:
        return None

    pending_exists = (
        select(Offer.id).where(Offer.order_id == Order.id, Offer.status == "pending").exists()
    )
    rows = (
        await session.execute(
            select(Order, Restaurant.lat, Restaurant.lng)
            .join(Restaurant, Restaurant.id == Order.restaurant_id)
            .where(
                Order.id.in_(queued_order_ids),
                Order.status == "READY",
                Order.assigned_rider_id.is_(None),
                ~pending_exists,
            )
        )
    ).all()
    if not rows:
        return None
    rest_lat = float(restaurant.lat)
    rest_lng = float(restaurant.lng)
    eligible: list[tuple[float, str, Order]] = []
    for partner, partner_lat, partner_lng in rows:
        distance = haversine_m(rest_lat, rest_lng, float(partner_lat), float(partner_lng))
        if distance <= BATCH_MAX_DISTANCE_M:
            eligible.append((distance, str(partner.id), partner))
    if not eligible:
        return None
    eligible.sort(key=lambda item: (item[0], item[1]))
    return eligible[0][2]


async def _publish_accepted_events(session: AsyncSession, order_ids: tuple[str, ...]) -> None:
    from app.services.tracking import publish_status_and_eta

    for order_id in order_ids:
        try:
            assigned_order = await session.scalar(select(Order).where(Order.id == order_id))
            if assigned_order is not None:
                await publish_status_and_eta(session, assigned_order, "rider")
        except Exception:
            pass


async def _bump_rider_load_mirror(rider_id: str, amount: int) -> None:
    try:
        from app.redis import get_client

        redis = get_client()
        key = f"rider:{rider_id}:load"
        if amount == 1:
            await redis.incr(key)
        else:
            try:
                await redis.incrby(key, amount)
            except AttributeError:
                for _ in range(amount):
                    await redis.incr(key)
    except Exception:
        pass


def _is_expired(expires_at: datetime, now_utc: datetime) -> bool:
    if expires_at.tzinfo is None:
        expires_at = expires_at.replace(tzinfo=UTC)
    return expires_at <= now_utc


async def handle_dispatch(job: Job, session: AsyncSession) -> bool:
    payload = job.payload or {}
    payload.setdefault("first_attempt_at", datetime.now(UTC).isoformat())
    order_id = str(payload["order_id"])
    pending_offer_exists = (
        select(Offer.id).where(Offer.order_id == Order.id, Offer.status == "pending").exists()
    )
    row = (
        await session.execute(
            select(Order, Restaurant, pending_offer_exists.label("has_pending_offer"))
            .outerjoin(Restaurant, Restaurant.id == Order.restaurant_id)
            .where(Order.id == order_id)
        )
    ).first()
    if (
        row is None
        or row[0] is None
        or row[0].status != "READY"
        or row[0].assigned_rider_id is not None
        or bool(row[2])
    ):
        job.status = "done"
        await session.commit()
        return True
    order = row[0]
    restaurant = row[1]

    exclude = [str(rider_id) for rider_id in payload.get("exclude", [])]
    radius_idx = int(payload.get("radius_idx", 0))

    candidates: list[str] = []
    if restaurant:
        try:
            from app.redis import get_client
            from app.services.locations import nearest_rider

            client = get_client()
            candidates = [
                str(candidate)
                for candidate in await nearest_rider(
                    client,
                    float(restaurant.lng),
                    float(restaurant.lat),
                    radii=(RADII[min(radius_idx, 2)],),
                    exclude=exclude,
                )
            ]
        except Exception as exc:
            _warn_throttled(
                "geo_fallback",
                "redis dispatch lookup failed; using Postgres fallback: %s",
                exc,
            )

    if not candidates:
        cutoff = datetime.now(UTC) - timedelta(seconds=60)
        db_riders = (
            await session.scalars(
                select(Rider).where(
                    Rider.last_seen_at >= cutoff,
                    Rider.last_lat.is_not(None),
                    Rider.last_lng.is_not(None),
                    Rider.id.not_in(exclude) if exclude else True,
                )
            )
        ).all()
        if restaurant:
            restaurant_lat = float(restaurant.lat)
            restaurant_lng = float(restaurant.lng)
            db_riders = sorted(
                db_riders,
                key=lambda rider: (
                    haversine_m(
                        float(rider.last_lat),
                        float(rider.last_lng),
                        restaurant_lat,
                        restaurant_lng,
                    ),
                    str(rider.id),
                ),
            )
        candidates = [rider.id for rider in db_riders]

    # Filter DB capacity and pending offers in one query. DB is authoritative.
    try:
        from app.redis import get_client

        redis = get_client()
    except Exception:
        redis = None

    chosen: str | None = None
    if candidates:
        pending_count = (
            select(func.count(Offer.id))
            .where(Offer.rider_id == Rider.id, Offer.status == "pending")
            .correlate(Rider)
            .scalar_subquery()
        )
        rider_rows = (
            await session.execute(
                select(
                    Rider.id,
                    Rider.capacity,
                    Rider.active_load,
                    pending_count.label("pending"),
                    Rider.last_lat,
                    Rider.last_lng,
                ).where(Rider.id.in_(candidates))
            )
        ).all()
        by_id = {
            str(rider_id): (
                int(capacity),
                int(active_load),
                int(pending or 0),
                last_lat,
                last_lng,
            )
            for rider_id, capacity, active_load, pending, last_lat, last_lng in rider_rows
        }
        pre_viable: list[tuple[str, int, int]] = []
        for rider_id in candidates:
            if rider_id in exclude:
                continue
            data = by_id.get(str(rider_id))
            if data is None:
                continue
            capacity, active_load, pending, _last_lat, _last_lng = data
            if active_load >= capacity:
                continue
            if active_load + pending >= capacity:
                continue
            pre_viable.append((rider_id, capacity, active_load))

        if restaurant is not None:
            from app.services.surge import compute_surge_multiplier, order_candidates_by_surge

            active_loads = {rider_id: load for rider_id, _capacity, load in pre_viable}
            _cell, multiplier = await compute_surge_multiplier(
                session, restaurant, active_loads, redis
            )
            if pre_viable:
                restaurant_lat = float(restaurant.lat)
                restaurant_lng = float(restaurant.lng)
                distances: dict[str, float] = {}
                for rider_id, _capacity, _load in pre_viable:
                    _cap, _load2, _pending, last_lat, last_lng = by_id[rider_id]
                    if last_lat is not None and last_lng is not None:
                        distances[rider_id] = haversine_m(
                            float(last_lat), float(last_lng), restaurant_lat, restaurant_lng
                        )
                idle_ids = {rider_id for rider_id, _capacity, load in pre_viable if load == 0}
                ordered_ids = order_candidates_by_surge(
                    [rider_id for rider_id, _capacity, _load in pre_viable],
                    distances,
                    idle_ids,
                    multiplier,
                )
                by_rider = {entry[0]: entry for entry in pre_viable}
                pre_viable = [by_rider[rider_id] for rider_id in ordered_ids]

        eligible_ids = [rider_id for rider_id, _capacity, _active_load in pre_viable]
        for rider_id, capacity, _active_load in pre_viable:
            if redis is not None:
                try:
                    mirror = await redis.get(f"rider:{rider_id}:load")
                    if mirror is not None and int(mirror) >= capacity:
                        eligible_ids.remove(rider_id)
                        continue
                except Exception:
                    pass
            chosen = rider_id
            break
    else:
        eligible_ids = []

    if chosen is not None:
        async with _sqlite_offer_guard(session):
            # Re-check order state inside the offer guard in case another worker
            # already paired this order into a batch while we waited.
            existing_order_row = (
                await session.execute(
                    select(
                        Order.status,
                        Order.assigned_rider_id,
                        pending_offer_exists.label("has_pending_offer"),
                    ).where(Order.id == order.id)
                )
            ).first()
            if (
                existing_order_row is None
                or existing_order_row[0] != "READY"
                or existing_order_row[1] is not None
                or bool(existing_order_row[2])
            ):
                job.status = "done"
                await session.commit()
                return True

            is_pg = session.bind is not None and session.bind.dialect.name == "postgresql"
            selected: tuple[str, int, int, int] | None = None
            for candidate_id in eligible_ids:
                rider_query = select(Rider.capacity, Rider.active_load).where(
                    Rider.id == candidate_id
                )
                if is_pg:
                    rider_query = rider_query.with_for_update()
                rider_row = (await session.execute(rider_query)).first()
                if rider_row is None:
                    continue
                cap = int(rider_row[0])
                load = int(rider_row[1])
                pending_now = int(
                    (
                        await session.scalar(
                            select(func.count(Offer.id)).where(
                                Offer.rider_id == candidate_id, Offer.status == "pending"
                            )
                        )
                    )
                    or 0
                )
                if load < cap and load + pending_now < cap:
                    selected = (candidate_id, cap, load, pending_now)
                    break

            if selected is not None:
                rider_id, rider_cap, rider_load, rider_pending = selected
                expires_at = datetime.now(UTC) + timedelta(seconds=get_settings().offer_ttl_seconds)
                can_batch = restaurant is not None and (rider_load + rider_pending + 2 <= rider_cap)
                if can_batch and redis is not None:
                    try:
                        mirror = await redis.get(f"rider:{rider_id}:load")
                        if mirror is not None and int(mirror) + 2 > rider_cap:
                            can_batch = False
                    except Exception:
                        pass

                if can_batch:
                    partner = await _find_batch_partner(session, order, restaurant)
                    if partner is not None:
                        try:
                            async with session.begin_nested():
                                offer_a = Offer(
                                    order_id=order.id,
                                    rider_id=rider_id,
                                    status="pending",
                                    expires_at=expires_at,
                                )
                                offer_b = Offer(
                                    order_id=partner.id,
                                    rider_id=rider_id,
                                    status="pending",
                                    expires_at=expires_at,
                                )
                                session.add_all([offer_a, offer_b])
                                await session.flush()
                                offer_a.batch_with = offer_b.id
                                offer_b.batch_with = offer_a.id
                                await session.flush()
                                now_iso = datetime.now(UTC).isoformat()
                                session.add_all(
                                    [
                                        Job(
                                            type="offer_timeout",
                                            payload={
                                                "offer_id": offer_a.id,
                                                "order_id": order.id,
                                                "rider_id": rider_id,
                                                "radius_idx": radius_idx,
                                                "exclude": exclude,
                                                "attempts": payload.get("attempts", 0),
                                                "first_attempt_at": payload.get("first_attempt_at"),
                                            },
                                            run_at=expires_at,
                                        ),
                                        Job(
                                            type="offer_timeout",
                                            payload={
                                                "offer_id": offer_b.id,
                                                "order_id": partner.id,
                                                "rider_id": rider_id,
                                                "radius_idx": 0,
                                                "exclude": list(exclude),
                                                "attempts": 0,
                                                "first_attempt_at": now_iso,
                                            },
                                            run_at=expires_at,
                                        ),
                                    ]
                                )
                            await _notify_job(session)
                            job.status = "done"
                            await session.commit()
                            logger.info(
                                "batched offer created: orders=(%s,%s) rider=%s",
                                order_id,
                                partner.id,
                                rider_id,
                            )
                            return True
                        except IntegrityError:
                            has_a = await session.scalar(
                                select(Offer.id).where(
                                    Offer.order_id == order.id, Offer.status == "pending"
                                )
                            )
                            if has_a is not None:
                                job.status = "done"
                                await session.commit()
                                return True

                offer = Offer(
                    order_id=order.id, rider_id=rider_id, status="pending", expires_at=expires_at
                )
                session.add(offer)
                try:
                    await session.flush()
                    session.add(
                        Job(
                            type="offer_timeout",
                            payload={
                                "offer_id": offer.id,
                                "order_id": order.id,
                                "rider_id": rider_id,
                                "radius_idx": radius_idx,
                                "exclude": exclude,
                                "attempts": payload.get("attempts", 0),
                                "first_attempt_at": payload.get("first_attempt_at"),
                            },
                            run_at=expires_at,
                        )
                    )
                    await _notify_job(session)
                except IntegrityError:
                    await session.rollback()
                    job.status = "done"
                    await session.commit()
                    return True
                job.status = "done"
                await session.commit()
                logger.info("offer created: order=%s rider=%s", order_id, rider_id)
                return True

    attempts = int(payload.get("attempts", 0))
    payload["attempts"] = attempts + 1
    payload["exclude"] = exclude

    if radius_idx < 2:
        payload["radius_idx"] = radius_idx + 1
    else:
        payload["radius_idx"] = 2

    first_attempt_at = payload.get("first_attempt_at")
    if first_attempt_at:
        try:
            started = datetime.fromisoformat(str(first_attempt_at))
            if started.tzinfo is None:
                started = started.replace(tzinfo=UTC)
            if datetime.now(UTC) - started >= timedelta(minutes=3):
                order.delay_reason = "NO_RIDER_AVAILABLE"
        except (TypeError, ValueError):
            pass

    next_attempt = attempts
    if next_attempt == 0:
        delay = 5
    elif next_attempt == 1:
        delay = 15
    elif next_attempt == 2:
        delay = 60
    else:
        delay = 60
    if attempts >= 100:
        job.status = "failed"
        job.last_error = "max dispatch attempts reached"
    else:
        job.status = "pending"
        job.locked_at = None
        job.locked_by = None
        job.run_at = datetime.now(UTC) + timedelta(seconds=delay)
        job.payload = dict(payload)
    await session.commit()
    return True


async def handle_offer_timeout(job: Job, session: AsyncSession) -> bool:
    payload = job.payload or {}
    offer_id = str(payload["offer_id"])
    offer = await session.scalar(select(Offer).where(Offer.id == offer_id))
    if offer is None:
        job.status = "done"
        await session.commit()
        return True

    now = _database_now(session)
    result = await session.execute(
        update(Offer)
        .where(
            Offer.id == offer_id,
            Offer.status == "pending",
            Offer.expires_at <= now,
        )
        .values(status="expired")
    )
    if result.rowcount != 1:
        job.status = "done"
        await session.commit()
        return True

    expired_offers = [offer]
    if offer.batch_with is not None:
        sibling_result = await session.execute(
            update(Offer)
            .where(
                Offer.id == offer.batch_with,
                Offer.status == "pending",
                Offer.expires_at <= now,
            )
            .values(status="expired")
        )
        if sibling_result.rowcount == 1:
            sibling = await session.scalar(select(Offer).where(Offer.id == offer.batch_with))
            if sibling is not None:
                expired_offers.append(sibling)

    base_excluded = [str(rider_id) for rider_id in payload.get("exclude", [])]
    notified = False
    for index, expired_offer in enumerate(expired_offers):
        order = await session.scalar(select(Order).where(Order.id == expired_offer.order_id))
        if order is not None and order.status == "READY" and order.assigned_rider_id is None:
            excluded = list(base_excluded)
            if str(expired_offer.rider_id) not in excluded:
                excluded.append(str(expired_offer.rider_id))
            dispatch_payload = {
                "order_id": order.id,
                "radius_idx": payload.get("radius_idx", 0) if index == 0 else 0,
                "exclude": excluded,
                "attempts": payload.get("attempts", 0) if index == 0 else 0,
                "first_attempt_at": (
                    payload.get("first_attempt_at") if index == 0 else datetime.now(UTC).isoformat()
                ),
            }
            session.add(Job(type="dispatch", payload=dispatch_payload, run_at=datetime.now(UTC)))
            notified = True

    if notified:
        await _notify_job(session)

    job.status = "done"
    await session.commit()
    return True


async def handle_classify(job: Job, session: AsyncSession) -> bool:
    from app.services.delay import classify_order_delay

    payload = job.payload or {}
    order_id = str(payload.get("order_id") or "")
    order = await session.scalar(select(Order).where(Order.id == order_id))
    if order is None:
        job.status = "done"
        await session.commit()
        return True

    reason = await classify_order_delay(session, order)
    job.status = "done"
    job.last_error = None
    await session.commit()
    logger.info("delay classified: order=%s reason=%s", order_id, reason)
    return True


async def run_job_once(
    session_factory=None, worker_id: str | None = None, job_types: tuple[str, ...] | None = None
) -> bool:
    factory = session_factory or get_session_factory
    session_maker = resolve_session_maker(factory)
    worker_id = worker_id or f"worker-{uuid.uuid4()}"
    async with session_maker() as session:
        job = await _claim_job(session, worker_id, job_types)
        if job is None:
            return False
        job_id = job.id
        try:
            if job.type == "dispatch":
                return await handle_dispatch(job, session)
            if job.type == "offer_timeout":
                return await handle_offer_timeout(job, session)
            if job.type == "classify":
                return await handle_classify(job, session)
            job.status = "done"
            await session.commit()
            return True
        except Exception as exc:
            await session.rollback()
            try:
                async with session_maker() as failure_session:
                    failed = await failure_session.scalar(select(Job).where(Job.id == job_id))
                    if failed:
                        attempts = int(failed.attempts or 0) + 1
                        failed.attempts = attempts
                        failed.last_error = f"handler exception: {exc}"[:500]
                        failed.locked_at = None
                        failed.locked_by = None
                        if attempts >= 5:
                            failed.status = "failed"
                        else:
                            failed.status = "pending"
                            delay_seconds = min(60, 2**attempts)
                            failed.run_at = datetime.now(UTC) + timedelta(seconds=delay_seconds)
                        await failure_session.commit()
            except Exception:
                logger.exception("failed to record job failure")
            logger.exception("dispatch job handler failed")
            return False


async def listen_dispatch_jobs(
    stop_event: asyncio.Event, wake_queue: asyncio.Queue | None = None
) -> None:
    if get_settings().database_url and get_settings().database_url.startswith(
        ("sqlite", "postgresql+asyncpg", "postgresql://")
    ):
        if not get_settings().database_url.startswith(("postgresql+asyncpg", "postgresql://")):
            return
    else:
        return

    from app.db import get_engine

    engine = get_engine()
    async with engine.connect() as connection:
        await connection.exec_driver_sql("LISTEN dispatch_jobs")
        raw_connection = connection.driver_connection
        event = asyncio.Event()

        def on_notify(_connection, _pid, _channel, _payload) -> None:
            event.set()
            if wake_queue is not None:
                try:
                    wake_queue.put_nowait(None)
                except Exception:
                    pass

        raw_connection.add_listener("dispatch_jobs", on_notify)
        while not stop_event.is_set():
            event.clear()
            try:
                await asyncio.wait_for(event.wait(), timeout=1.0)
            except TimeoutError:
                pass
        raw_connection.remove_listener("dispatch_jobs", on_notify)


DEFAULT_WORKER_CONCURRENCY = 4


def _worker_concurrency(session_factory=None) -> int:
    try:
        maker = resolve_session_maker(session_factory or get_session_factory)
        bind = maker.kw.get("bind")
        if bind is not None and getattr(bind.dialect, "name", None) == "sqlite":
            return 1
    except Exception:
        return 1
    return DEFAULT_WORKER_CONCURRENCY


def _notify_supported() -> bool:
    url = get_settings().database_url or ""
    return url.startswith(("postgresql+asyncpg", "postgresql://"))


async def _worker_loop(
    worker_id: str,
    session_factory=None,
    stop_event=None,
    wake_queue: asyncio.Queue | None = None,
    job_types: tuple[str, ...] | None = None,
    idle_timeout: float = 0.5,
) -> None:
    while stop_event is None or not stop_event.is_set():
        try:
            ran = await run_job_once(
                session_factory=session_factory, worker_id=worker_id, job_types=job_types
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("worker loop failed")
            ran = False
        if not ran:
            if wake_queue is not None:
                try:
                    await asyncio.wait_for(wake_queue.get(), timeout=idle_timeout)
                except TimeoutError:
                    pass
            else:
                await asyncio.sleep(0.1 if stop_event is None else idle_timeout)


async def run_worker_forever(
    stop_event: asyncio.Event | None = None,
    session_factory=None,
    concurrency: int | None = None,
) -> None:
    base_id = f"worker-{uuid.uuid4()}"
    listener_task = None
    split_queues = stop_event is not None and _notify_supported()
    wake_queue = asyncio.Queue() if split_queues else None
    if split_queues:
        listener_task = asyncio.create_task(listen_dispatch_jobs(stop_event, wake_queue))
    if split_queues:
        # Keep optional LLM delay classification out of the dispatch pool so a
        # slow Groq call can never delay READY -> offer dispatch.
        workers = [
            asyncio.create_task(
                _worker_loop(
                    f"{base_id}-{index}",
                    session_factory,
                    stop_event,
                    wake_queue,
                    job_types=("dispatch", "offer_timeout"),
                )
            )
            for index in range(concurrency or _worker_concurrency(session_factory))
        ]
        workers.append(
            asyncio.create_task(
                _worker_loop(
                    f"{base_id}-classify",
                    session_factory,
                    stop_event,
                    None,
                    job_types=("classify",),
                    idle_timeout=1.0,
                )
            )
        )
    else:
        workers = [
            asyncio.create_task(_worker_loop(f"{base_id}-{index}", session_factory, stop_event))
            for index in range(concurrency or _worker_concurrency(session_factory))
        ]
    try:
        await asyncio.gather(*workers)
    finally:
        for task in workers:
            if not task.done():
                task.cancel()
        await asyncio.gather(*workers, return_exceptions=True)
        if listener_task is not None:
            listener_task.cancel()
            with suppress(asyncio.CancelledError):
                await listener_task


async def reconcile_rider_loads(session_factory=None) -> int:
    factory = session_factory or get_session_factory
    session_maker = resolve_session_maker(factory)
    async with session_maker() as session:
        riders = (await session.scalars(select(Rider))).all()
        reconciled = 0
        for rider in riders:
            count = await session.scalar(
                select(func.count(Assignment.id)).where(
                    Assignment.rider_id == rider.id,
                    Assignment.status == "active",
                )
            )
            rider.active_load = int(count or 0)
            reconciled += 1
        await session.commit()
        return reconciled


def _database_now(session: AsyncSession) -> datetime:
    now = datetime.now(UTC)
    if session.bind.dialect.name == "sqlite":
        return now.replace(tzinfo=None)
    return now


async def _batch_already_accepted(
    session: AsyncSession, offer: Offer, sibling: Offer, rider_id: str
) -> dict | None:
    if (
        offer.status != "accepted"
        or sibling.status != "accepted"
        or offer.rider_id != rider_id
        or sibling.rider_id != rider_id
        or sibling.batch_with != offer.id
    ):
        return None
    order = await session.scalar(select(Order).where(Order.id == offer.order_id))
    if order is None or order.status != "READY" or order.assigned_rider_id != rider_id:
        return None
    return {
        "ok": True,
        "order_id": offer.order_id,
        "rider_id": rider_id,
        "order_ids": [offer.order_id, sibling.order_id],
    }


async def _accept_batched_offer(
    session: AsyncSession, offer: Offer, rider_id: str, now: datetime
) -> dict:
    offer_id = offer.id
    offer_order_id = offer.order_id
    sibling_id = offer.batch_with
    sibling = await session.scalar(select(Offer).where(Offer.id == sibling_id))
    if sibling is None or sibling.rider_id != rider_id:
        raise DispatchConflict("OFFER_NOT_PENDING", "Offer is not pending")
    sibling_order_id = sibling.order_id

    already = await _batch_already_accepted(session, offer, sibling, rider_id)
    if already is not None:
        return already

    now_utc = datetime.now(UTC)
    if _is_expired(offer.expires_at, now_utc) or _is_expired(sibling.expires_at, now_utc):
        raise DispatchConflict("OFFER_EXPIRED", "Offer has expired")

    offer_ids = sorted([offer_id, sibling_id])
    result = await session.execute(
        update(Offer)
        .where(
            Offer.id.in_(offer_ids),
            Offer.rider_id == rider_id,
            Offer.status == "pending",
            Offer.expires_at > now,
        )
        .values(status="accepted", accepted_at=now)
    )
    if result.rowcount != 2:
        await session.rollback()
        current_offer = await session.scalar(select(Offer).where(Offer.id == offer_id))
        current_sibling = await session.scalar(select(Offer).where(Offer.id == sibling_id))
        if current_offer is not None and current_sibling is not None:
            already = await _batch_already_accepted(
                session, current_offer, current_sibling, rider_id
            )
            if already is not None:
                return already
            check_now = datetime.now(UTC)
            if _is_expired(current_offer.expires_at, check_now) or _is_expired(
                current_sibling.expires_at, check_now
            ):
                raise DispatchConflict("OFFER_EXPIRED", "Offer has expired")
        raise DispatchConflict("OFFER_NOT_PENDING", "Offer is not pending")

    order_ids = sorted([offer_order_id, sibling_order_id])
    order_result = await session.execute(
        update(Order)
        .where(
            Order.id.in_(order_ids),
            Order.status == "READY",
            Order.assigned_rider_id.is_(None),
        )
        .values(assigned_rider_id=rider_id, updated_at=now)
    )
    if order_result.rowcount != 2:
        await session.rollback()
        raise DispatchConflict("ORDER_ALREADY_ASSIGNED", "Order is already assigned")

    rider_result = await session.execute(
        update(Rider)
        .where(Rider.id == rider_id, Rider.active_load + 2 <= Rider.capacity)
        .values(active_load=Rider.active_load + 2, status="online")
    )
    if rider_result.rowcount != 1:
        await session.rollback()
        raise DispatchConflict("CAPACITY_EXCEEDED", "Rider capacity exceeded")

    session.add_all(
        [
            Assignment(order_id=offer_order_id, rider_id=rider_id, status="active"),
            Assignment(order_id=sibling_order_id, rider_id=rider_id, status="active"),
        ]
    )
    await session.commit()
    await _bump_rider_load_mirror(rider_id, 2)
    await _publish_accepted_events(session, (offer_order_id, sibling_order_id))
    return {
        "ok": True,
        "order_id": offer_order_id,
        "rider_id": rider_id,
        "order_ids": [offer_order_id, sibling_order_id],
    }


async def accept_offer(rider_id: str, offer_id: str, session_factory=None) -> dict:
    factory = session_factory or get_session_factory
    session_maker = resolve_session_maker(factory)
    async with session_maker() as session:
        now = _database_now(session)
        offer = await session.scalar(select(Offer).where(Offer.id == offer_id))
        if offer is None:
            raise DispatchConflict("OFFER_NOT_PENDING", "Offer is not pending")

        if offer.rider_id != rider_id:
            raise DispatchConflict("OFFER_NOT_PENDING", "Offer belongs to another rider")

        if offer.batch_with is not None:
            return await _accept_batched_offer(session, offer, rider_id, now)

        if _is_expired(offer.expires_at, datetime.now(UTC)):
            # Expiry is owned by the offer_timeout job; a late accept must not
            # steal that side effect or the order could lose its re-dispatch.
            raise DispatchConflict("OFFER_EXPIRED", "Offer has expired")

        result = await session.execute(
            update(Offer)
            .where(
                Offer.id == offer_id,
                Offer.rider_id == rider_id,
                Offer.status == "pending",
                Offer.expires_at > now,
            )
            .values(status="accepted", accepted_at=now)
        )
        if result.rowcount != 1:
            await session.rollback()
            current = await session.scalar(select(Offer).where(Offer.id == offer_id))
            current_expires = current.expires_at if current else None
            if current_expires is not None and _is_expired(current_expires, datetime.now(UTC)):
                raise DispatchConflict("OFFER_EXPIRED", "Offer has expired")
            raise DispatchConflict("OFFER_NOT_PENDING", "Offer is not pending")

        order = await session.scalar(select(Order).where(Order.id == offer.order_id))
        if order is None:
            await session.rollback()
            raise DispatchConflict("ORDER_ALREADY_ASSIGNED", "Order is already assigned")

        order_result = await session.execute(
            update(Order)
            .where(
                Order.id == offer.order_id,
                Order.status == "READY",
                Order.assigned_rider_id.is_(None),
            )
            .values(assigned_rider_id=rider_id, updated_at=now)
        )
        if order_result.rowcount != 1:
            await session.rollback()
            raise DispatchConflict("ORDER_ALREADY_ASSIGNED", "Order is already assigned")

        rider_result = await session.execute(
            update(Rider)
            .where(Rider.id == rider_id, Rider.active_load < Rider.capacity)
            .values(active_load=Rider.active_load + 1, status="online")
        )
        if rider_result.rowcount != 1:
            await session.rollback()
            raise DispatchConflict("CAPACITY_EXCEEDED", "Rider capacity exceeded")

        order_id_accepted = offer.order_id
        session.add(Assignment(order_id=order_id_accepted, rider_id=rider_id, status="active"))
        await session.commit()
        await _bump_rider_load_mirror(rider_id, 1)
        await _publish_accepted_events(session, (order_id_accepted,))

        return {"ok": True, "order_id": order_id_accepted, "rider_id": rider_id}
