"""G2 black-box load simulator for Tomato Live.

Drives the public HTTP contract only (plus an optional read-only DB invariant
check when a database URL is supplied). Scenario per SPEC §13:

* create eval actors (riders, restaurants, customers) via the eval hook
* 100 riders random-walk and ping every 5s
* restaurants accept and mark orders READY
* customers pay through the signed payment webhook
* riders poll pending offers and accept after a random 1-25s delay
* riders pick up and deliver accepted orders

Asserts: zero double assignment, capacity never exceeded, every order reaches
DELIVERED, active_load == COUNT(active assignments) when DB access is given,
and p95 READY -> first offer < 2s.

Usage:
    python scripts/simulate.py --orders 200 --riders 100 --base http://localhost:8000
"""

import argparse
import asyncio
import hashlib
import hmac
import json
import math
import os
import random
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime

import httpx

DEFAULT_WEBHOOK_SECRET = "whsec_aiopen_r2_test"


def percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    index = math.ceil((pct / 100.0) * len(ordered)) - 1
    return ordered[max(0, min(len(ordered) - 1, index))]


def accept_due_at(last_poll_at: float, discovered_at: float, delay: float) -> float:
    """Anchor the accept delay at the previous empty poll.

    The offer was created after the previous poll query, so scheduling from that
    earlier timestamp keeps the effective delay within the requested 1-25s range
    while still landing before the 30s offer expiry. Never accept less than one
    second after discovering the offer.
    """
    return max(discovered_at + 1.0, last_poll_at + delay)


@dataclass
class SimulationResult:
    orders: int
    riders: int
    delivered: int
    assignments: int
    double_assignments: int
    capacity_violations: int
    p95_ready_to_offer: float
    p50_ready_to_offer: float = 0.0
    max_ready_to_offer: float = 0.0
    ready_to_offer_samples: list[float] = field(default_factory=list)
    db_invariants: dict = field(default_factory=dict)
    p95_target: float = 2.0
    p95_enforced: bool = True

    @property
    def p95_ok(self) -> bool:
        return not self.p95_enforced or self.p95_ready_to_offer <= self.p95_target

    @property
    def ok(self) -> bool:
        return (
            self.double_assignments == 0
            and self.capacity_violations == 0
            and self.delivered == self.orders
            and self.p95_ok
            and not any(
                self.db_invariants.get(key)
                for key in ("double_assignment", "load_mismatch", "over_capacity", "not_delivered")
            )
        )


def sign(secret: str, body: bytes) -> str:
    timestamp = int(time.time())
    signature = hmac.new(
        secret.encode("utf-8"), str(timestamp).encode("ascii") + b"." + body, hashlib.sha256
    ).hexdigest()
    return f"t={timestamp},v1={signature}"


async def _json(response: httpx.Response, context: str) -> dict:
    if response.status_code >= 400:
        raise RuntimeError(f"{context} failed: {response.status_code} {response.text[:300]}")
    return response.json()


async def _post(client, path, token, payload, context, headers=None):
    request_headers = {"Authorization": f"Bearer {token}"}
    if headers:
        request_headers.update(headers)
    return await _json(await client.post(path, json=payload, headers=request_headers), context)


async def _get(client, path, token, context):
    return await _json(
        await client.get(path, headers={"Authorization": f"Bearer {token}"}), context
    )


async def _pay(client, order: dict, secret: str, context: str) -> None:
    body = {
        "id": f"evt-{uuid.uuid4().hex}",
        "type": "payment.succeeded",
        "data": {"order_id": order["id"], "amount": order["total"]},
    }
    raw = json.dumps(body, separators=(",", ":")).encode("utf-8")
    response = await client.post(
        "/api/payments/webhook",
        content=raw,
        headers={"X-Signature": sign(secret, raw), "Content-Type": "application/json"},
    )
    await _json(response, context)


def _as_aware_datetime(value) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    if value.tzinfo is None:
        from datetime import UTC

        value = value.replace(tzinfo=UTC)
    return value


async def run_simulation(
    base_url: str = "http://localhost:8000",
    orders: int = 200,
    riders: int = 100,
    restaurants: int = 5,
    capacity: int = 2,
    accept_delay_max: float = 25.0,
    ping_interval: float = 5.0,
    poll_interval: float = 8.0,
    order_timeout: float = 180.0,
    p95_target: float = 2.0,
    assert_p95: bool = True,
    webhook_secret: str | None = None,
    transport: httpx.AsyncBaseTransport | None = None,
    db_invariant_check=None,
    create_concurrency: int = 4,
) -> SimulationResult:
    secret = webhook_secret or os.getenv("WEBHOOK_SECRET") or DEFAULT_WEBHOOK_SECRET
    near = {"lat": 12.9716, "lng": 77.5946}

    limits = httpx.Limits(max_connections=300, max_keepalive_connections=100)
    async with httpx.AsyncClient(
        base_url=base_url, transport=transport, timeout=30.0, limits=limits
    ) as client:
        actors = await _json(
            await client.post(
                "/api/eval/actors",
                json={
                    "riders": riders,
                    "restaurants": restaurants,
                    "customers": orders,
                    "near": near,
                    "rider_capacity": capacity,
                },
            ),
            "eval actors",
        )

        rider_tokens = {item["id"]: item["token"] for item in actors["riders"]}
        restaurant_tokens = [item["token"] for item in actors["restaurants"]]
        customer_tokens = [item["token"] for item in actors["customers"]]
        restaurant_infos = actors["restaurants"]

        active_per_rider: dict[str, set[str]] = {rider_id: set() for rider_id in rider_tokens}
        max_active_per_rider: dict[str, int] = {rider_id: 0 for rider_id in rider_tokens}
        accepted_per_order: dict[str, int] = {}
        ready_at: dict[str, float] = {}
        first_offer_at: dict[str, float] = {}
        delivered: set[str] = set()
        all_order_ids: list[str] = []
        own_order_ids: set[str] = set()
        stop = asyncio.Event()
        riders_ready = asyncio.Event()
        rider_ready_count = 0
        create_semaphore = asyncio.Semaphore(max(1, create_concurrency))

        async def ping_loop(rider_id: str, token: str) -> None:
            nonlocal rider_ready_count
            lat, lng = near["lat"], near["lng"]
            first_ping = True
            while not stop.is_set():
                lat += random.uniform(-0.0005, 0.0005)
                lng += random.uniform(-0.0005, 0.0005)
                try:
                    await client.post(
                        f"/api/riders/{rider_id}/location",
                        json={"lat": lat, "lng": lng, "speed_kmh": random.uniform(8, 40)},
                        headers={"Authorization": f"Bearer {token}"},
                    )
                except (httpx.HTTPError, RuntimeError):
                    pass
                if first_ping:
                    first_ping = False
                    rider_ready_count += 1
                    if rider_ready_count >= len(rider_tokens):
                        riders_ready.set()
                await asyncio.sleep(ping_interval)

        async def offer_poll_loop(rider_id: str, token: str) -> None:
            attempted: set[str] = set()
            accept_tasks: set[asyncio.Task] = set()
            last_poll_at = time.perf_counter()

            async def accept_later(offer: dict, due_at: float) -> None:
                order_id = offer["order_id"]
                wait = max(0.0, due_at - time.perf_counter())
                if wait > 0:
                    await asyncio.sleep(wait)
                try:
                    accepted = await _post(
                        client,
                        f"/api/riders/{rider_id}/offers/{offer['offer_id']}/accept",
                        token,
                        {},
                        "accept offer",
                    )
                except (RuntimeError, httpx.HTTPError):
                    return
                accepted_order_id = accepted.get("order_id", order_id)
                if accepted_order_id not in own_order_ids:
                    return
                accepted_per_order[accepted_order_id] = (
                    accepted_per_order.get(accepted_order_id, 0) + 1
                )
                if accepted_order_id not in delivered:
                    active_per_rider[rider_id].add(accepted_order_id)
                    max_active_per_rider[rider_id] = max(
                        max_active_per_rider[rider_id], len(active_per_rider[rider_id])
                    )
                try:
                    await _post(
                        client,
                        f"/api/orders/{accepted_order_id}/status",
                        token,
                        {"status": "PICKED_UP"},
                        "pickup",
                    )
                    await _post(
                        client,
                        f"/api/orders/{accepted_order_id}/status",
                        token,
                        {"status": "DELIVERED"},
                        "deliver",
                    )
                except (RuntimeError, httpx.HTTPError):
                    return
                delivered.add(accepted_order_id)
                active_per_rider[rider_id].discard(accepted_order_id)

            try:
                while not stop.is_set():
                    poll_started_at = time.perf_counter()
                    try:
                        offers = (
                            await _get(
                                client, f"/api/riders/{rider_id}/offers", token, "list offers"
                            )
                        )["offers"]
                    except (RuntimeError, httpx.HTTPError):
                        offers = None

                    discovered_at = time.perf_counter()
                    if offers is not None:
                        for offer in offers:
                            order_id = offer["order_id"]
                            if order_id not in own_order_ids:
                                continue
                            if order_id not in first_offer_at:
                                first_offer_at[order_id] = time.perf_counter()
                            offer_id = offer["offer_id"]
                            if offer_id in attempted:
                                continue
                            attempted.add(offer_id)
                            delay = random.uniform(1.0, max(1.0, accept_delay_max))
                            due_at = accept_due_at(last_poll_at, discovered_at, delay)
                            task = asyncio.create_task(accept_later(offer, due_at))
                            accept_tasks.add(task)
                            task.add_done_callback(accept_tasks.discard)
                        last_poll_at = poll_started_at

                    await asyncio.sleep(poll_interval)
            finally:
                for task in list(accept_tasks):
                    task.cancel()
                await asyncio.gather(*accept_tasks, return_exceptions=True)

        async def order_loop(index: int) -> None:
            customer = customer_tokens[index % len(customer_tokens)]
            restaurant = restaurant_tokens[index % len(restaurant_tokens)]
            restaurant_info = restaurant_infos[index % len(restaurant_infos)]
            payload = {
                "restaurant_id": restaurant_info["id"],
                "delivery_lat": near["lat"] + random.uniform(-0.02, 0.02),
                "delivery_lng": near["lng"] + random.uniform(-0.02, 0.02),
                "total": random.randint(10000, 90000),
            }
            async with create_semaphore:
                order = await _post(
                    client,
                    "/api/orders",
                    customer,
                    payload,
                    "create order",
                    headers={"Idempotency-Key": f"sim-{index}-{uuid.uuid4().hex}"},
                )
                all_order_ids.append(order["id"])
                own_order_ids.add(order["id"])
                await _pay(client, order, secret, "pay order")
                await _post(
                    client,
                    f"/api/orders/{order['id']}/status",
                    restaurant,
                    {"status": "ACCEPTED"},
                    "accept",
                )
                await _post(
                    client,
                    f"/api/orders/{order['id']}/status",
                    restaurant,
                    {"status": "READY"},
                    "ready",
                )
                ready_at[order["id"]] = time.perf_counter()

        rider_tasks: list[asyncio.Task] = []
        for rider_id, token in rider_tokens.items():
            rider_tasks.append(asyncio.create_task(ping_loop(rider_id, token)))
            rider_tasks.append(asyncio.create_task(offer_poll_loop(rider_id, token)))

        order_tasks: list[asyncio.Task] = []
        try:
            await asyncio.wait_for(riders_ready.wait(), timeout=30.0)
            order_tasks = [asyncio.create_task(order_loop(i)) for i in range(orders)]
            await asyncio.gather(*order_tasks)

            deadline = time.perf_counter() + order_timeout
            while len(delivered) < orders and time.perf_counter() < deadline:
                await asyncio.sleep(0.2)
        finally:
            stop.set()
            for task in order_tasks:
                if not task.done():
                    task.cancel()
            for task in rider_tasks:
                task.cancel()
            awaited = order_tasks + rider_tasks
            if awaited:
                await asyncio.gather(*awaited, return_exceptions=True)

        samples = [
            max(0.0, first_offer_at[order_id] - ready_at[order_id])
            for order_id in first_offer_at
            if order_id in ready_at
        ]

        result = SimulationResult(
            orders=orders,
            riders=riders,
            delivered=len(delivered),
            assignments=sum(accepted_per_order.values()),
            double_assignments=sum(1 for count in accepted_per_order.values() if count > 1),
            capacity_violations=sum(
                max(0, peak - capacity) for peak in max_active_per_rider.values()
            ),
            p95_ready_to_offer=round(percentile(samples, 95), 3),
            p50_ready_to_offer=round(percentile(samples, 50), 3),
            max_ready_to_offer=round(max(samples) if samples else 0.0, 3),
            ready_to_offer_samples=samples,
            p95_target=p95_target,
            p95_enforced=assert_p95,
        )

        if db_invariant_check is not None:
            db_data = dict(await db_invariant_check(list(all_order_ids)))
            db_samples = db_data.pop("ready_to_offer_samples", None)
            db_p95 = db_data.pop("p95_ready_to_offer", None)
            result.db_invariants = db_data
            if db_samples:
                samples = [float(sample) for sample in db_samples]
                result.ready_to_offer_samples = samples
                result.p95_ready_to_offer = round(
                    float(db_p95) if db_p95 is not None else percentile(samples, 95), 3
                )
                result.p50_ready_to_offer = round(percentile(samples, 50), 3)
                result.max_ready_to_offer = round(max(samples), 3)

        if assert_p95 and samples and result.p95_ready_to_offer > p95_target:
            raise AssertionError(
                f"p95 READY->offer {result.p95_ready_to_offer:.3f}s exceeded {p95_target}s"
            )
        if not result.ok:
            raise AssertionError(
                f"simulation invariants failed: double={result.double_assignments} "
                f"capacity={result.capacity_violations} delivered={result.delivered}/{result.orders} "
                f"p95={result.p95_ready_to_offer}s@{p95_target}s db={result.db_invariants}"
            )
        return result


def print_summary(result: SimulationResult) -> None:
    rows = [
        ("orders", result.orders),
        ("riders", result.riders),
        ("delivered", f"{result.delivered}/{result.orders}"),
        ("assignments", result.assignments),
        ("double assignments", result.double_assignments),
        ("capacity violations", result.capacity_violations),
        ("READY->offer samples", len(result.ready_to_offer_samples)),
        ("p50 READY->offer (s)", result.p50_ready_to_offer),
        ("p95 READY->offer (s)", result.p95_ready_to_offer),
        ("max READY->offer (s)", result.max_ready_to_offer),
    ]
    invariant_labels = {
        "double_assignment": "DB double assignment rows",
        "load_mismatch": "DB active_load != COUNT(active)",
        "over_capacity": "DB over-capacity riders",
        "not_delivered": "DB orders not DELIVERED",
    }
    for key, value in result.db_invariants.items():
        rows.append((invariant_labels.get(key, key), value))
    width = max(len(label) for label, _ in rows)
    print("Tomato Live simulation summary")
    print("-" * (width + 16))
    for label, value in rows:
        print(f"{label.ljust(width)} : {value}")
    print("-" * (width + 16))

    db = result.db_invariants
    checks = [
        ("zero double assignments", result.double_assignments == 0, result.double_assignments),
        ("capacity never exceeded", result.capacity_violations == 0, result.capacity_violations),
        (
            "all orders DELIVERED",
            result.delivered == result.orders,
            f"{result.delivered}/{result.orders}",
        ),
        (
            "p95 READY->offer < target",
            result.p95_ok,
            f"{result.p95_ready_to_offer}s < {result.p95_target}s"
            if result.p95_enforced
            else "p95 approximate (discovery-based, no --db-url) — not asserted",
        ),
    ]
    if db:
        checks.extend(
            [
                (
                    "DB double assignment == 0",
                    db.get("double_assignment", 0) == 0,
                    db.get("double_assignment", 0),
                ),
                ("DB capacity OK", db.get("over_capacity", 0) == 0, db.get("over_capacity", 0)),
                (
                    "DB active_load == COUNT(active)",
                    db.get("load_mismatch", 0) == 0,
                    db.get("load_mismatch", 0),
                ),
                (
                    "DB all orders DELIVERED",
                    db.get("not_delivered", 0) == 0,
                    db.get("not_delivered", 0),
                ),
            ]
        )
    for label, passed, detail in checks:
        print(f"ASSERT {label}: {'PASS' if passed else 'FAIL'} ({detail})")
    print("RESULT:", "PASS" if result.ok else "FAIL")


async def db_invariant_check(db_url: str, order_ids: list[str]):
    from sqlalchemy import bindparam, text
    from sqlalchemy.ext.asyncio import create_async_engine

    from app.db import _async_database_url, _postgres_ssl

    engine = create_async_engine(
        _async_database_url(db_url),
        connect_args={"ssl": _postgres_ssl(db_url)} if db_url.startswith("postgres") else {},
    )
    try:
        async with engine.connect() as connection:
            double_assignment = await connection.scalar(
                text(
                    "SELECT COUNT(*) FROM (SELECT order_id FROM assignments "
                    "WHERE status = 'active' GROUP BY order_id HAVING COUNT(*) > 1) AS dupes"
                )
            )
            load_mismatch = await connection.scalar(
                text(
                    "SELECT COUNT(*) FROM riders r WHERE r.active_load <> ("
                    "SELECT COUNT(*) FROM assignments a "
                    "WHERE a.rider_id = r.id AND a.status = 'active')"
                )
            )
            over_capacity = await connection.scalar(
                text("SELECT COUNT(*) FROM riders WHERE active_load > capacity")
            )
            not_delivered = await connection.scalar(
                text(
                    "SELECT COUNT(*) FROM orders WHERE id IN :ids AND status <> 'DELIVERED'"
                ).bindparams(bindparam("ids", expanding=True)),
                {"ids": order_ids or [""]},
            )
            latency_rows = (
                await connection.execute(
                    text(
                        "SELECT o.id, "
                        "(SELECT MIN(e.at) FROM order_events e "
                        " WHERE e.order_id = o.id AND e.to_status = 'READY') AS ready_at, "
                        "(SELECT MIN(of.created_at) FROM offers of "
                        " WHERE of.order_id = o.id) AS offer_at "
                        "FROM orders o WHERE o.id IN :ids"
                    ).bindparams(bindparam("ids", expanding=True)),
                    {"ids": order_ids or [""]},
                )
            ).all()
        samples: list[float] = []
        for _order_id, ready_raw, offer_raw in latency_rows:
            ready_dt = _as_aware_datetime(ready_raw)
            offer_dt = _as_aware_datetime(offer_raw)
            if ready_dt is None or offer_dt is None:
                continue
            samples.append(max(0.0, (offer_dt - ready_dt).total_seconds()))
        return {
            "double_assignment": int(double_assignment or 0),
            "load_mismatch": int(load_mismatch or 0),
            "over_capacity": int(over_capacity or 0),
            "not_delivered": int(not_delivered or 0),
            "p95_ready_to_offer": round(percentile(samples, 95), 3),
            "ready_to_offer_samples": samples,
        }
    finally:
        await engine.dispose()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Tomato Live black-box simulator")
    parser.add_argument("--base", default="http://localhost:8000", help="Base URL of the API")
    parser.add_argument("--orders", type=int, default=200)
    parser.add_argument("--riders", type=int, default=100)
    parser.add_argument("--restaurants", type=int, default=5)
    parser.add_argument("--capacity", type=int, default=2)
    parser.add_argument("--accept-delay-max", type=float, default=25.0)
    parser.add_argument("--order-timeout", type=float, default=180.0)
    parser.add_argument("--p95-target", type=float, default=2.0)
    parser.add_argument(
        "--db-url", default=os.getenv("DATABASE_URL"), help="Optional DB for invariants"
    )
    parser.add_argument("--webhook-secret", default=None)
    return parser.parse_args()


async def main() -> None:
    args = parse_args()
    check = (lambda order_ids: db_invariant_check(args.db_url, order_ids)) if args.db_url else None
    result = await run_simulation(
        base_url=args.base,
        orders=args.orders,
        riders=args.riders,
        restaurants=args.restaurants,
        capacity=args.capacity,
        accept_delay_max=args.accept_delay_max,
        order_timeout=args.order_timeout,
        p95_target=args.p95_target,
        webhook_secret=args.webhook_secret,
        db_invariant_check=check,
        assert_p95=bool(args.db_url),
    )
    print_summary(result)


if __name__ == "__main__":
    asyncio.run(main())
