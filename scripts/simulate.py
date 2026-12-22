"""G2 black-box load simulator for Tomato Live.

Drives the public HTTP contract only (plus an optional read-only DB invariant
check when a database URL is supplied). Scenario per SPEC §13:

* create eval actors (riders, restaurants, customers) via the eval hook
* 100 riders random-walk and ping every 5s
* restaurants accept and mark orders READY
* customers pay through the signed payment webhook
* riders poll pending offers and accept after a random 1-25s delay
* riders pick up and deliver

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
import os
import random
import statistics
import time
import uuid
from dataclasses import dataclass, field

import httpx

DEFAULT_WEBHOOK_SECRET = "whsec_aiopen_r2_test"


@dataclass
class SimulationResult:
    orders: int
    riders: int
    delivered: int
    assignments: int
    double_assignments: int
    capacity_violations: int
    p95_ready_to_offer: float
    ready_to_offer_samples: list[float] = field(default_factory=list)
    db_invariants: dict = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        return (
            self.double_assignments == 0
            and self.capacity_violations == 0
            and self.delivered == self.orders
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


async def run_simulation(
    base_url: str = "http://localhost:8000",
    orders: int = 200,
    riders: int = 100,
    restaurants: int = 5,
    capacity: int = 2,
    accept_delay_max: float = 25.0,
    ping_interval: float = 5.0,
    poll_interval: float = 0.25,
    order_timeout: float = 180.0,
    p95_target: float = 2.0,
    assert_p95: bool = True,
    webhook_secret: str | None = None,
    transport: httpx.AsyncBaseTransport | None = None,
    db_invariant_check=None,
) -> SimulationResult:
    secret = webhook_secret or os.getenv("WEBHOOK_SECRET") or DEFAULT_WEBHOOK_SECRET
    near = {"lat": 12.9716, "lng": 77.5946}

    async with httpx.AsyncClient(base_url=base_url, transport=transport, timeout=30.0) as client:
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

        active_per_rider: dict[str, set[str]] = {rider_id: set() for rider_id in rider_tokens}
        max_active_per_rider: dict[str, int] = {rider_id: 0 for rider_id in rider_tokens}
        accepted_per_order: dict[str, int] = {}
        ready_at: dict[str, float] = {}
        first_offer_at: dict[str, float] = {}
        delivered: set[str] = set()
        all_order_ids: list[str] = []
        stop = asyncio.Event()

        async def rider_loop(rider_id: str) -> None:
            token = rider_tokens[rider_id]
            lat, lng = near["lat"], near["lng"]
            attempted: set[str] = set()
            rider_accept_tasks: set[asyncio.Task] = set()

            async def accept_later(offer: dict) -> None:
                order_id = offer["order_id"]
                await asyncio.sleep(random.uniform(1.0, max(1.0, accept_delay_max)))
                try:
                    accepted = await _post(
                        client,
                        f"/api/riders/{rider_id}/offers/{offer['offer_id']}/accept",
                        token,
                        {},
                        "accept offer",
                    )
                except RuntimeError:
                    return
                accepted_order_id = accepted.get("order_id", order_id)
                accepted_per_order[accepted_order_id] = (
                    accepted_per_order.get(accepted_order_id, 0) + 1
                )
                if accepted_order_id not in delivered:
                    active_per_rider[rider_id].add(accepted_order_id)
                    max_active_per_rider[rider_id] = max(
                        max_active_per_rider[rider_id], len(active_per_rider[rider_id])
                    )

            try:
                while not stop.is_set():
                    lat += random.uniform(-0.0005, 0.0005)
                    lng += random.uniform(-0.0005, 0.0005)
                    try:
                        await client.post(
                            f"/api/riders/{rider_id}/location",
                            json={"lat": lat, "lng": lng, "speed_kmh": random.uniform(8, 40)},
                            headers={"Authorization": f"Bearer {token}"},
                        )
                    except httpx.HTTPError:
                        pass

                    try:
                        offers = (
                            await _get(
                                client, f"/api/riders/{rider_id}/offers", token, "list offers"
                            )
                        )["offers"]
                    except RuntimeError:
                        offers = []

                    for offer in offers:
                        order_id = offer["order_id"]
                        if order_id not in first_offer_at and order_id in ready_at:
                            first_offer_at[order_id] = time.perf_counter()
                        offer_id = offer["offer_id"]
                        if offer_id in attempted:
                            continue
                        attempted.add(offer_id)
                        task = asyncio.create_task(accept_later(offer))
                        rider_accept_tasks.add(task)
                        task.add_done_callback(rider_accept_tasks.discard)

                    await asyncio.sleep(poll_interval if offers else ping_interval)
            finally:
                for task in list(rider_accept_tasks):
                    task.cancel()
                await asyncio.gather(*rider_accept_tasks, return_exceptions=True)

        async def order_loop(index: int) -> None:
            customer = customer_tokens[index % len(customer_tokens)]
            restaurant = restaurant_tokens[index % len(restaurant_tokens)]
            restaurant_info = actors["restaurants"][index % len(actors["restaurants"])]
            payload = {
                "restaurant_id": restaurant_info["id"],
                "delivery_lat": near["lat"] + random.uniform(-0.02, 0.02),
                "delivery_lng": near["lng"] + random.uniform(-0.02, 0.02),
                "total": random.randint(10000, 90000),
            }
            order = await _post(
                client,
                "/api/orders",
                customer,
                payload,
                "create order",
                headers={"Idempotency-Key": f"sim-{index}-{uuid.uuid4().hex}"},
            )
            all_order_ids.append(order["id"])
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

            deadline = time.perf_counter() + order_timeout
            assigned_rider = None
            while time.perf_counter() < deadline:
                current = await _get(client, f"/api/orders/{order['id']}", customer, "get order")
                if current.get("assigned_rider_id"):
                    assigned_rider = current["assigned_rider_id"]
                    break
                await asyncio.sleep(poll_interval)

            if assigned_rider is None:
                return

            rider_token = rider_tokens[assigned_rider]
            await _post(
                client,
                f"/api/orders/{order['id']}/status",
                rider_token,
                {"status": "PICKED_UP"},
                "pickup",
            )
            await _post(
                client,
                f"/api/orders/{order['id']}/status",
                rider_token,
                {"status": "DELIVERED"},
                "deliver",
            )
            delivered.add(order["id"])
            active_per_rider[assigned_rider].discard(order["id"])

        rider_tasks = [asyncio.create_task(rider_loop(rider_id)) for rider_id in rider_tokens]
        order_tasks = [asyncio.create_task(order_loop(index)) for index in range(orders)]
        try:
            await asyncio.gather(*order_tasks)
        finally:
            stop.set()
            for task in rider_tasks:
                task.cancel()
            await asyncio.gather(*rider_tasks, return_exceptions=True)

        samples = [
            first_offer_at[order_id] - ready_at[order_id]
            for order_id in first_offer_at
            if order_id in ready_at
        ]
        p95 = (
            statistics.quantiles(samples, n=20)[-1]
            if len(samples) >= 20
            else (max(samples) if samples else 0.0)
        )

        result = SimulationResult(
            orders=orders,
            riders=riders,
            delivered=len(delivered),
            assignments=sum(accepted_per_order.values()),
            double_assignments=sum(1 for count in accepted_per_order.values() if count > 1),
            capacity_violations=sum(
                max(0, peak - capacity) for peak in max_active_per_rider.values()
            ),
            p95_ready_to_offer=round(p95, 3),
            ready_to_offer_samples=samples,
        )

        if db_invariant_check is not None:
            result.db_invariants = await db_invariant_check(list(all_order_ids))

        if assert_p95 and samples and p95 > p95_target:
            raise AssertionError(f"p95 READY->offer {p95:.3f}s exceeded {p95_target}s")
        if not result.ok:
            raise AssertionError(
                f"simulation invariants failed: double={result.double_assignments} "
                f"capacity={result.capacity_violations} delivered={result.delivered}/{result.orders} "
                f"db={result.db_invariants}"
            )
        return result


def print_summary(result: SimulationResult) -> None:
    rows = [
        ("orders", result.orders),
        ("riders", result.riders),
        ("delivered", result.delivered),
        ("assignments", result.assignments),
        ("double assignments", result.double_assignments),
        ("capacity violations", result.capacity_violations),
        ("p95 READY->offer (s)", result.p95_ready_to_offer),
    ]
    width = max(len(label) for label, _ in rows)
    print("Tomato Live simulation summary")
    print("-" * (width + 12))
    for label, value in rows:
        print(f"{label.ljust(width)} : {value}")
    for key, value in result.db_invariants.items():
        print(f"{key.ljust(width)} : {value}")
    print("-" * (width + 12))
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
        return {
            "double_assignment": int(double_assignment or 0),
            "load_mismatch": int(load_mismatch or 0),
            "over_capacity": int(over_capacity or 0),
            "not_delivered": int(not_delivered or 0),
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
    )
    print_summary(result)


if __name__ == "__main__":
    asyncio.run(main())
