"""Prove-first regression tests for V7: simulator must ignore foreign orders."""

import importlib.util
import json
from pathlib import Path

import httpx
import pytest


def _load_simulator():
    path = Path(__file__).resolve().parent.parent / "scripts" / "simulate.py"
    spec = importlib.util.spec_from_file_location("simulate", path)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


@pytest.mark.asyncio
async def test_sim_ignores_foreign_offer_and_waits_for_all_own_orders():
    simulate = _load_simulator()

    foreign_order_id = "foreign-order-1"
    foreign_offer_id = "foreign-offer-1"

    own_order_ids: list[str] = []
    ready_own_orders: set[str] = set()
    delivered_own_orders: set[str] = set()
    foreign_accept_calls: list[str] = []
    foreign_status_calls: list[str] = []
    own_accept_calls: list[str] = []
    offer_to_order: dict[str, str] = {foreign_offer_id: foreign_order_id}
    accepted_offers: set[str] = set()

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        method = request.method

        if method == "POST" and path == "/api/eval/actors":
            return httpx.Response(
                200,
                json={
                    "riders": [{"id": "r1", "token": "rider-tok"}],
                    "restaurants": [{"id": "rest1", "token": "rest-tok"}],
                    "customers": [
                        {"id": "c1", "token": "cust-tok-1"},
                        {"id": "c2", "token": "cust-tok-2"},
                    ],
                },
            )

        if method == "POST" and path == "/api/riders/r1/location":
            return httpx.Response(200, json={"ok": True})

        if method == "POST" and path == "/api/orders":
            order_id = f"own-order-{len(own_order_ids) + 1}"
            own_order_ids.append(order_id)
            offer_to_order[f"offer-{order_id}"] = order_id
            return httpx.Response(
                201,
                json={"id": order_id, "total": 10000, "status": "PLACED"},
            )

        if method == "POST" and path == "/api/payments/webhook":
            return httpx.Response(200, json={"received": True})

        if method == "POST" and path.startswith("/api/orders/") and path.endswith("/status"):
            order_id = path.split("/")[3]
            payload = json.loads(request.content.decode("utf-8"))
            status = payload["status"]
            if order_id == foreign_order_id:
                foreign_status_calls.append(status)
            elif status == "READY":
                ready_own_orders.add(order_id)
            elif status == "DELIVERED":
                delivered_own_orders.add(order_id)
            return httpx.Response(200, json={"id": order_id, "status": status})

        if method == "GET" and path == "/api/riders/r1/offers":
            offers = []
            # Foreign offer is always visible to this rider (simulating dispatch
            # handing an old READY-unassigned order to a sim rider mid-run).
            if foreign_offer_id not in accepted_offers:
                offers.append({"offer_id": foreign_offer_id, "order_id": foreign_order_id})
            for order_id in own_order_ids:
                offer_id = f"offer-{order_id}"
                if order_id not in ready_own_orders or offer_id in accepted_offers:
                    continue
                # Hold back the second own order until the first own order is delivered,
                # so accepting the foreign order makes len(delivered) hit 2 early.
                if order_id == "own-order-2" and "own-order-1" not in delivered_own_orders:
                    continue
                offers.append({"offer_id": offer_id, "order_id": order_id})
            return httpx.Response(200, json={"offers": offers})

        if (
            method == "POST"
            and path.startswith("/api/riders/r1/offers/")
            and path.endswith("/accept")
        ):
            offer_id = path.split("/")[5]
            accepted_offers.add(offer_id)
            order_id = offer_to_order[offer_id]
            if offer_id == foreign_offer_id:
                foreign_accept_calls.append(offer_id)
            else:
                own_accept_calls.append(offer_id)
            return httpx.Response(200, json={"ok": True, "order_id": order_id, "rider_id": "r1"})

        return httpx.Response(404, json={"detail": f"unhandled {method} {path}"})

    result = await simulate.run_simulation(
        base_url="http://test",
        orders=2,
        riders=1,
        restaurants=1,
        capacity=2,
        accept_delay_max=0.1,
        ping_interval=0.05,
        poll_interval=0.05,
        order_timeout=10.0,
        assert_p95=False,
        transport=httpx.MockTransport(handler),
    )

    assert foreign_accept_calls == []
    assert foreign_status_calls == []
    assert delivered_own_orders == {"own-order-1", "own-order-2"}
    assert result.ok is True
    assert result.delivered == 2
    assert result.assignments == 2
    assert result.double_assignments == 0
    assert result.capacity_violations == 0


@pytest.mark.asyncio
async def test_sim_accept_later_ignores_foreign_order_id_in_accept_response():
    simulate = _load_simulator()

    foreign_order_id = "foreign-order-99"
    foreign_status_calls: list[str] = []
    delivered_own_orders: set[str] = set()
    accepted_offers: set[str] = set()
    ready_own_orders: set[str] = set()
    own_order_ids: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        method = request.method

        if method == "POST" and path == "/api/eval/actors":
            return httpx.Response(
                200,
                json={
                    "riders": [{"id": "r1", "token": "rider-tok"}],
                    "restaurants": [{"id": "rest1", "token": "rest-tok"}],
                    "customers": [{"id": "c1", "token": "cust-tok-1"}],
                },
            )

        if method == "POST" and path == "/api/riders/r1/location":
            return httpx.Response(200, json={"ok": True})

        if method == "POST" and path == "/api/orders":
            order_id = "own-order-1"
            own_order_ids.append(order_id)
            return httpx.Response(201, json={"id": order_id, "total": 10000, "status": "PLACED"})

        if method == "POST" and path == "/api/payments/webhook":
            return httpx.Response(200, json={"received": True})

        if method == "POST" and path.startswith("/api/orders/") and path.endswith("/status"):
            order_id = path.split("/")[3]
            status = json.loads(request.content.decode("utf-8"))["status"]
            if order_id == foreign_order_id:
                foreign_status_calls.append(status)
            elif status == "READY":
                ready_own_orders.add(order_id)
            elif status == "DELIVERED":
                delivered_own_orders.add(order_id)
            return httpx.Response(200, json={"id": order_id, "status": status})

        if method == "GET" and path == "/api/riders/r1/offers":
            offers = []
            if "own-order-1" in ready_own_orders:
                if "sneaky-offer" not in accepted_offers:
                    # Claims to be for own-order-1, but /accept responds with foreign-order-99.
                    offers.append({"offer_id": "sneaky-offer", "order_id": "own-order-1"})
                elif "real-offer" not in accepted_offers:
                    offers.append({"offer_id": "real-offer", "order_id": "own-order-1"})
            return httpx.Response(200, json={"offers": offers})

        if (
            method == "POST"
            and path.startswith("/api/riders/r1/offers/")
            and path.endswith("/accept")
        ):
            offer_id = path.split("/")[5]
            accepted_offers.add(offer_id)
            if offer_id == "sneaky-offer":
                return httpx.Response(
                    200, json={"ok": True, "order_id": foreign_order_id, "rider_id": "r1"}
                )
            return httpx.Response(
                200, json={"ok": True, "order_id": "own-order-1", "rider_id": "r1"}
            )

        return httpx.Response(404, json={"detail": f"unhandled {method} {path}"})

    result = await simulate.run_simulation(
        base_url="http://test",
        orders=1,
        riders=1,
        restaurants=1,
        capacity=2,
        accept_delay_max=0.1,
        ping_interval=0.05,
        poll_interval=0.05,
        order_timeout=10.0,
        assert_p95=False,
        transport=httpx.MockTransport(handler),
    )

    assert foreign_status_calls == []
    assert delivered_own_orders == {"own-order-1"}
    assert result.ok is True
    assert result.delivered == 1
    assert result.assignments == 1
    assert result.double_assignments == 0
