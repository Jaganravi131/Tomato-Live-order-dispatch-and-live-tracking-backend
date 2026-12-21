import pytest
from fastapi import Depends
from httpx import ASGITransport, AsyncClient

from app.core.deps import require_role
from app.db import get_db
from app.main import create_app


def add_probe_routes(app):
    @app.post("/_test/orders")
    async def orders(user=Depends(require_role("customer", "admin"))):
        return {"role": user.role}

    @app.post("/_test/status")
    async def status(user=Depends(require_role("customer", "restaurant", "rider", "admin"))):
        return {"role": user.role}

    @app.post("/_test/location")
    async def location(user=Depends(require_role("rider", "admin"))):
        return {"role": user.role}

    @app.post("/_test/offer")
    async def offer(user=Depends(require_role("rider"))):
        return {"role": user.role}

    @app.post("/_test/support")
    async def support(user=Depends(require_role("customer", "restaurant", "rider", "admin"))):
        return {"role": user.role}

    @app.get("/_test/order")
    async def order(user=Depends(require_role("customer", "restaurant", "rider", "admin"))):
        return {"role": user.role}

    @app.get("/_test/track")
    async def track(user=Depends(require_role("customer", "restaurant", "rider", "admin"))):
        return {"role": user.role}


@pytest.fixture
async def auth_client(test_db):
    app = create_app()
    add_probe_routes(app)

    async def override_db():
        async with test_db() as session:
            yield session

    app.dependency_overrides[get_db] = override_db

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        yield client


async def register(client, role, name, **extra):
    payload = {
        "email": f"{role}@example.com",
        "password": "password123",
        "name": name,
        "role": role,
        **extra,
    }
    response = await client.post("/api/auth/register", json=payload)
    assert response.status_code == 201
    return response.json()


@pytest.mark.asyncio
async def test_register_login_and_role_tokens(auth_client):
    customer = await register(auth_client, "customer", "Customer")
    restaurant = await register(auth_client, "restaurant", "Restaurant", lat=12.9, lng=77.6)
    rider = await register(auth_client, "rider", "Rider", capacity=2)

    assert customer["role"] == "customer"
    assert restaurant["role"] == "restaurant"
    assert rider["role"] == "rider"

    login = await auth_client.post(
        "/api/auth/login", json={"email": "rider@example.com", "password": "password123"}
    )
    assert login.status_code == 200
    assert login.json()["token_type"] == "bearer"
    assert login.json()["role"] == "rider"


@pytest.mark.asyncio
async def test_register_validation_is_strict(auth_client):
    cases = [
        {"email": "bad", "password": "12345678", "name": "Rider", "role": "rider", "capacity": 1},
        {
            "email": "rider@example.com",
            "password": "123",
            "name": "Rider",
            "role": "rider",
            "capacity": 1,
        },
        {
            "email": "rider@example.com",
            "password": "12345678",
            "name": "Rider",
            "role": "rider",
            "capacity": 0,
        },
        {"email": "rest@example.com", "password": "12345678", "name": "Rest", "role": "restaurant"},
        {
            "email": "rest@example.com",
            "password": "12345678",
            "name": "Rest",
            "role": "restaurant",
            "lat": 12.9,
            "lng": 77.6,
            "extra": True,
        },
    ]

    for payload in cases:
        response = await auth_client.post("/api/auth/register", json=payload)
        assert response.status_code == 422
        assert response.json()["error"]["code"] == "VALIDATION_ERROR"
        assert response.json()["error"]["details"]


@pytest.mark.asyncio
async def test_bad_login_and_bad_token_use_error_envelope(auth_client):
    await register(auth_client, "customer", "Customer")

    login = await auth_client.post(
        "/api/auth/login", json={"email": "customer@example.com", "password": "wrong-pass"}
    )
    assert login.status_code == 401
    assert login.json()["error"]["code"] == "UNAUTHORIZED"

    response = await auth_client.get("/_test/order", headers={"Authorization": "Bearer not-a-jwt"})
    assert response.status_code == 401
    assert response.json()["error"]["code"] == "UNAUTHORIZED"


@pytest.mark.asyncio
async def test_every_role_allowed_and_denied_path(auth_client):
    customer = await register(auth_client, "customer", "Customer")
    restaurant = await register(auth_client, "restaurant", "Restaurant", lat=12.9, lng=77.6)
    rider = await register(auth_client, "rider", "Rider", capacity=2)

    tokens = {
        "customer": customer["access_token"],
        "restaurant": restaurant["access_token"],
        "rider": rider["access_token"],
    }

    async def request(method, path, role):
        return await getattr(auth_client, method)(
            path, headers={"Authorization": f"Bearer {tokens[role]}"}
        )

    allowed = [
        ("post", "/_test/orders", "customer"),
        ("post", "/_test/status", "customer"),
        ("post", "/_test/status", "restaurant"),
        ("post", "/_test/status", "rider"),
        ("post", "/_test/location", "rider"),
        ("post", "/_test/offer", "rider"),
        ("post", "/_test/support", "customer"),
        ("post", "/_test/support", "restaurant"),
        ("post", "/_test/support", "rider"),
        ("get", "/_test/order", "customer"),
        ("get", "/_test/order", "restaurant"),
        ("get", "/_test/order", "rider"),
        ("get", "/_test/track", "customer"),
        ("get", "/_test/track", "restaurant"),
        ("get", "/_test/track", "rider"),
    ]
    for method, path, role in allowed:
        response = await request(method, path, role)
        assert response.status_code == 200, (method, path, role, response.text)

    denied = [
        ("post", "/_test/orders", "restaurant"),
        ("post", "/_test/orders", "rider"),
        ("post", "/_test/location", "customer"),
        ("post", "/_test/location", "restaurant"),
        ("post", "/_test/offer", "customer"),
        ("post", "/_test/offer", "restaurant"),
    ]
    for method, path, role in denied:
        response = await request(method, path, role)
        assert response.status_code == 403
        assert response.json()["error"]["code"] == "FORBIDDEN"


@pytest.mark.asyncio
async def test_admin_role_allowed_and_register_admin_rejected(auth_client, test_db):
    from app.core.security import encode_jwt
    from app.models.auth import User

    # Create admin directly; admin is seeded, never registered through API.
    async with test_db() as session:
        admin = User(email="admin@example.com", password_hash="unused", role="admin", name="Admin")
        session.add(admin)
        await session.commit()
        await session.refresh(admin)
        token = encode_jwt(user_id=admin.id, role="admin", name="Admin")

    response = await auth_client.post("/_test/orders", headers={"Authorization": f"Bearer {token}"})
    assert response.status_code == 200

    register_admin = await auth_client.post(
        "/api/auth/register",
        json={
            "email": "new-admin@example.com",
            "password": "password123",
            "name": "Admin",
            "role": "admin",
        },
    )
    assert register_admin.status_code == 422
