import pytest
from httpx import ASGITransport, AsyncClient

from app.core.deps import CurrentUser, get_current_user
from app.main import create_app


@pytest.mark.asyncio
async def test_wrong_rider_token(monkeypatch):
    app = create_app()

    async def override_user():
        return CurrentUser("user-a", "rider", "Rider A", {"rid": "rider-a"})

    app.dependency_overrides[get_current_user] = override_user

    class FakeClient:
        pass

    monkeypatch.setattr("app.api.riders.get_client", lambda: FakeClient())

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post(
            "/api/riders/rider-b/location", json={"lat": 12.9, "lng": 77.6}
        )

    assert response.status_code == 403
    assert response.json()["error"]["code"] == "RIDER_TOKEN_MISMATCH"


@pytest.mark.asyncio
async def test_location_strict_validation():
    app = create_app()

    async def override_user():
        return CurrentUser("user-a", "rider", "Rider A", {"rid": "rider-a"})

    app.dependency_overrides[get_current_user] = override_user

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post("/api/riders/rider-a/location", json={"lat": 91, "lng": 77.6})

    assert response.status_code == 422
    assert response.json()["error"]["code"] == "VALIDATION_ERROR"
