from contextlib import asynccontextmanager

from fastapi.testclient import TestClient

from app.main import create_app


@asynccontextmanager
async def _no_lifespan(_app):
    yield


def _without_lifespan(app):
    app.router.lifespan_context = _no_lifespan
    return app


def test_health_returns_ok() -> None:
    with TestClient(_without_lifespan(create_app())) as client:
        response = client.get("/health")

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_openapi_and_docs_are_available() -> None:
    with TestClient(_without_lifespan(create_app())) as client:
        docs = client.get("/docs")
        schema = client.get("/api/openapi.json")

    assert docs.status_code == 200
    assert schema.status_code == 200
