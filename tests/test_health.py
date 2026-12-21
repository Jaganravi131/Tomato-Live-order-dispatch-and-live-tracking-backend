from fastapi.testclient import TestClient

from app.main import create_app


def test_health_returns_ok() -> None:
    with TestClient(create_app()) as client:
        response = client.get("/health")

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_openapi_and_docs_are_available() -> None:
    with TestClient(create_app()) as client:
        docs = client.get("/docs")
        schema = client.get("/api/openapi.json")

    assert docs.status_code == 200
    assert schema.status_code == 200
