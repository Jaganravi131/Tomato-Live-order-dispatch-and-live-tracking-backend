from fastapi import Body
from fastapi.testclient import TestClient
from pydantic import BaseModel

from app.main import create_app


class ValidationPayload(BaseModel):
    count: int


def test_not_found_uses_error_envelope() -> None:
    with TestClient(create_app()) as client:
        response = client.get("/missing")

    assert response.status_code == 404
    assert response.json() == {
        "error": {
            "code": "NOT_FOUND",
            "message": "Not Found",
            "details": [],
        }
    }


def test_validation_error_uses_error_envelope() -> None:
    app = create_app()

    @app.post("/_test/validation")
    async def validation_probe(payload: ValidationPayload = Body(...)) -> dict[str, int]:
        return {"count": payload.count}

    with TestClient(app) as client:
        response = client.post("/_test/validation", json={"count": "not-an-int"})

    assert response.status_code == 422
    body = response.json()
    assert body["error"]["code"] == "VALIDATION_ERROR"
    assert body["error"]["message"] == "Request validation failed"
    assert body["error"]["details"]
