import pytest

import app.db as db_module
import app.redis as redis_module
from app.main import create_app


@pytest.mark.asyncio
async def test_database_check_uses_timeout(monkeypatch):
    seen = {}

    async def wait_for(awaitable, timeout):
        seen["timeout"] = timeout
        awaitable.close()

    monkeypatch.setattr(db_module.asyncio, "wait_for", wait_for)
    await db_module.check_database(timeout_seconds=5.0)
    assert seen["timeout"] == 5.0


@pytest.mark.asyncio
async def test_redis_check_uses_timeout(monkeypatch):
    seen = {}

    async def wait_for(awaitable, timeout):
        seen["timeout"] = timeout
        awaitable.close()

    monkeypatch.setattr(redis_module.asyncio, "wait_for", wait_for)
    await redis_module.check_redis(timeout_seconds=5.0)
    assert seen["timeout"] == 5.0


def test_create_app_is_available_without_startup():
    app = create_app()
    assert app is not None
