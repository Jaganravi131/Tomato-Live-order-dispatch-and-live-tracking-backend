import asyncio

from redis.asyncio import Redis

from app.core.config import get_settings

_client: Redis | None = None


def get_client() -> Redis:
    global _client
    if _client is None:
        redis_url = get_settings().redis_url
        if not redis_url:
            raise RuntimeError("REDIS_URL is not configured")
        _client = Redis.from_url(redis_url, decode_responses=True)
    return _client


async def check_redis(timeout_seconds: float = 5.0) -> None:
    async def check() -> None:
        await get_client().ping()

    await asyncio.wait_for(check(), timeout=timeout_seconds)


async def close_client() -> None:
    global _client
    if _client is not None:
        await _client.aclose()
        _client = None
