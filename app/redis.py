import asyncio
import logging
from urllib.parse import urlsplit

from redis.asyncio import Redis

from app.core.config import get_settings

_client: Redis | None = None
logger = logging.getLogger("tomato.redis")


def get_client() -> Redis:
    global _client
    if _client is None:
        redis_url = get_settings().redis_url
        if not redis_url:
            raise RuntimeError("REDIS_URL is not configured")
        parsed = urlsplit(redis_url)
        tls_enabled = parsed.scheme in {"rediss", "redis+ssl"}
        logger.info(
            "redis: host=%s port=%s tls=%s username=%s",
            parsed.hostname or "unknown",
            parsed.port or 6379,
            "on" if tls_enabled else "off",
            parsed.username or "default",
        )
        _client = Redis.from_url(
            redis_url,
            decode_responses=True,
            ssl=tls_enabled,
            protocol=2,
            lib_name=None,
            lib_version=None,
        )
    return _client


async def check_redis(timeout_seconds: float = 5.0) -> None:
    async def check() -> None:
        await get_client().ping()

    try:
        await asyncio.wait_for(check(), timeout=timeout_seconds)
        logger.info("redis: one-shot PING OK")
    except Exception as exc:
        logger.exception("redis: one-shot PING FAIL: %s", exc)
        raise


async def close_client() -> None:
    global _client
    if _client is not None:
        await _client.aclose()
        _client = None
