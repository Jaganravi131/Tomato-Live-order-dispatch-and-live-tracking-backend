import logging
import time

from fastapi import HTTPException

from app.core.config import get_settings

logger = logging.getLogger("tomato.rate_limit")

# Atomic token bucket: capacity = limit per minute, refill = limit/60 per second.
# Returns {allowed, retry_after_seconds, remaining_tokens}.
TOKEN_BUCKET_LUA = """
local key = KEYS[1]
local limit = tonumber(ARGV[1])
local now = tonumber(ARGV[2])
local capacity = limit
local refill_per_sec = limit / 60.0
local state = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(state[1])
local last = tonumber(state[2])
if tokens == nil then tokens = capacity end
if last == nil then last = now end
local elapsed = now - last
if elapsed < 0 then elapsed = 0 end
tokens = math.min(capacity, tokens + elapsed * refill_per_sec)
local allowed = 0
local retry_after = 0
if tokens >= 1 then
  tokens = tokens - 1
  allowed = 1
else
  retry_after = math.ceil((1 - tokens) / refill_per_sec)
  if retry_after < 1 then retry_after = 1 end
end
redis.call('HSET', key, 'tokens', tokens, 'ts', now)
local ttl_ms = math.ceil((capacity / refill_per_sec) * 1000) + 1000
redis.call('PEXPIRE', key, ttl_ms)
return {allowed, retry_after, tokens}
"""


def _limit_for(scope: str) -> int:
    settings = get_settings()
    if scope == "global":
        return settings.rate_limit_global
    if scope == "location":
        return settings.rate_limit_location
    if scope == "support":
        return settings.rate_limit_support
    raise ValueError(f"unknown rate limit scope: {scope}")


async def check_rate_limit(
    client,
    scope: str,
    key: str,
    limit: int,
    *,
    now: float | None = None,
) -> tuple[bool, int]:
    timestamp = time.time() if now is None else now
    bucket_key = f"rl:{scope}:{key}"
    result = await client.eval(TOKEN_BUCKET_LUA, 1, bucket_key, limit, timestamp)
    allowed = int(result[0]) == 1
    retry_after = int(result[1])
    return allowed, retry_after


async def allow_request(scope: str, key: str) -> None:
    settings = get_settings()
    if not settings.rate_limit_enabled:
        return
    limit = _limit_for(scope)
    try:
        from app import redis as redis_module

        client = redis_module.get_client()
        allowed, retry_after = await check_rate_limit(client, scope, key, limit)
    except Exception as exc:
        logger.warning(
            "rate limit check failed open for scope=%s: %s",
            scope,
            exc,
        )
        return
    if not allowed:
        raise HTTPException(
            status_code=429,
            detail={
                "code": "RATE_LIMITED",
                "message": "Rate limit exceeded",
                "details": [{"field": scope, "issue": f"retry after {retry_after}s"}],
            },
            headers={"Retry-After": str(max(1, retry_after))},
        )
