"""Per-API-key rate limiting, enforced atomically in Redis.

Two limits are checked and, if both pass, the reservation is made in the
same Lua script so concurrent requests cannot race past the limits:

  * concurrent calls  — size of the per-key active-call set
  * calls per second  — fixed 1s window counter keyed by epoch second

The script returns "ok", "concurrent" or "cps".
"""
import time

from app import keys
from app.redis_client import redis

_RESERVE_LUA = """
local active_key   = KEYS[1]
local cps_key      = KEYS[2]
local cps_all_key  = KEYS[3]
local active_all   = KEYS[4]
local max_conc     = tonumber(ARGV[1])
local max_cps      = tonumber(ARGV[2])
local call_id      = ARGV[3]

if redis.call('SCARD', active_key) >= max_conc then
  return 'concurrent'
end

local n = redis.call('INCR', cps_key)
redis.call('EXPIRE', cps_key, 2)
if n > max_cps then
  return 'cps'
end

redis.call('SADD', active_key, call_id)
redis.call('SADD', active_all, call_id)
redis.call('INCR', cps_all_key)
redis.call('EXPIRE', cps_all_key, 2)
return 'ok'
"""

_reserve = redis.register_script(_RESERVE_LUA)


class RateLimitExceeded(Exception):
    def __init__(self, reason: str):
        self.reason = reason


async def reserve_call_slot(
    api_key: str, call_id: str, max_concurrent: int, max_cps: int
) -> None:
    """Reserve capacity for a new call or raise RateLimitExceeded."""
    now = int(time.time())
    result = await _reserve(
        keys=[
            keys.active(api_key),
            keys.cps(api_key, now),
            keys.cps_all(now),
            keys.ACTIVE_ALL,
        ],
        args=[max_concurrent, max_cps, call_id],
    )
    if result != "ok":
        raise RateLimitExceeded(result)


async def release_call_slot(api_key: str, call_id: str) -> None:
    """Free the concurrent-call slot when a call reaches a terminal state."""
    async with redis.pipeline(transaction=True) as pipe:
        pipe.srem(keys.active(api_key), call_id)
        pipe.srem(keys.ACTIVE_ALL, call_id)
        await pipe.execute()
