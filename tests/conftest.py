"""Test fixtures: swap the real Redis connection for fakeredis."""
import fakeredis.aioredis
import pytest_asyncio

import app.redis_client as redis_client


@pytest_asyncio.fixture(autouse=True)
async def fake_redis(monkeypatch):
    fake = fakeredis.aioredis.FakeRedis(decode_responses=True)
    monkeypatch.setattr(redis_client, "redis", fake)

    # Modules import the connection by value, so patch their references
    # and re-register the rate limiter's Lua script on the fake.
    import app.call_engine as call_engine
    import app.rate_limiter as rate_limiter

    monkeypatch.setattr(call_engine, "redis", fake)
    monkeypatch.setattr(rate_limiter, "redis", fake)
    monkeypatch.setattr(
        rate_limiter, "_reserve", fake.register_script(rate_limiter._RESERVE_LUA)
    )
    yield fake
    await fake.aclose()
