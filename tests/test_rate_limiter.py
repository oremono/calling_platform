"""Rate limiter behavior: concurrency cap, CPS cap, slot release."""
import pytest

from app.rate_limiter import RateLimitExceeded, release_call_slot, reserve_call_slot

API_KEY = "k1"


@pytest.mark.asyncio
async def test_concurrent_limit_enforced():
    await reserve_call_slot(API_KEY, "c1", max_concurrent=2, max_cps=100)
    await reserve_call_slot(API_KEY, "c2", max_concurrent=2, max_cps=100)
    with pytest.raises(RateLimitExceeded) as exc:
        await reserve_call_slot(API_KEY, "c3", max_concurrent=2, max_cps=100)
    assert exc.value.reason == "concurrent"


@pytest.mark.asyncio
async def test_release_frees_concurrent_slot():
    await reserve_call_slot(API_KEY, "c1", max_concurrent=1, max_cps=100)
    await release_call_slot(API_KEY, "c1")
    # Slot freed — a new call fits again.
    await reserve_call_slot(API_KEY, "c2", max_concurrent=1, max_cps=100)


@pytest.mark.asyncio
async def test_cps_limit_enforced():
    await reserve_call_slot(API_KEY, "c1", max_concurrent=100, max_cps=2)
    await reserve_call_slot(API_KEY, "c2", max_concurrent=100, max_cps=2)
    with pytest.raises(RateLimitExceeded) as exc:
        await reserve_call_slot(API_KEY, "c3", max_concurrent=100, max_cps=2)
    assert exc.value.reason == "cps"


@pytest.mark.asyncio
async def test_limits_are_per_api_key():
    await reserve_call_slot("key-a", "c1", max_concurrent=1, max_cps=1)
    # A different key has its own counters.
    await reserve_call_slot("key-b", "c2", max_concurrent=1, max_cps=1)
