"""Call engine: creation, state persistence in Redis, lifecycle progression."""
import asyncio

import pytest

import app.call_engine as call_engine
from app import keys


@pytest.fixture(autouse=True)
def fast_lifecycle(monkeypatch):
    """Shrink randomized delays so lifecycle tests finish quickly."""
    settings = call_engine.get_settings()
    monkeypatch.setattr(settings, "queued_delay", (0.01, 0.02))
    monkeypatch.setattr(settings, "ringing_delay", (0.01, 0.02))
    monkeypatch.setattr(settings, "answered_duration", (0.01, 0.02))
    monkeypatch.setattr(settings, "unanswered_delay", (0.01, 0.02))
    # Don't try to reach a Celery broker from unit tests.
    monkeypatch.setattr(
        call_engine.celery_app, "send_task", lambda *a, **kw: None
    )


@pytest.mark.asyncio
async def test_create_call_writes_initial_state(fake_redis):
    call = await call_engine.create_call("k1", "+111", "+222", {"team": "qa"})
    stored = await call_engine.get_call(call["id"])
    assert stored["state"] == call_engine.QUEUED
    assert stored["from"] == "+111"
    assert stored["events"][0]["state"] == "queued"
    assert await fake_redis.get(keys.TOTAL) == "1"


@pytest.mark.asyncio
async def test_lifecycle_reaches_completed_and_frees_slot(fake_redis):
    call = await call_engine.create_call("k1", "+111", "+222", None)
    call_id = call["id"]

    for _ in range(200):  # generous upper bound; test delays are ~0.06s total
        await asyncio.sleep(0.02)
        current = await call_engine.get_call(call_id)
        if current["state"] == call_engine.COMPLETED:
            break
    assert current["state"] == call_engine.COMPLETED

    states = [e["state"] for e in current["events"]]
    assert states[0] == "queued"
    assert "ringing" in states
    assert states[-1] == "completed"
    assert ("answered" in states) != ("unanswered" in states)

    # Terminal call no longer occupies a concurrency slot.
    assert await fake_redis.scard(keys.active("k1")) == 0
    assert await fake_redis.scard(keys.ACTIVE_ALL) == 0
