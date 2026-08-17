"""Call lifecycle engine.

A call is created in Redis and then driven through a randomized state
machine by a background asyncio task:

    queued -> ringing -> answered   -> completed
                      -> unanswered -> completed

Every transition updates the Redis hash (live source of truth), appends
to the event history, marks the call dirty for the periodic persister,
and is published on a Redis pub/sub channel for WebSocket fan-out.
On completion the concurrent-call slot is released and a background
recording-upload job is enqueued for the Celery worker.
"""
import asyncio
import json
import logging
import random
import uuid
from datetime import datetime, timezone

from app import keys
from app.config import get_settings
from app.rate_limiter import release_call_slot, reserve_call_slot
from app.redis_client import redis
from worker.celery_app import celery_app

log = logging.getLogger(__name__)

QUEUED = "queued"
RINGING = "ringing"
ANSWERED = "answered"
UNANSWERED = "unanswered"
COMPLETED = "completed"
TERMINAL_STATES = {COMPLETED}

# Keep strong references to lifecycle tasks so they are not GC'd mid-flight.
_tasks: set[asyncio.Task] = set()


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


async def create_call(
    api_key: str, from_number: str, to_number: str, metadata: dict | None
) -> dict:
    """Reserve rate-limit capacity, write initial state, start the lifecycle."""
    settings = get_settings()
    call_id = str(uuid.uuid4())

    # Raises RateLimitExceeded if either limit would be violated.
    await reserve_call_slot(
        api_key,
        call_id,
        settings.max_concurrent_calls,
        settings.max_calls_per_second,
    )

    call = {
        "id": call_id,
        "api_key": api_key,
        "from": from_number,
        "to": to_number,
        "metadata": json.dumps(metadata) if metadata else "",
        "state": QUEUED,
        "created_at": _now(),
        "recording_url": "",
    }
    event = json.dumps({"state": QUEUED, "at": call["created_at"]})
    async with redis.pipeline(transaction=True) as pipe:
        pipe.hset(keys.call(call_id), mapping=call)
        pipe.rpush(keys.call_events(call_id), event)
        pipe.sadd(keys.DIRTY, call_id)
        pipe.incr(keys.TOTAL)
        await pipe.execute()
    await redis.publish(keys.channel(call_id), event)

    task = asyncio.create_task(_run_lifecycle(call_id, api_key))
    _tasks.add(task)
    task.add_done_callback(_tasks.discard)
    return call


async def _transition(call_id: str, state: str) -> None:
    event = json.dumps({"state": state, "at": _now()})
    async with redis.pipeline(transaction=True) as pipe:
        pipe.hset(keys.call(call_id), "state", state)
        pipe.rpush(keys.call_events(call_id), event)
        pipe.sadd(keys.DIRTY, call_id)
        await pipe.execute()
    await redis.publish(keys.channel(call_id), event)


async def _run_lifecycle(call_id: str, api_key: str) -> None:
    settings = get_settings()
    try:
        await asyncio.sleep(random.uniform(*settings.queued_delay))
        await _transition(call_id, RINGING)

        await asyncio.sleep(random.uniform(*settings.ringing_delay))
        if random.random() < settings.answer_probability:
            await _transition(call_id, ANSWERED)
            await asyncio.sleep(random.uniform(*settings.answered_duration))
        else:
            await _transition(call_id, UNANSWERED)
            await asyncio.sleep(random.uniform(*settings.unanswered_delay))

        await _transition(call_id, COMPLETED)
    except Exception:
        log.exception("lifecycle failed for call %s", call_id)
        await _transition(call_id, COMPLETED)
    finally:
        await release_call_slot(api_key, call_id)
        # Hand off the recording upload to the worker; send_task is a small
        # blocking broker write, so keep it off the event loop.
        try:
            await asyncio.to_thread(
                celery_app.send_task, "upload_recording", args=[call_id]
            )
        except Exception:
            log.exception("failed to enqueue recording upload for %s", call_id)


async def get_call(call_id: str) -> dict | None:
    """Read a call from Redis, including its event history."""
    call = await redis.hgetall(keys.call(call_id))
    if not call:
        return None
    events = await redis.lrange(keys.call_events(call_id), 0, -1)
    call["events"] = [json.loads(e) for e in events]
    return call
