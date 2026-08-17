"""Periodic Redis -> PostgreSQL persistence.

Live call state lives in Redis. Every PERSIST_INTERVAL seconds the ids in
the `dirty_calls` set are drained and upserted into the `calls` table.
Completed calls are given a Redis TTL so live state doesn't grow forever;
reads for old calls fall back to PostgreSQL.
"""
import asyncio
import json
import logging
from datetime import datetime

from sqlalchemy import func
from sqlalchemy.dialects.postgresql import insert

from app import keys
from app.config import get_settings
from app.db import SessionLocal
from app.models import Call
from app.redis_client import redis

log = logging.getLogger(__name__)

COMPLETED_TTL_SECONDS = 3600


async def flush_dirty_calls() -> int:
    """Upsert every dirty call into PostgreSQL. Returns rows written."""
    call_ids = await redis.spop(keys.DIRTY, 200)
    if not call_ids:
        return 0
    if isinstance(call_ids, str):  # spop(count=1) compatibility
        call_ids = [call_ids]

    rows = []
    for call_id in call_ids:
        call = await redis.hgetall(keys.call(call_id))
        if not call:
            continue
        events = await redis.lrange(keys.call_events(call_id), 0, -1)
        rows.append(
            {
                "id": call["id"],
                "api_key": call["api_key"],
                "from_number": call["from"],
                "to_number": call["to"],
                "meta": json.loads(call["metadata"]) if call["metadata"] else None,
                "state": call["state"],
                "events": [json.loads(e) for e in events],
                "recording_url": call["recording_url"] or None,
                "created_at": datetime.fromisoformat(call["created_at"]),
            }
        )
        if call["state"] == "completed":
            await redis.expire(keys.call(call_id), COMPLETED_TTL_SECONDS)
            await redis.expire(keys.call_events(call_id), COMPLETED_TTL_SECONDS)

    if not rows:
        return 0

    stmt = insert(Call).values(rows)
    stmt = stmt.on_conflict_do_update(
        index_elements=[Call.id],
        set_={
            "state": stmt.excluded.state,
            "events": stmt.excluded.events,
            # The worker writes recording_url directly to the DB; never
            # overwrite it with an empty value from Redis lagging behind.
            "recording_url": func.coalesce(
                stmt.excluded.recording_url, Call.recording_url
            ),
        },
    )
    async with SessionLocal() as session:
        await session.execute(stmt)
        await session.commit()
    return len(rows)


async def persistence_loop() -> None:
    interval = get_settings().persist_interval_seconds
    while True:
        try:
            written = await flush_dirty_calls()
            if written:
                log.info("persisted %d call(s) to PostgreSQL", written)
        except Exception:
            log.exception("persistence flush failed")
        await asyncio.sleep(interval)
