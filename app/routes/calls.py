"""REST endpoints: POST /calls, GET /calls/{id}, GET /metrics."""
import json
import time

from fastapi import APIRouter, Depends, HTTPException
from fastapi.responses import JSONResponse
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app import call_engine, keys
from app.auth import require_api_key
from app.config import get_settings
from app.db import get_session
from app.models import Call
from app.rate_limiter import RateLimitExceeded
from app.redis_client import redis
from app.schemas import (
    CallStateResponse,
    CreateCallRequest,
    CreateCallResponse,
    MetricsResponse,
)

router = APIRouter()


@router.post("/calls", response_model=CreateCallResponse, status_code=201)
async def create_call(body: CreateCallRequest, api_key: str = Depends(require_api_key)):
    settings = get_settings()
    try:
        call = await call_engine.create_call(
            api_key, body.from_, body.to, body.metadata
        )
    except RateLimitExceeded:
        # Shape mandated by the assignment spec.
        return JSONResponse(status_code=429, content={"error": "rate limit exceeded"})
    return CreateCallResponse(
        call_id=call["id"],
        state=call["state"],
        websocket_url=f"{settings.public_ws_base}/ws/calls/{call['id']}",
    )


@router.get("/calls/{call_id}", response_model=CallStateResponse)
async def get_call(
    call_id: str,
    api_key: str = Depends(require_api_key),
    session: AsyncSession = Depends(get_session),
):
    call = await call_engine.get_call(call_id)
    if call:
        return CallStateResponse(
            call_id=call["id"],
            **{"from": call["from"]},
            to=call["to"],
            metadata=json.loads(call["metadata"]) if call["metadata"] else None,
            state=call["state"],
            events=call["events"],
            recording_url=call["recording_url"] or None,
            created_at=call["created_at"],
        )

    # Expired from Redis — serve the durable copy from PostgreSQL.
    row = await session.scalar(select(Call).where(Call.id == call_id))
    if row is None:
        raise HTTPException(status_code=404, detail="Call not found")
    return CallStateResponse(
        call_id=row.id,
        **{"from": row.from_number},
        to=row.to_number,
        metadata=row.meta,
        state=row.state,
        events=row.events or [],
        recording_url=row.recording_url,
        created_at=row.created_at.isoformat(),
    )


@router.get("/metrics", response_model=MetricsResponse)
async def metrics(api_key: str = Depends(require_api_key)):
    now = int(time.time())
    async with redis.pipeline(transaction=False) as pipe:
        pipe.get(keys.TOTAL)
        pipe.scard(keys.ACTIVE_ALL)
        pipe.get(keys.cps_all(now))
        pipe.get(keys.UPLOADS)
        total, active, cps, uploads = await pipe.execute()
    return MetricsResponse(
        total_calls=int(total or 0),
        active_calls=int(active or 0),
        calls_per_second=int(cps or 0),
        completed_uploads=int(uploads or 0),
    )
