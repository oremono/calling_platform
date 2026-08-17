"""WebSocket endpoint broadcasting call state transitions in real time.

Fan-out goes through Redis pub/sub rather than in-process memory, so it
keeps working if the API is scaled to multiple replicas: the lifecycle
task publishing an event and the socket relaying it need not share a
process.
"""
import asyncio
import json
import logging

from fastapi import APIRouter, WebSocket, WebSocketDisconnect

from app import call_engine, keys
from app.auth import authenticate_websocket
from app.redis_client import redis

log = logging.getLogger(__name__)

router = APIRouter()


@router.websocket("/ws/calls/{call_id}")
async def call_updates(websocket: WebSocket, call_id: str):
    api_key = await authenticate_websocket(websocket)
    if api_key is None:
        await websocket.close(code=4401, reason="Invalid or missing API key")
        return

    call = await call_engine.get_call(call_id)
    if call is None:
        await websocket.close(code=4404, reason="Call not found")
        return

    await websocket.accept()

    pubsub = redis.pubsub()
    await pubsub.subscribe(keys.channel(call_id))
    try:
        # Snapshot first so clients never miss transitions that happened
        # before they connected.
        await websocket.send_json(
            {
                "type": "snapshot",
                "call_id": call_id,
                "state": call["state"],
                "events": call["events"],
                "recording_url": call["recording_url"] or None,
            }
        )
        while True:
            message = await pubsub.get_message(
                ignore_subscribe_messages=True, timeout=5.0
            )
            if message is None:
                continue
            event = json.loads(message["data"])
            await websocket.send_json({"type": "event", "call_id": call_id, **event})
            # Close once the call is over and its recording (if any) arrived.
            if event.get("recording_url"):
                break
    except WebSocketDisconnect:
        pass
    except Exception:
        log.exception("websocket relay failed for call %s", call_id)
    finally:
        await pubsub.unsubscribe(keys.channel(call_id))
        await pubsub.aclose()
        try:
            await websocket.close()
        except Exception:
            pass
