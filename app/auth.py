"""Bearer API-key authentication.

Keys live in PostgreSQL and are cached in a Redis set so the hot path
(every request) is a single Redis SISMEMBER.
"""
from fastapi import Depends, HTTPException, WebSocket
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy import select

from app import keys
from app.db import SessionLocal
from app.models import ApiKey
from app.redis_client import redis

_bearer = HTTPBearer(auto_error=False)


async def _is_valid(api_key: str) -> bool:
    if await redis.sismember(keys.APIKEYS, api_key):
        return True
    # Cache miss — fall back to the database, then repopulate the cache.
    async with SessionLocal() as session:
        row = await session.scalar(select(ApiKey).where(ApiKey.key == api_key))
    if row is not None:
        await redis.sadd(keys.APIKEYS, api_key)
        return True
    return False


async def require_api_key(
    credentials: HTTPAuthorizationCredentials | None = Depends(_bearer),
) -> str:
    if credentials is None or not await _is_valid(credentials.credentials):
        raise HTTPException(status_code=401, detail="Invalid or missing API key")
    return credentials.credentials


async def authenticate_websocket(websocket: WebSocket) -> str | None:
    """Accept the key from the Authorization header or an api_key query
    param (browsers cannot set headers on WebSocket connections)."""
    auth = websocket.headers.get("authorization", "")
    api_key = auth.removeprefix("Bearer ").strip() if auth.startswith("Bearer ") else ""
    api_key = api_key or websocket.query_params.get("api_key", "")
    if api_key and await _is_valid(api_key):
        return api_key
    return None
