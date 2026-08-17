"""FastAPI application entrypoint."""
import asyncio
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from sqlalchemy.dialects.postgresql import insert

from app import keys
from app.config import get_settings
from app.db import SessionLocal
from app.models import ApiKey
from app.persistence import persistence_loop
from app.redis_client import redis
from app.routes.calls import router as calls_router
from app.ws import router as ws_router

logging.basicConfig(level=logging.INFO)


async def _seed_api_keys() -> None:
    """Insert configured API keys into PostgreSQL and warm the Redis cache."""
    api_keys = [k.strip() for k in get_settings().api_keys.split(",") if k.strip()]
    if not api_keys:
        return
    stmt = insert(ApiKey).values([{"key": k} for k in api_keys]).on_conflict_do_nothing()
    async with SessionLocal() as session:
        await session.execute(stmt)
        await session.commit()
    await redis.sadd(keys.APIKEYS, *api_keys)


@asynccontextmanager
async def lifespan(app: FastAPI):
    await _seed_api_keys()
    persister = asyncio.create_task(persistence_loop())
    yield
    persister.cancel()


app = FastAPI(
    title="Mock Calling Platform",
    description="Async REST + WebSocket service that simulates a calling platform.",
    lifespan=lifespan,
)
app.include_router(calls_router)
app.include_router(ws_router)


@app.get("/health")
async def health():
    return {"status": "ok"}
