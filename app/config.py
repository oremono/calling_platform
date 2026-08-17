"""Central application settings, loaded from environment variables.

Every service (API + worker) reads the same settings so docker-compose
can configure the whole stack through a single .env file.
"""
from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    # Connections
    database_url: str = "postgresql+asyncpg://calls:calls@localhost:5432/calls"
    redis_url: str = "redis://localhost:6379/0"

    # Rate limits (per API key)
    max_concurrent_calls: int = 3
    max_calls_per_second: int = 2

    # Comma-separated API keys seeded into the database on startup.
    api_keys: str = "test-api-key-123"

    # How often live Redis state is flushed to PostgreSQL (seconds).
    persist_interval_seconds: int = 10

    # Public base URLs advertised to clients.
    public_ws_base: str = "ws://localhost:8000"

    # S3 / MinIO (mock bucket)
    s3_endpoint_url: str = "http://localhost:9000"
    s3_public_url: str = "http://localhost:9000"
    s3_access_key: str = "minioadmin"
    s3_secret_key: str = "minioadmin"
    s3_bucket: str = "recordings"

    # Call lifecycle tuning (seconds) — kept small so demos are snappy.
    answer_probability: float = 0.7
    queued_delay: tuple[float, float] = (0.5, 1.5)
    ringing_delay: tuple[float, float] = (1.0, 3.0)
    answered_duration: tuple[float, float] = (2.0, 6.0)
    unanswered_delay: tuple[float, float] = (0.5, 1.5)

    model_config = SettingsConfigDict(env_file=".env")


@lru_cache
def get_settings() -> Settings:
    return Settings()
