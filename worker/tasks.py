"""Background jobs executed by the Celery worker.

`upload_recording` runs after a call completes: it uploads the static
mock audio file to the (MinIO) S3 bucket, stores the resulting URL on
the call record in both PostgreSQL and Redis, bumps the uploads metric,
and notifies WebSocket subscribers via pub/sub. The worker is a separate
container, so uploads never block the API event loop.
"""
import json
import logging
from datetime import datetime, timezone
from pathlib import Path

import boto3
import redis as sync_redis
from botocore.client import Config
from botocore.exceptions import ClientError
from sqlalchemy import create_engine, update

from app import keys
from app.config import get_settings
from app.models import Call
from worker.celery_app import celery_app

log = logging.getLogger(__name__)

RECORDING_FILE = Path(__file__).resolve().parent.parent / "assets" / "mock_recording.mp3"

settings = get_settings()

# Sync clients: Celery tasks run in worker processes, not an event loop.
_engine = create_engine(
    settings.database_url.replace("postgresql+asyncpg", "postgresql+psycopg2"),
    pool_pre_ping=True,
)
_redis = sync_redis.from_url(settings.redis_url, decode_responses=True)
_s3 = boto3.client(
    "s3",
    endpoint_url=settings.s3_endpoint_url,
    aws_access_key_id=settings.s3_access_key,
    aws_secret_access_key=settings.s3_secret_key,
    config=Config(signature_version="s3v4"),
    region_name="us-east-1",
)


def _ensure_bucket() -> None:
    try:
        _s3.head_bucket(Bucket=settings.s3_bucket)
    except ClientError:
        _s3.create_bucket(Bucket=settings.s3_bucket)
        # Allow anonymous downloads so recording URLs work straight from a
        # browser against the local MinIO instance.
        policy = {
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": "Allow",
                    "Principal": {"AWS": ["*"]},
                    "Action": ["s3:GetObject"],
                    "Resource": [f"arn:aws:s3:::{settings.s3_bucket}/*"],
                }
            ],
        }
        _s3.put_bucket_policy(Bucket=settings.s3_bucket, Policy=json.dumps(policy))


@celery_app.task(
    name="upload_recording",
    autoretry_for=(Exception,),
    retry_backoff=2,
    max_retries=5,
)
def upload_recording(call_id: str) -> str:
    _ensure_bucket()
    key = f"{call_id}.mp3"
    _s3.upload_file(
        str(RECORDING_FILE),
        settings.s3_bucket,
        key,
        ExtraArgs={"ContentType": "audio/mpeg"},
    )
    recording_url = f"{settings.s3_public_url}/{settings.s3_bucket}/{key}"

    with _engine.begin() as conn:
        conn.execute(
            update(Call).where(Call.id == call_id).values(recording_url=recording_url)
        )

    event = json.dumps(
        {
            "state": "completed",
            "recording_url": recording_url,
            "at": datetime.now(timezone.utc).isoformat(),
        }
    )
    pipe = _redis.pipeline(transaction=True)
    pipe.hset(keys.call(call_id), "recording_url", recording_url)
    pipe.rpush(keys.call_events(call_id), event)
    pipe.incr(keys.UPLOADS)
    # Re-mark dirty: if the periodic persister hasn't written this call yet,
    # the direct UPDATE above was a no-op and the next flush must carry the
    # recording URL along with the rest of the record.
    pipe.sadd(keys.DIRTY, call_id)
    pipe.execute()
    _redis.publish(keys.channel(call_id), event)

    log.info("uploaded recording for call %s -> %s", call_id, recording_url)
    return recording_url
