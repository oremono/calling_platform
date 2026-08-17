"""Celery application. Redis doubles as the broker; results are unused."""
from celery import Celery

from app.config import get_settings

celery_app = Celery(
    "calling_platform",
    broker=get_settings().redis_url,
    include=["worker.tasks"],
)
celery_app.conf.update(
    task_ignore_result=True,
    task_acks_late=True,
    worker_prefetch_multiplier=1,
    broker_connection_retry_on_startup=True,
)
