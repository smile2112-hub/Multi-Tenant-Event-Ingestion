from celery import Celery
from celery.signals import setup_logging

from app.config import settings
from app.logging_config import configure_logging


@setup_logging.connect(weak=False)
def configure_celery_logging(**kwargs) -> None:
    """Use the same JSON log format in Celery processes as in FastAPI."""
    configure_logging()

celery = Celery(
    "imperion",
    broker=settings.redis_url,
    backend=settings.redis_url,
    include=["app.tasks"],
)
celery.conf.update(
    task_serializer="json",
    result_serializer="json",
    accept_content=["json"],
    task_acks_late=True,
    task_reject_on_worker_lost=True,
    task_soft_time_limit=30,
    task_time_limit=45,
    worker_prefetch_multiplier=1,
    beat_schedule={
        "reconcile-outbox-every-30-seconds": {
            "task": "app.tasks.reconcile_outbox",
            "schedule": 30.0,
        }
    },
    timezone="UTC",
)
