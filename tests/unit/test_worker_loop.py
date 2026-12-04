import asyncio

from app.celery_app import celery
from app.tasks import _close_worker_loop, _run_worker_coroutine


async def current_loop():
    """Return the active loop so the worker wrapper can be tested for reuse."""
    return asyncio.get_running_loop()


def test_celery_tasks_reuse_worker_event_loop():
    first_loop = _run_worker_coroutine(current_loop())
    second_loop = _run_worker_coroutine(current_loop())

    try:
        assert first_loop is second_loop
    finally:
        _close_worker_loop()


def test_celery_uses_safe_serialization_and_worker_recovery_settings():
    assert celery.conf.task_serializer == "json"
    assert celery.conf.result_serializer == "json"
    assert celery.conf.accept_content == ["json"]
    assert celery.conf.task_acks_late is True
    assert celery.conf.task_reject_on_worker_lost is True
    assert 0 < celery.conf.task_soft_time_limit < celery.conf.task_time_limit
