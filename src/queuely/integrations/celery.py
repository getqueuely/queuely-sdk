"""Celery signal handlers. Every handler is fail-silent by design."""

import logging
import time
from datetime import datetime, timezone

logger = logging.getLogger("queuely")

_client = None
_start_times = {}


def connect(client) -> None:
    global _client
    try:
        from celery import signals
    except ImportError:
        logger.debug("queuely: celery is not installed, integration disabled")
        return
    _client = client
    signals.task_prerun.connect(_on_task_prerun, weak=False)
    signals.task_postrun.connect(_on_task_postrun, weak=False)
    signals.task_failure.connect(_on_task_failure, weak=False)
    signals.task_retry.connect(_on_task_retry, weak=False)
    signals.worker_ready.connect(_on_worker_ready, weak=False)
    signals.worker_shutdown.connect(_on_worker_shutdown, weak=False)
    signals.worker_process_init.connect(_on_worker_process_init, weak=False)


def _utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


def _base_event(task, task_id, state: str) -> dict:
    request = getattr(task, "request", None)
    delivery_info = getattr(request, "delivery_info", None) or {}
    return {
        "type": "task",
        "task_id": task_id,
        "task_name": getattr(task, "name", None) or "<unknown>",
        "state": state,
        "timestamp": _utcnow(),
        "queue": delivery_info.get("routing_key"),
        "worker": getattr(request, "hostname", None),
        "retry_count": getattr(request, "retries", 0) or 0,
    }


def _capture(event: dict) -> None:
    if _client is not None:
        _client.capture(event)


def _on_task_prerun(task_id=None, task=None, **_kwargs):
    try:
        _start_times[task_id] = time.monotonic()
        _capture(_base_event(task, task_id, "started"))
    except Exception:
        logger.debug("queuely: task_prerun handler failed", exc_info=True)


def _on_task_postrun(task_id=None, task=None, state=None, **_kwargs):
    try:
        started = _start_times.pop(task_id, None)
        # Failures and retries are reported by their dedicated signals.
        if state != "SUCCESS":
            return
        event = _base_event(task, task_id, "succeeded")
        if started is not None:
            event["runtime_ms"] = int((time.monotonic() - started) * 1000)
        _capture(event)
    except Exception:
        logger.debug("queuely: task_postrun handler failed", exc_info=True)


def _on_task_failure(task_id=None, exception=None, sender=None, **_kwargs):
    try:
        started = _start_times.get(task_id)
        event = _base_event(sender, task_id, "failed")
        if started is not None:
            event["runtime_ms"] = int((time.monotonic() - started) * 1000)
        if exception is not None:
            event["exception_type"] = type(exception).__name__
            event["exception_message"] = str(exception)[:500]
        _capture(event)
    except Exception:
        logger.debug("queuely: task_failure handler failed", exc_info=True)


def _on_task_retry(request=None, reason=None, sender=None, **_kwargs):
    try:
        event = _base_event(sender, getattr(request, "id", None), "retried")
        # The signal's request describes the retried delivery; prefer it over
        # whatever the task object currently holds.
        if request is not None:
            event["retry_count"] = getattr(request, "retries", 0) or 0
            delivery_info = getattr(request, "delivery_info", None) or {}
            event["queue"] = delivery_info.get("routing_key") or event["queue"]
            event["worker"] = getattr(request, "hostname", None) or event["worker"]
        if reason is not None:
            event["exception_message"] = str(reason)[:500]
        _capture(event)
    except Exception:
        logger.debug("queuely: task_retry handler failed", exc_info=True)


def _on_worker_ready(sender=None, **_kwargs):
    _worker_event(sender, "online")


def _on_worker_shutdown(sender=None, **_kwargs):
    _worker_event(sender, "offline")


def _on_worker_process_init(**_kwargs):
    # Fires once per prefork child, right after fork() and before it starts
    # consuming tasks. The client/transport objects survived the fork as
    # plain data, but their background thread did not — start a real one
    # here or every task event in this child is buffered and never shipped.
    try:
        if _client is not None:
            _client.transport.start()
    except Exception:
        logger.debug("queuely: worker_process_init handler failed", exc_info=True)


def _worker_event(sender, state: str) -> None:
    try:
        _capture(
            {
                "type": "worker",
                "state": state,
                "hostname": getattr(sender, "hostname", None) or "<unknown>",
                "timestamp": _utcnow(),
            }
        )
    except Exception:
        logger.debug("queuely: worker handler failed", exc_info=True)
