import sys
from types import SimpleNamespace

from queuely.integrations import celery as integration


class FakeClient:
    def __init__(self):
        self.events = []

    def capture(self, event):
        self.events.append(event)


def make_task(name="app.tasks.send_email", retries=0):
    request = SimpleNamespace(
        delivery_info={"routing_key": "default"},
        hostname="worker-1",
        retries=retries,
    )
    return SimpleNamespace(name=name, request=request)


def setup_function(_function):
    integration._client = FakeClient()
    integration._start_times.clear()


def test_prerun_then_success_emits_runtime():
    task = make_task()
    integration._on_task_prerun(task_id="abc", task=task)
    integration._on_task_postrun(task_id="abc", task=task, state="SUCCESS")
    events = integration._client.events
    assert [e["state"] for e in events] == ["started", "succeeded"]
    assert events[1]["runtime_ms"] >= 0
    assert events[1]["queue"] == "default"
    assert events[1]["worker"] == "worker-1"


def test_postrun_skips_non_success_states():
    task = make_task()
    integration._on_task_prerun(task_id="abc", task=task)
    integration._on_task_postrun(task_id="abc", task=task, state="FAILURE")
    assert [e["state"] for e in integration._client.events] == ["started"]


def test_failure_includes_exception():
    task = make_task()
    integration._on_task_failure(
        task_id="abc", exception=ValueError("boom"), sender=task
    )
    event = integration._client.events[0]
    assert event["state"] == "failed"
    assert event["exception_type"] == "ValueError"
    assert event["exception_message"] == "boom"


def test_handlers_never_raise():
    integration._client = None
    integration._on_task_prerun(task_id=None, task=None)
    integration._on_task_failure(task_id=None, exception=None, sender=None)
    integration._on_task_postrun(task_id=None, task=None, state="SUCCESS")


def test_worker_process_init_restarts_transport():
    # Threads don't survive fork(): the prefork pool's forked children must
    # start their own transport thread, or their captured events never ship.
    calls = []
    integration._client = SimpleNamespace(
        transport=SimpleNamespace(start=lambda: calls.append(1))
    )
    integration._on_worker_process_init()
    assert calls == [1]


def test_worker_process_init_never_raises():
    integration._client = None
    integration._on_worker_process_init()


def test_retry_handler_includes_reason_and_prefers_request_fields():
    task = make_task()
    request = SimpleNamespace(
        id="retry-1",
        retries=2,
        hostname="worker-2",
        delivery_info={"routing_key": "priority"},
    )
    integration._on_task_retry(
        request=request, reason=Exception("connection reset"), sender=task
    )
    event = integration._client.events[0]
    assert event["state"] == "retried"
    assert event["task_id"] == "retry-1"
    assert event["retry_count"] == 2
    assert event["worker"] == "worker-2"
    assert event["queue"] == "priority"
    assert event["exception_message"] == "connection reset"


def test_retry_handler_falls_back_to_task_fields_without_request():
    task = make_task()
    integration._on_task_retry(request=None, reason=None, sender=task)
    event = integration._client.events[0]
    assert event["state"] == "retried"
    assert event["queue"] == "default"
    assert event["worker"] == "worker-1"


def test_retry_handler_never_raises():
    integration._client = None
    integration._on_task_retry(request=None, reason=None, sender=None)


def test_worker_ready_emits_online_event():
    sender = SimpleNamespace(hostname="worker-3")
    integration._on_worker_ready(sender=sender)
    event = integration._client.events[0]
    assert event["type"] == "worker"
    assert event["state"] == "online"
    assert event["hostname"] == "worker-3"


def test_worker_shutdown_emits_offline_event():
    sender = SimpleNamespace(hostname="worker-3")
    integration._on_worker_shutdown(sender=sender)
    assert integration._client.events[0]["state"] == "offline"


def test_worker_event_falls_back_to_unknown_hostname():
    sender = SimpleNamespace(hostname=None)
    integration._on_worker_ready(sender=sender)
    assert integration._client.events[0]["hostname"] == "<unknown>"


def test_worker_event_never_raises():
    integration._client = None
    integration._on_worker_ready(sender=None)
    integration._on_worker_shutdown(sender=None)


class HashableFakeTask:
    """A stand-in celery Task: signal dispatch caches receivers by sender
    identity, so (unlike SimpleNamespace, which is unhashable once it
    defines __eq__) this needs plain default hashing."""

    def __init__(self, name, request):
        self.name = name
        self.request = request


def test_connect_wires_signals_and_dispatch_reaches_the_client():
    from celery import signals

    fake_client = FakeClient()
    integration.connect(fake_client)
    try:
        request = SimpleNamespace(
            delivery_info={"routing_key": "default"}, hostname="worker-1", retries=0
        )
        task = HashableFakeTask(name="wired.task", request=request)
        signals.task_prerun.send(sender=task, task_id="wired-1", task=task)
    finally:
        signals.task_prerun.disconnect(integration._on_task_prerun)
        signals.task_postrun.disconnect(integration._on_task_postrun)
        signals.task_failure.disconnect(integration._on_task_failure)
        signals.task_retry.disconnect(integration._on_task_retry)
        signals.worker_ready.disconnect(integration._on_worker_ready)
        signals.worker_shutdown.disconnect(integration._on_worker_shutdown)
        signals.worker_process_init.disconnect(integration._on_worker_process_init)

    assert fake_client.events == [
        {
            "type": "task",
            "task_id": "wired-1",
            "task_name": "wired.task",
            "state": "started",
            "timestamp": fake_client.events[0]["timestamp"],
            "queue": "default",
            "worker": "worker-1",
            "retry_count": 0,
        }
    ]


class RaisingClient:
    """A client whose capture() blows up, to exercise each handler's own
    fail-silent except block (not just the `_client is None` short-circuit,
    which never reaches the except at all)."""

    def capture(self, event):
        raise RuntimeError("capture boom")


def test_prerun_handler_swallows_capture_errors():
    integration._client = RaisingClient()
    integration._on_task_prerun(task_id="abc", task=make_task())  # must not raise


def test_postrun_handler_swallows_capture_errors():
    integration._client = RaisingClient()
    integration._on_task_postrun(task_id="abc", task=make_task(), state="SUCCESS")


def test_failure_handler_swallows_capture_errors():
    integration._client = RaisingClient()
    integration._on_task_failure(
        task_id="abc", exception=ValueError("boom"), sender=make_task()
    )


def test_retry_handler_swallows_capture_errors():
    integration._client = RaisingClient()
    integration._on_task_retry(request=None, reason=None, sender=make_task())


def test_worker_event_swallows_capture_errors():
    integration._client = RaisingClient()
    integration._on_worker_ready(sender=SimpleNamespace(hostname="worker-1"))


def test_worker_process_init_swallows_transport_start_errors():
    class RaisingTransport:
        def start(self):
            raise RuntimeError("start boom")

    integration._client = SimpleNamespace(transport=RaisingTransport())
    integration._on_worker_process_init()  # must not raise


def test_connect_noop_when_celery_not_installed(monkeypatch):
    monkeypatch.setitem(sys.modules, "celery", None)
    before = integration._client
    fake_client = FakeClient()
    integration.connect(fake_client)  # must not raise
    assert integration._client is before  # unchanged: connect() bailed out early
