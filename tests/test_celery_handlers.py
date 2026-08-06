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
