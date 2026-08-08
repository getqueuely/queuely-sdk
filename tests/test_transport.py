import json
import threading
from unittest.mock import patch

from queuely.buffer import EventBuffer
from queuely.config import Config
from queuely.transport import Transport


class FakeResponse:
    def __enter__(self):
        return self

    def __exit__(self, *exc_info):
        return False

    def read(self):
        return b""


def make_config(**overrides):
    values = dict(
        api_key="qly_test",
        endpoint="https://ingest.example.com/v1/events",
        environment="production",
        flush_interval=0.05,
        flush_at=100,
        max_buffer_size=100,
        timeout=1.0,
        enabled=True,
    )
    values.update(overrides)
    return Config(**values)


def test_flush_does_nothing_when_buffer_empty():
    buffer = EventBuffer(10)
    transport = Transport(make_config(), buffer)
    with patch("queuely.transport.urllib.request.urlopen") as urlopen:
        transport._flush()
    urlopen.assert_not_called()


def test_flush_sends_correct_request_body_and_headers():
    buffer = EventBuffer(10)
    buffer.add({"type": "task", "state": "succeeded"})
    config = make_config(api_key="qly_abc", environment="staging")
    transport = Transport(config, buffer)
    captured = {}

    def fake_urlopen(request, timeout):
        captured["url"] = request.full_url
        captured["headers"] = {k.lower(): v for k, v in request.headers.items()}
        captured["body"] = json.loads(request.data)
        captured["timeout"] = timeout
        return FakeResponse()

    with patch("queuely.transport.urllib.request.urlopen", side_effect=fake_urlopen):
        transport._flush()

    assert captured["url"] == config.endpoint
    assert captured["headers"]["authorization"] == "Bearer qly_abc"
    assert captured["headers"]["content-type"] == "application/json"
    assert captured["headers"]["user-agent"] == "queuely-sdk"
    assert captured["body"] == {
        "environment": "staging",
        "events": [{"type": "task", "state": "succeeded"}],
    }
    assert captured["timeout"] == config.timeout
    assert len(buffer) == 0


def test_flush_swallows_network_errors_and_drops_events():
    buffer = EventBuffer(10)
    buffer.add({"type": "task"})
    transport = Transport(make_config(), buffer)
    with patch("queuely.transport.urllib.request.urlopen", side_effect=OSError("boom")):
        transport._flush()  # must not raise
    assert len(buffer) == 0


def test_flush_swallows_http_errors():
    import urllib.error

    buffer = EventBuffer(10)
    buffer.add({"type": "task"})
    transport = Transport(make_config(), buffer)
    error = urllib.error.HTTPError(
        "https://ingest.example.com/v1/events", 500, "boom", None, None
    )
    with patch("queuely.transport.urllib.request.urlopen", side_effect=error):
        transport._flush()  # must not raise


def test_wake_triggers_immediate_flush_without_waiting_for_interval():
    buffer = EventBuffer(10)
    buffer.add({"type": "task"})
    config = make_config(flush_interval=10)  # long interval; must not be relied on
    transport = Transport(config, buffer)
    flushed = threading.Event()

    def fake_urlopen(request, timeout):
        flushed.set()
        return FakeResponse()

    with patch("queuely.transport.urllib.request.urlopen", side_effect=fake_urlopen):
        transport.start()
        try:
            transport.wake()
            assert flushed.wait(timeout=2), "wake() did not trigger a flush in time"
        finally:
            transport.stop()


def test_periodic_flush_fires_without_explicit_wake():
    buffer = EventBuffer(10)
    config = make_config(flush_interval=0.05)
    transport = Transport(config, buffer)
    with patch("queuely.transport.urllib.request.urlopen", return_value=FakeResponse()):
        transport.start()
        try:
            buffer.add({"type": "task"})
            for _ in range(50):
                if len(buffer) == 0:
                    break
                threading.Event().wait(0.02)
            assert len(buffer) == 0
        finally:
            transport.stop()


def test_stop_flushes_remaining_events_before_returning():
    buffer = EventBuffer(10)
    config = make_config(flush_interval=10)
    transport = Transport(config, buffer)
    sent = []

    def fake_urlopen(request, timeout):
        sent.append(json.loads(request.data))
        return FakeResponse()

    with patch("queuely.transport.urllib.request.urlopen", side_effect=fake_urlopen):
        transport.start()
        buffer.add({"type": "task", "n": 1})
        transport.stop()

    assert sent and sent[0]["events"] == [{"type": "task", "n": 1}]


def test_stop_is_idempotent():
    buffer = EventBuffer(10)
    transport = Transport(make_config(), buffer)
    with patch("queuely.transport.urllib.request.urlopen", return_value=FakeResponse()):
        transport.start()
        transport.stop()
        transport.stop()  # must not hang or raise


def test_start_again_after_stop_creates_a_fresh_thread():
    # Threads don't survive fork(); worker_process_init calls start() again
    # in each forked child and must get a brand new thread, not a reused one.
    buffer = EventBuffer(10)
    transport = Transport(make_config(flush_interval=10), buffer)
    with patch("queuely.transport.urllib.request.urlopen", return_value=FakeResponse()):
        transport.start()
        first_thread = transport._thread
        transport.stop()
        transport.start()
        second_thread = transport._thread
        transport.stop()

    assert first_thread is not second_thread
    assert first_thread.daemon and second_thread.daemon


def test_start_registers_stop_at_exit():
    buffer = EventBuffer(10)
    transport = Transport(make_config(), buffer)
    with patch("queuely.transport.atexit.register") as register, patch(
        "queuely.transport.urllib.request.urlopen", return_value=FakeResponse()
    ):
        transport.start()
        register.assert_called_once_with(transport.stop)
        transport.stop()
