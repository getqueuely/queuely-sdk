from unittest.mock import MagicMock, patch

from queuely import Client
from queuely.config import Config


def make_config(**overrides):
    values = dict(api_key="qly_test", enabled=True, flush_at=2)
    values.update(overrides)
    return Config(**values)


def test_client_starts_transport_when_enabled():
    with patch("queuely.Transport") as transport_cls:
        transport = transport_cls.return_value
        Client(make_config(enabled=True))
    transport.start.assert_called_once()


def test_client_does_not_start_transport_when_disabled():
    with patch("queuely.Transport") as transport_cls:
        transport = transport_cls.return_value
        Client(make_config(enabled=False))
    transport.start.assert_not_called()


def test_capture_noop_when_disabled():
    with patch("queuely.Transport") as transport_cls:
        transport = transport_cls.return_value
        client = Client(make_config(enabled=False))
        client.capture({"type": "task"})
    assert len(client.buffer) == 0
    transport.wake.assert_not_called()


def test_capture_buffers_event_and_wakes_only_at_threshold():
    with patch("queuely.Transport") as transport_cls:
        transport = transport_cls.return_value
        client = Client(make_config(flush_at=2))
        client.capture({"n": 1})
        transport.wake.assert_not_called()
        client.capture({"n": 2})
        transport.wake.assert_called_once()
    assert len(client.buffer) == 2


def test_capture_swallows_buffer_errors():
    with patch("queuely.Transport"):
        client = Client(make_config())
        client.buffer.add = MagicMock(side_effect=RuntimeError("boom"))
        client.capture({"n": 1})  # must not raise


def test_close_stops_transport():
    with patch("queuely.Transport") as transport_cls:
        transport = transport_cls.return_value
        client = Client(make_config())
        client.close()
    transport.stop.assert_called_once()
