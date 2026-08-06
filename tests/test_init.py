import sys
from unittest.mock import patch

import queuely
from queuely.integrations import celery as celery_integration


def setup_function(_function):
    queuely._client = None
    celery_integration._client = None
    celery_integration._start_times.clear()


def teardown_function(_function):
    queuely._client = None
    celery_integration._client = None


def test_init_returns_disabled_client_without_api_key(monkeypatch):
    monkeypatch.delenv("QUEUELY_API_KEY", raising=False)
    with patch("queuely.Transport") as transport_cls:
        client = queuely.init()
    assert client.config.enabled is False
    transport_cls.return_value.start.assert_not_called()
    assert queuely.get_client() is client


def test_init_is_idempotent_and_ignores_later_options(monkeypatch):
    monkeypatch.setenv("QUEUELY_API_KEY", "qly_first")
    with patch("queuely.Transport"):
        first = queuely.init()
        second = queuely.init(api_key="qly_second")
    assert first is second
    assert first.config.api_key == "qly_first"


def test_get_client_returns_none_before_init():
    assert queuely.get_client() is None


def test_init_connects_celery_integration_when_installed(monkeypatch):
    monkeypatch.setenv("QUEUELY_API_KEY", "qly_test")
    with patch("queuely.Transport"):
        client = queuely.init()
    assert celery_integration._client is client


def test_init_swallows_celery_connect_errors(monkeypatch):
    monkeypatch.setenv("QUEUELY_API_KEY", "qly_test")
    with patch("queuely.Transport"), patch.object(
        celery_integration, "connect", side_effect=RuntimeError("boom")
    ):
        client = queuely.init()  # must not raise
    assert client is not None


def test_init_disables_itself_gracefully_when_celery_not_installed(monkeypatch):
    monkeypatch.setenv("QUEUELY_API_KEY", "qly_test")
    monkeypatch.setitem(sys.modules, "celery", None)
    with patch("queuely.Transport"):
        client = queuely.init()  # must not raise even though `import celery` fails
    assert client is not None
    assert celery_integration._client is None
