from queuely.config import Config


def test_env_vars_are_read(monkeypatch):
    monkeypatch.setenv("QUEUELY_API_KEY", "qly_test")
    monkeypatch.setenv("QUEUELY_ENDPOINT", "https://ingest.example.com/v1/events")
    monkeypatch.setenv("QUEUELY_ENVIRONMENT", "staging")
    config = Config.from_env()
    assert config.api_key == "qly_test"
    assert config.endpoint == "https://ingest.example.com/v1/events"
    assert config.environment == "staging"
    assert config.enabled


def test_explicit_options_win_over_env(monkeypatch):
    monkeypatch.setenv("QUEUELY_API_KEY", "qly_env")
    config = Config.from_env(api_key="qly_direct", flush_at=5)
    assert config.api_key == "qly_direct"
    assert config.flush_at == 5


def test_disabled_without_api_key(monkeypatch):
    monkeypatch.delenv("QUEUELY_API_KEY", raising=False)
    config = Config.from_env()
    assert not config.enabled
