import pytest

from queuely.config import DEFAULT_ENDPOINT, Config, _env_bool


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


def test_defaults_when_nothing_is_set(monkeypatch):
    for var in ("QUEUELY_API_KEY", "QUEUELY_ENDPOINT", "QUEUELY_ENVIRONMENT", "QUEUELY_ENABLED"):
        monkeypatch.delenv(var, raising=False)
    config = Config.from_env()
    assert config.endpoint == DEFAULT_ENDPOINT
    assert config.environment == "production"
    assert config.enabled is False  # no api key always wins


def test_none_overrides_do_not_clobber_env_or_defaults(monkeypatch):
    monkeypatch.setenv("QUEUELY_API_KEY", "qly_env")
    config = Config.from_env(api_key=None, flush_at=None)
    assert config.api_key == "qly_env"
    assert config.flush_at == 100  # dataclass default preserved


def test_non_env_backed_fields_pass_through_as_overrides(monkeypatch):
    monkeypatch.setenv("QUEUELY_API_KEY", "qly_env")
    config = Config.from_env(flush_interval=9.0, flush_at=5, max_buffer_size=42, timeout=7.0)
    assert config.flush_interval == 9.0
    assert config.flush_at == 5
    assert config.max_buffer_size == 42
    assert config.timeout == 7.0


def test_explicit_enabled_false_is_respected_even_with_api_key(monkeypatch):
    monkeypatch.setenv("QUEUELY_API_KEY", "qly_env")
    config = Config.from_env(enabled=False)
    assert config.enabled is False


def test_missing_api_key_forces_disabled_even_if_enabled_true_was_passed(monkeypatch):
    monkeypatch.delenv("QUEUELY_API_KEY", raising=False)
    config = Config.from_env(enabled=True)
    assert config.enabled is False


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("1", True),
        ("true", True),
        ("True", True),
        ("yes", True),
        ("on", True),
        ("0", False),
        ("false", False),
        ("False", False),
        ("no", False),
        ("off", False),
        ("", False),
    ],
)
def test_env_bool_parses_common_truthy_and_falsy_strings(monkeypatch, raw, expected):
    monkeypatch.setenv("QUEUELY_FLAG", raw)
    assert _env_bool("QUEUELY_FLAG", default=not expected) is expected


def test_env_bool_uses_default_when_var_is_unset(monkeypatch):
    monkeypatch.delenv("QUEUELY_FLAG", raising=False)
    assert _env_bool("QUEUELY_FLAG", default=True) is True
    assert _env_bool("QUEUELY_FLAG", default=False) is False
