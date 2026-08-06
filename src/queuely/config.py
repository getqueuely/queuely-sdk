import os
from dataclasses import dataclass

DEFAULT_ENDPOINT = "http://localhost:8000/v1/events"


def _env_bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() not in ("0", "false", "no", "off", "")


@dataclass
class Config:
    api_key: str = ""
    endpoint: str = DEFAULT_ENDPOINT
    environment: str = "production"
    flush_interval: float = 2.0
    flush_at: int = 100
    max_buffer_size: int = 10_000
    timeout: float = 3.0
    enabled: bool = True

    @classmethod
    def from_env(cls, **overrides) -> "Config":
        values = {
            "api_key": os.environ.get("QUEUELY_API_KEY", ""),
            "endpoint": os.environ.get("QUEUELY_ENDPOINT", DEFAULT_ENDPOINT),
            "environment": os.environ.get("QUEUELY_ENVIRONMENT", "production"),
            "enabled": _env_bool("QUEUELY_ENABLED", True),
        }
        for key, value in overrides.items():
            if value is not None:
                values[key] = value
        config = cls(**values)
        if not config.api_key:
            config.enabled = False
        return config
