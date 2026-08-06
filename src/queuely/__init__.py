"""Queuely SDK — fail-silent observability for Celery tasks."""

import logging

from .buffer import EventBuffer
from .config import Config
from .transport import Transport

__version__ = "0.1.0"

logger = logging.getLogger("queuely")


class Client:
    def __init__(self, config: Config):
        self.config = config
        self.buffer = EventBuffer(config.max_buffer_size)
        self.transport = Transport(config, self.buffer)
        if config.enabled:
            self.transport.start()

    def capture(self, event: dict) -> None:
        if not self.config.enabled:
            return
        try:
            if self.buffer.add(event) >= self.config.flush_at:
                self.transport.wake()
        except Exception:
            logger.debug("queuely: failed to capture event", exc_info=True)

    def close(self) -> None:
        self.transport.stop()


_client = None


def init(api_key=None, **options):
    """Initialise Queuely and hook into Celery's signals. Idempotent."""
    global _client
    if _client is not None:
        return _client
    config = Config.from_env(api_key=api_key, **options)
    _client = Client(config)
    try:
        from .integrations import celery as celery_integration

        celery_integration.connect(_client)
    except Exception:
        logger.debug("queuely: could not connect Celery integration", exc_info=True)
    return _client


def get_client():
    return _client
