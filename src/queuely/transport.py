import atexit
import json
import logging
import threading
import urllib.request

logger = logging.getLogger("queuely")


class Transport:
    """Background thread that ships buffered events to the ingest endpoint.

    Every failure is swallowed: the host application must never notice us.
    """

    def __init__(self, config, buffer):
        self._config = config
        self._buffer = buffer
        self._wake = threading.Event()
        self._stopped = threading.Event()
        self._thread = None

    def start(self) -> None:
        """(Re)start the background flush thread.

        Safe to call more than once per process. Celery's prefork pool forks
        worker children from the already-imported master process, and
        threads never survive fork() — only the calling thread continues in
        the child. Each child must start its own thread (see
        `worker_process_init` in integrations/celery.py), so this always
        builds a fresh Thread rather than reusing one created pre-fork.
        """
        self._stopped.clear()
        self._thread = threading.Thread(
            target=self._run, name="queuely-transport", daemon=True
        )
        self._thread.start()
        atexit.register(self.stop)

    def wake(self) -> None:
        self._wake.set()

    def stop(self) -> None:
        if self._stopped.is_set():
            return
        self._stopped.set()
        self._wake.set()
        if self._thread is not None and self._thread.is_alive():
            self._thread.join(timeout=2.0)
        self._flush()

    def _run(self) -> None:
        while not self._stopped.is_set():
            self._wake.wait(timeout=self._config.flush_interval)
            self._wake.clear()
            self._flush()

    def _flush(self) -> None:
        events = self._buffer.drain()
        if not events:
            return
        body = json.dumps(
            {"environment": self._config.environment, "events": events}
        ).encode("utf-8")
        request = urllib.request.Request(
            self._config.endpoint,
            data=body,
            headers={
                "Content-Type": "application/json",
                "Authorization": "Bearer %s" % self._config.api_key,
                "User-Agent": "queuely-sdk",
            },
        )
        try:
            with urllib.request.urlopen(request, timeout=self._config.timeout) as resp:
                resp.read()
        except Exception:
            logger.debug(
                "queuely: flush failed, dropping %d events", len(events), exc_info=True
            )
