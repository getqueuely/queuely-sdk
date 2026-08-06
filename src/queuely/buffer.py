import threading
from collections import deque


class EventBuffer:
    """Thread-safe bounded buffer. When full, the oldest events are dropped."""

    def __init__(self, max_size: int):
        self._events = deque(maxlen=max_size)
        self._lock = threading.Lock()

    def add(self, event: dict) -> int:
        with self._lock:
            self._events.append(event)
            return len(self._events)

    def drain(self) -> list:
        with self._lock:
            events = list(self._events)
            self._events.clear()
            return events

    def __len__(self) -> int:
        with self._lock:
            return len(self._events)
