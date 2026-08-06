import threading

from queuely.buffer import EventBuffer


def test_add_returns_current_size():
    buffer = EventBuffer(max_size=10)
    assert buffer.add({"n": 1}) == 1
    assert buffer.add({"n": 2}) == 2


def test_oldest_events_dropped_when_full():
    buffer = EventBuffer(max_size=3)
    for n in range(5):
        buffer.add({"n": n})
    assert [e["n"] for e in buffer.drain()] == [2, 3, 4]


def test_drain_empties_buffer():
    buffer = EventBuffer(max_size=3)
    buffer.add({"n": 1})
    assert buffer.drain() == [{"n": 1}]
    assert buffer.drain() == []
    assert len(buffer) == 0


def test_len_reflects_current_size_without_draining():
    buffer = EventBuffer(max_size=5)
    assert len(buffer) == 0
    buffer.add({"n": 1})
    buffer.add({"n": 2})
    assert len(buffer) == 2
    assert len(buffer) == 2  # len() itself must not drain


def test_zero_size_buffer_drops_everything():
    buffer = EventBuffer(max_size=0)
    buffer.add({"n": 1})
    assert len(buffer) == 0
    assert buffer.drain() == []


def test_concurrent_adds_from_multiple_threads_are_not_lost():
    buffer = EventBuffer(max_size=10_000)

    def worker():
        for i in range(200):
            buffer.add({"i": i})

    threads = [threading.Thread(target=worker) for _ in range(5)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert len(buffer) == 1000
