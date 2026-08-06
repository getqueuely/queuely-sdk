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
