from __future__ import annotations

import pytest

from producer.batcher import KINESIS_MAX_RECORD_BYTES, Batcher, OversizedEventError
from producer.cursor import Cursor


class FakeClock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def line(n: int) -> bytes:
    return b"x" * (n - 1)  # the batcher appends "\n"


def test_batches_never_exceed_max_bytes() -> None:
    b = Batcher(max_bytes=100, linger_seconds=10)
    out = []
    for i in range(50):
        out += b.add(line(30), Cursor(time_us=i))
    last = b.flush()
    assert last is not None
    out.append(last)
    assert all(batch.size <= 100 for batch in out)
    assert sum(batch.count for batch in out) == 50
    assert all(batch.data.endswith(b"\n") for batch in out)


def test_exact_fill_emits_immediately() -> None:
    b = Batcher(max_bytes=60, linger_seconds=10)
    assert b.add(line(30), None) == []
    done = b.add(line(30), None)
    assert len(done) == 1
    assert done[0].size == 60
    assert b.pending_count == 0


def test_large_event_goes_alone() -> None:
    b = Batcher(max_bytes=100, linger_seconds=10)
    b.add(line(30), None)
    done = b.add(line(500), Cursor(time_us=9))
    assert [d.count for d in done] == [1, 1]
    assert done[1].size == 500
    assert done[1].last_cursor == Cursor(time_us=9)


def test_event_above_kinesis_limit_is_rejected() -> None:
    b = Batcher(max_bytes=100, linger_seconds=10)
    with pytest.raises(OversizedEventError):
        b.add(line(KINESIS_MAX_RECORD_BYTES), None)


def test_linger_flush_uses_clock() -> None:
    clock = FakeClock()
    b = Batcher(max_bytes=1000, linger_seconds=2.0, clock=clock)
    assert b.seconds_until_due() is None
    b.add(line(10), Cursor(time_us=1, seq=1))
    clock.now = 1.5
    assert b.seconds_until_due() == pytest.approx(0.5)
    assert b.flush_if_due() is None
    clock.now = 2.0
    batch = b.flush_if_due()
    assert batch is not None
    assert batch.last_cursor == Cursor(time_us=1, seq=1)
    assert b.seconds_until_due() is None


def test_cursor_is_last_known_in_batch() -> None:
    b = Batcher(max_bytes=1000, linger_seconds=10)
    b.add(line(10), Cursor(time_us=1))
    b.add(line(10), Cursor(time_us=2))
    b.add(line(10), None)  # malformed event: no cursor, keeps the previous one
    batch = b.flush()
    assert batch is not None
    assert batch.last_cursor == Cursor(time_us=2)


def test_existing_newline_not_doubled() -> None:
    b = Batcher(max_bytes=1000, linger_seconds=10)
    b.add(b'{"a":1}\n', None)
    b.add(b'{"a":2}\r\n', None)
    batch = b.flush()
    assert batch is not None
    assert batch.data == b'{"a":1}\n{"a":2}\n'
