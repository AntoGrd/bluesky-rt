from __future__ import annotations

from pathlib import Path

from producer.cursor import Cursor, FileCursorStore, MemoryCursorStore, ThrottledCursorWriter


def test_file_store_roundtrip(tmp_path: Path) -> None:
    store = FileCursorStore(tmp_path / "sub" / "cursor.json")
    assert store.load() is None
    store.save(Cursor(time_us=123, seq=45))
    assert store.load() == Cursor(time_us=123, seq=45)
    store.save(Cursor(time_us=124))
    assert store.load() == Cursor(time_us=124, seq=None)
    assert [p.name for p in (tmp_path / "sub").iterdir()] == ["cursor.json"]  # no temp left


class FakeClock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def test_throttled_writer_limits_writes() -> None:
    clock = FakeClock()
    store = MemoryCursorStore()
    writer = ThrottledCursorWriter(store, interval_seconds=5, clock=clock)
    for i in range(10):
        writer.update(Cursor(time_us=i))
    assert store.saves == 0
    clock.now = 5
    writer.update(Cursor(time_us=10))
    assert store.saves == 1
    assert store.cursor == Cursor(time_us=10)
    writer.update(Cursor(time_us=11))
    writer.flush()
    assert store.cursor == Cursor(time_us=11)
    writer.flush()  # nothing pending: no extra write
    assert store.saves == 2
