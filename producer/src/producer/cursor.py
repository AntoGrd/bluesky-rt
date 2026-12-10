"""Persistence of the Jetstream resume position."""

from __future__ import annotations

import json
import os
import time
from collections.abc import Callable
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Protocol


@dataclass(frozen=True, slots=True)
class Cursor:
    """Position in the Jetstream stream.

    ``seq`` is the server sequence number (exact, used by v2); ``time_us`` is the event
    timestamp in microseconds (used by v1, and as a fallback by v2).
    """

    time_us: int
    seq: int | None = None


class CursorStore(Protocol):
    def load(self) -> Cursor | None: ...

    def save(self, cursor: Cursor) -> None: ...


class FileCursorStore:
    """JSON file store with atomic replacement (write to a temp file, then rename)."""

    def __init__(self, path: Path) -> None:
        self.path = path

    def load(self) -> Cursor | None:
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return None
        seq = data.get("seq")
        return Cursor(time_us=int(data["time_us"]), seq=int(seq) if seq is not None else None)

    def save(self, cursor: Cursor) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_name(self.path.name + ".tmp")
        tmp.write_text(json.dumps(asdict(cursor)), encoding="utf-8")
        os.replace(tmp, self.path)


class MemoryCursorStore:
    """In-memory store, for tests."""

    def __init__(self, cursor: Cursor | None = None) -> None:
        self.cursor = cursor
        self.saves = 0

    def load(self) -> Cursor | None:
        return self.cursor

    def save(self, cursor: Cursor) -> None:
        self.cursor = cursor
        self.saves += 1


class ThrottledCursorWriter:
    """Keeps the latest committed cursor in memory and writes it at most every N seconds."""

    def __init__(
        self,
        store: CursorStore,
        interval_seconds: float,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._store = store
        self._interval = interval_seconds
        self._clock = clock
        self._pending: Cursor | None = None
        self._last_write = clock()

    def update(self, cursor: Cursor) -> None:
        self._pending = cursor
        if self._clock() - self._last_write >= self._interval:
            self.flush()

    def flush(self) -> None:
        if self._pending is not None:
            self._store.save(self._pending)
            self._pending = None
        self._last_write = self._clock()
