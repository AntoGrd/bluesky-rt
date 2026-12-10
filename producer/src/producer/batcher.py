"""Grouping of events into NDJSON batches, one batch = one Kinesis record."""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass

from producer.cursor import Cursor

KINESIS_MAX_RECORD_BYTES = 1_048_576  # 1 MiB, data + partition key


class OversizedEventError(ValueError):
    """A single event cannot fit in a Kinesis record."""


@dataclass(frozen=True, slots=True)
class Batch:
    data: bytes  # NDJSON: one event per line, each terminated by "\n"
    count: int
    last_cursor: Cursor | None  # cursor of the last event in the batch, if known

    @property
    def size(self) -> int:
        return len(self.data)


class Batcher:
    """Accumulates lines until ``max_bytes`` would be exceeded or ``linger_seconds`` elapsed.

    An event larger than ``max_bytes`` is emitted alone (Kinesis accepts up to 1 MiB);
    an event larger than the Kinesis limit raises :class:`OversizedEventError`.
    """

    def __init__(
        self,
        max_bytes: int,
        linger_seconds: float,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if max_bytes <= 0:
            raise ValueError("max_bytes must be positive")
        self.max_bytes = max_bytes
        self.linger_seconds = linger_seconds
        self._clock = clock
        self._parts: list[bytes] = []
        self._size = 0
        self._cursor: Cursor | None = None
        self._opened_at: float | None = None

    @property
    def pending_count(self) -> int:
        return len(self._parts)

    def add(self, line: bytes, cursor: Cursor | None) -> list[Batch]:
        """Add one event; return the batches that became complete (0, 1 or 2)."""
        line = line.rstrip(b"\r\n") + b"\n"
        if len(line) > KINESIS_MAX_RECORD_BYTES - 64:  # keep room for the partition key
            raise OversizedEventError(f"event of {len(line)} bytes exceeds the Kinesis limit")
        done: list[Batch] = []
        if self._parts and self._size + len(line) > self.max_bytes:
            done.append(self._take())
        if not self._parts:
            self._opened_at = self._clock()
        self._parts.append(line)
        self._size += len(line)
        if cursor is not None:
            self._cursor = cursor
        if self._size >= self.max_bytes:
            done.append(self._take())
        return done

    def seconds_until_due(self) -> float | None:
        """Time left before the open batch must be flushed, ``None`` if nothing is pending."""
        if self._opened_at is None:
            return None
        return max(0.0, self._opened_at + self.linger_seconds - self._clock())

    def flush_if_due(self) -> Batch | None:
        remaining = self.seconds_until_due()
        if remaining is None or remaining > 0:
            return None
        return self._take()

    def flush(self) -> Batch | None:
        return self._take() if self._parts else None

    def _take(self) -> Batch:
        batch = Batch(data=b"".join(self._parts), count=len(self._parts), last_cursor=self._cursor)
        self._parts = []
        self._size = 0
        self._cursor = None
        self._opened_at = None
        return batch
