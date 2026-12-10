"""Pipeline orchestration: Jetstream queue -> batching -> sink -> cursor commit.

Delivery semantics are **at-least-once**: the persisted cursor only moves forward once
the batch holding the corresponding event has been accepted by the sink. A crash between
the two replays a few events, which downstream deduplicates on
``did|collection|rkey|rev``.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import math
import time
from collections.abc import Callable
from dataclasses import dataclass

from producer.batcher import Batch, Batcher, OversizedEventError
from producer.config import Settings
from producer.cursor import Cursor, CursorStore, ThrottledCursorWriter
from producer.events import MalformedEventError, parse_event
from producer.jetstream import JetstreamClient
from producer.sinks import Sink

log = logging.getLogger(__name__)


@dataclass(slots=True)
class Stats:
    received: int = 0
    forwarded: int = 0
    skipped_non_commit: int = 0
    malformed: int = 0
    oversized: int = 0
    batches_sent: int = 0
    bytes_sent: int = 0
    last_event_time_us: int | None = None

    def lag_seconds(self, now: float) -> float | None:
        """Processing time minus event time of the latest event (pipeline freshness)."""
        if self.last_event_time_us is None:
            return None
        return now - self.last_event_time_us / 1_000_000

    def summary(self, now: float) -> str:
        avg = self.bytes_sent / self.batches_sent if self.batches_sent else 0.0
        lag = self.lag_seconds(now)
        lag_text = f"{lag:.1f}s" if lag is not None else "n/a"
        return (
            f"received={self.received} forwarded={self.forwarded} "
            f"skipped_non_commit={self.skipped_non_commit} malformed={self.malformed} "
            f"oversized={self.oversized} batches={self.batches_sent} "
            f"avg_batch={avg / 1024:.1f}KiB lag={lag_text}"
        )


class Pipeline:
    """Synchronous core (parsing, batching, cursor bookkeeping), easy to test."""

    def __init__(
        self,
        batcher: Batcher,
        sink: Sink,
        cursor_writer: ThrottledCursorWriter,
        initial_cursor: Cursor | None,
    ) -> None:
        self.batcher = batcher
        self.sink = sink
        self.cursor_writer = cursor_writer
        self.latest_received: Cursor | None = initial_cursor
        self.stats = Stats()

    def handle(self, raw: str | bytes) -> list[Batch]:
        self.stats.received += 1
        data = raw.encode("utf-8") if isinstance(raw, str) else raw
        cursor: Cursor | None = None
        try:
            event = parse_event(data)
        except MalformedEventError as exc:
            # Forwarded as-is: the consumer routes it to the DLQ (never silently dropped).
            self.stats.malformed += 1
            if self.stats.malformed == 1:
                log.warning("first malformed message (%s): %.200r", exc, data)
        else:
            cursor = Cursor(time_us=event.time_us, seq=event.seq)
            self.latest_received = cursor
            self.stats.last_event_time_us = event.time_us
            if not event.is_commit:
                self.stats.skipped_non_commit += 1
                return []
        try:
            batches = self.batcher.add(data, cursor)
        except OversizedEventError as exc:
            self.stats.oversized += 1
            log.error("dropping event: %s", exc)
            return []
        self.stats.forwarded += 1
        return batches

    def deliver(self, batches: list[Batch]) -> None:
        """Blocking: send then commit the cursor of the last delivered event."""
        if not batches:
            return
        self.sink.send(batches)
        for b in batches:
            self.stats.batches_sent += 1
            self.stats.bytes_sent += b.size
            if b.last_cursor is not None:
                self.cursor_writer.update(b.last_cursor)


async def run(
    settings: Settings,
    sink: Sink,
    store: CursorStore,
    client: JetstreamClient,
    *,
    resume: bool = True,
    max_seconds: float | None = None,
    wall_clock: Callable[[], float] = time.time,
) -> Stats:
    initial = store.load() if resume else None
    log.info("starting from cursor %s", initial if initial else "live tail")
    pipeline = Pipeline(
        Batcher(settings.batch_max_bytes, settings.batch_linger_seconds),
        sink,
        ThrottledCursorWriter(store, settings.cursor_flush_seconds),
        initial,
    )
    queue: asyncio.Queue[str | bytes] = asyncio.Queue(maxsize=settings.queue_max_messages)
    reader = asyncio.create_task(client.run(queue, lambda: pipeline.latest_received))
    loop = asyncio.get_running_loop()
    deadline = loop.time() + max_seconds if max_seconds is not None else math.inf
    next_stats = loop.time() + settings.stats_interval_seconds

    async def deliver(batches: list[Batch]) -> None:
        await asyncio.to_thread(pipeline.deliver, batches)

    try:
        while (now := loop.time()) < deadline:
            due = pipeline.batcher.seconds_until_due()
            timeout = min(due if due is not None else math.inf, next_stats - now, deadline - now)
            batches: list[Batch] = []
            try:
                raw = await asyncio.wait_for(queue.get(), timeout=max(timeout, 0.0))
            except TimeoutError:
                pass
            else:
                batches.extend(pipeline.handle(raw))
            if (late := pipeline.batcher.flush_if_due()) is not None:
                batches.append(late)
            await deliver(batches)
            if loop.time() >= next_stats:
                log.info("stats %s", pipeline.stats.summary(wall_clock()))
                next_stats = loop.time() + settings.stats_interval_seconds
            if reader.done():
                reader.result()  # surfaces an unexpected crash of the reader
    finally:
        reader.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await reader
        # Graceful stop: deliver what was already received, then persist the cursor.
        batches = []
        while not queue.empty():
            batches.extend(pipeline.handle(queue.get_nowait()))
        if (last := pipeline.batcher.flush()) is not None:
            batches.append(last)
        try:
            await deliver(batches)
        finally:
            pipeline.cursor_writer.flush()
            log.info("final stats %s", pipeline.stats.summary(wall_clock()))
    return pipeline.stats
