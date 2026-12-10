from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager

import pytest

from producer.app import run
from producer.batcher import Batch
from producer.config import Settings
from producer.cursor import Cursor, MemoryCursorStore
from producer.events import parse_event
from producer.jetstream import JetstreamClient, MessageSource
from producer.sinks import DryRunSink, SinkError


class RecordingSink:
    def __init__(self) -> None:
        self.batches: list[Batch] = []

    def send(self, batches: Sequence[Batch]) -> None:
        self.batches.extend(batches)


class FailingSink:
    def send(self, batches: Sequence[Batch]) -> None:
        raise SinkError("stream unavailable")


def replay_client(lines: list[str]) -> JetstreamClient:
    """Serves the sample once, then a connection that stays silent."""
    served = False

    @asynccontextmanager
    async def connect(url: str) -> AsyncIterator[MessageSource]:
        nonlocal served
        if served:
            await asyncio.Event().wait()
        served = True

        async def gen() -> AsyncIterator[str]:
            for line in lines:
                yield line

        yield gen()

    return JetstreamClient("wss://example/xrpc/x", ["app.bsky.feed.post"], 5, connect=connect)


SETTINGS = Settings(batch_max_bytes=25_000, batch_linger_seconds=0.05, cursor_flush_seconds=0)


async def test_sample_is_batched_and_cursor_committed(v2_lines: list[str]) -> None:
    sink = RecordingSink()
    store = MemoryCursorStore()
    stats = await run(SETTINGS, sink, store, replay_client(v2_lines), max_seconds=1.0)

    events = [parse_event(line) for line in v2_lines]
    commits = [e for e in events if e.is_commit]
    assert stats.received == len(v2_lines)
    assert stats.forwarded == len(commits)
    assert stats.skipped_non_commit == len(events) - len(commits)
    assert all(b.size <= SETTINGS.batch_max_bytes for b in sink.batches)
    assert sum(b.count for b in sink.batches) == len(commits)

    forwarded = [json.loads(line) for b in sink.batches for line in b.data.splitlines()]
    assert len(forwarded) == len(commits)  # NDJSON lines are valid, raw JSON
    last = commits[-1]
    assert store.cursor == Cursor(time_us=last.time_us, seq=last.seq)


async def test_malformed_lines_are_forwarded_not_dropped(v2_lines: list[str]) -> None:
    sink = DryRunSink()
    lines = [*v2_lines[:50], "garbage{", *v2_lines[50:100]]
    stats = await run(SETTINGS, sink, MemoryCursorStore(), replay_client(lines), max_seconds=0.5)
    assert stats.malformed == 1
    assert sink.events == stats.forwarded


async def test_cursor_not_committed_when_sink_fails(v2_lines: list[str]) -> None:
    store = MemoryCursorStore(Cursor(time_us=1, seq=1))
    with pytest.raises(SinkError):
        await run(SETTINGS, FailingSink(), store, replay_client(v2_lines), max_seconds=0.5)
    assert store.cursor == Cursor(time_us=1, seq=1)
    assert store.saves == 0


async def test_resume_cursor_is_loaded(v2_lines: list[str]) -> None:
    store = MemoryCursorStore(Cursor(time_us=1, seq=123))
    urls: list[str] = []

    @asynccontextmanager
    async def connect(url: str) -> AsyncIterator[MessageSource]:
        urls.append(url)
        await asyncio.Event().wait()
        yield iter([])  # type: ignore[misc]  # never reached

    client = JetstreamClient("wss://example/xrpc/x", ["c"], 5, connect=connect)
    await run(SETTINGS, DryRunSink(), store, client, max_seconds=0.1)
    assert urls
    assert "cursor=123" in urls[0]

    urls.clear()
    await run(SETTINGS, DryRunSink(), store, client, resume=False, max_seconds=0.1)
    assert "cursor=" not in urls[0]


def test_settings_from_env() -> None:
    s = Settings.from_env(
        {"JETSTREAM_COLLECTIONS": "a.b, c.d ,", "BATCH_MAX_BYTES": "1000", "CURSOR_PATH": "x"}
    )
    assert s.collections == ("a.b", "c.d")
    assert s.batch_max_bytes == 1000
    assert str(s.cursor_path) == "x"
    assert s.with_overrides(stream_name=None, collections=("z",)).collections == ("z",)
