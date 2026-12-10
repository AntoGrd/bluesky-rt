from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from urllib.parse import parse_qs, urlsplit

import pytest

from producer.cursor import Cursor
from producer.jetstream import (
    Backoff,
    JetstreamClient,
    MessageSource,
    ProtocolVersion,
    ServerRejectedError,
    build_subscribe_url,
    detect_version,
)

V1 = "wss://jetstream2.us-east.bsky.network/subscribe"
V2 = "wss://jetstream.us-east.bsky.network/xrpc/network.bsky.jetstream.subscribeEvents"


def query(url: str) -> dict[str, list[str]]:
    return parse_qs(urlsplit(url).query)


def test_detect_version() -> None:
    assert detect_version(V1) is ProtocolVersion.V1
    assert detect_version(V1 + "/") is ProtocolVersion.V1
    assert detect_version(V2) is ProtocolVersion.V2


def test_v1_url_rewinds_time_cursor() -> None:
    url = build_subscribe_url(V1, ["a.b.c", "d.e.f"], Cursor(time_us=10_000_000, seq=99), 5)
    assert query(url) == {"wantedCollections": ["a.b.c", "d.e.f"], "cursor": ["5000000"]}


def test_v2_url_uses_exact_seq_and_commit_only() -> None:
    url = build_subscribe_url(V2, ["a.b.c"], Cursor(time_us=10_000_000, seq=99), 5)
    assert query(url) == {"collections": ["a.b.c"], "kinds": ["commit"], "cursor": ["99"]}


def test_v2_url_falls_back_to_time_cursor() -> None:
    url = build_subscribe_url(V2, ["a.b.c"], Cursor(time_us=10_000_000), 5)
    assert query(url)["cursor"] == ["5000000"]


def test_url_without_cursor_and_existing_query_kept() -> None:
    url = build_subscribe_url(V1 + "?compress=false", ["a.b.c"], None, 5)
    assert query(url) == {"compress": ["false"], "wantedCollections": ["a.b.c"]}


def test_backoff_grows_caps_and_resets(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("random.uniform", lambda a, b: b)
    backoff = Backoff(initial=1, maximum=8)
    assert [backoff.next_delay() for _ in range(6)] == [1, 2, 4, 8, 8, 8]
    backoff.reset()
    assert backoff.next_delay() == 1


class ScriptedConnect:
    """Each connection plays one scripted step: a list of messages or an exception."""

    def __init__(
        self,
        steps: list[list[str] | Exception],
        on_disconnect: Callable[[], None] = lambda: None,
    ) -> None:
        self.steps = steps
        self.urls: list[str] = []
        self.on_disconnect = on_disconnect

    @asynccontextmanager
    async def __call__(self, url: str) -> AsyncIterator[MessageSource]:
        self.urls.append(url)
        if not self.steps:
            await asyncio.Event().wait()  # block forever: the test ends by cancellation
        step = self.steps.pop(0)
        if isinstance(step, Exception):
            raise step

        async def gen() -> AsyncIterator[str]:
            for message in step:
                yield message

        yield gen()
        self.on_disconnect()


async def run_client(connect: ScriptedConnect, cursor: list[Cursor | None]) -> list[str]:
    queue: asyncio.Queue[str | bytes] = asyncio.Queue()

    async def no_sleep(delay: float) -> None:
        pass

    client = JetstreamClient(V2, ["app.bsky.feed.post"], 5, connect=connect, sleep=no_sleep)
    task = asyncio.create_task(client.run(queue, lambda: cursor[0]))
    for _ in range(100):  # let the scripted steps play out
        await asyncio.sleep(0)
    assert not connect.steps
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    return [str(queue.get_nowait()) for _ in range(queue.qsize())]


async def test_client_reconnects_with_latest_cursor() -> None:
    cursor: list[Cursor | None] = [None]

    def pipeline_recorded_progress() -> None:
        cursor[0] = Cursor(time_us=1, seq=500)

    connect = ScriptedConnect(
        [["m1", "m2"], OSError("reset"), ["m3"]], on_disconnect=pipeline_recorded_progress
    )
    messages = await run_client(connect, cursor)
    assert messages == ["m1", "m2", "m3"]
    assert "cursor" not in query(connect.urls[0])
    assert query(connect.urls[1])["cursor"] == ["500"]
    assert query(connect.urls[2])["cursor"] == ["500"]


async def test_client_drops_rejected_cursor_once() -> None:
    cursor: list[Cursor | None] = [Cursor(time_us=1, seq=7)]
    connect = ScriptedConnect([ServerRejectedError(400), ["live"]])
    messages = await run_client(connect, cursor)
    assert messages == ["live"]
    assert query(connect.urls[0])["cursor"] == ["7"]
    assert "cursor" not in query(connect.urls[1])
    assert query(connect.urls[2])["cursor"] == ["7"]  # the cursor is used again afterwards


async def test_other_rejections_keep_cursor() -> None:
    cursor: list[Cursor | None] = [Cursor(time_us=1, seq=7)]
    connect = ScriptedConnect([ServerRejectedError(503), ["ok"]])
    assert await run_client(connect, cursor) == ["ok"]
    assert query(connect.urls[1])["cursor"] == ["7"]
