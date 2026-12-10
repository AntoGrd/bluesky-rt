"""Jetstream WebSocket client: subscription URL and reconnection loop with backoff."""

from __future__ import annotations

import asyncio
import logging
import random
from collections.abc import AsyncIterable, AsyncIterator, Awaitable, Callable, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from enum import StrEnum
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import websockets
from websockets.asyncio.client import connect as ws_connect
from websockets.exceptions import InvalidStatus

from producer.cursor import Cursor

log = logging.getLogger(__name__)

DEFAULT_JETSTREAM_URL = (
    "wss://jetstream.us-east.bsky.network/xrpc/network.bsky.jetstream.subscribeEvents"
)
MAX_MESSAGE_BYTES = 2 * 1024 * 1024


class ProtocolVersion(StrEnum):
    V1 = "v1"  # wss://jetstreamN.<region>.bsky.network/subscribe
    V2 = "v2"  # wss://jetstream.<region>.bsky.network/xrpc/network.bsky.jetstream.subscribeEvents


class ServerRejectedError(Exception):
    """The server refused the WebSocket handshake with an HTTP status."""

    def __init__(self, status: int) -> None:
        super().__init__(f"handshake rejected with HTTP {status}")
        self.status = status


def detect_version(url: str) -> ProtocolVersion:
    path = urlsplit(url).path.rstrip("/")
    return ProtocolVersion.V1 if path.endswith("/subscribe") else ProtocolVersion.V2


def build_subscribe_url(
    base_url: str,
    collections: Sequence[str],
    cursor: Cursor | None,
    rewind_seconds: float,
) -> str:
    """Build the subscription URL for either protocol version.

    - v1: ``wantedCollections=...`` and ``cursor=<time_us - rewind>`` (time-based, so we
      rewind a few seconds and accept duplicates).
    - v2: ``collections=...``, ``kinds=commit`` (identity/account/sync are filtered
      server-side) and ``cursor=<seq>``, which is exact and inclusive. Without a seq,
      v2 also accepts a microsecond timestamp, rewound like v1.
    """
    version = detect_version(base_url)
    parts = urlsplit(base_url)
    params = parse_qsl(parts.query, keep_blank_values=True)
    rewind_us = int(rewind_seconds * 1_000_000)
    if version is ProtocolVersion.V1:
        params += [("wantedCollections", c) for c in collections]
        if cursor is not None:
            params.append(("cursor", str(max(0, cursor.time_us - rewind_us))))
    else:
        params += [("collections", c) for c in collections]
        params.append(("kinds", "commit"))
        if cursor is not None:
            value = cursor.seq if cursor.seq is not None else max(0, cursor.time_us - rewind_us)
            params.append(("cursor", str(value)))
    return urlunsplit(parts._replace(query=urlencode(params)))


class Backoff:
    """Exponential backoff with jitter: delay in [d/2, d], d = min(max, initial * 2**n)."""

    def __init__(self, initial: float = 1.0, maximum: float = 60.0) -> None:
        self.initial = initial
        self.maximum = maximum
        self.failures = 0

    def next_delay(self) -> float:
        ceiling = min(self.maximum, self.initial * 2**self.failures)
        self.failures += 1
        return random.uniform(ceiling / 2, ceiling)

    def reset(self) -> None:
        self.failures = 0


MessageSource = AsyncIterable[str | bytes]
ConnectFn = Callable[[str], AbstractAsyncContextManager[MessageSource]]


@asynccontextmanager
async def websocket_connect(url: str) -> AsyncIterator[MessageSource]:
    """Open a WebSocket; keepalive pings detect half-open connections."""
    try:
        ws = await ws_connect(
            url, open_timeout=15, ping_interval=20, ping_timeout=20, max_size=MAX_MESSAGE_BYTES
        )
    except InvalidStatus as exc:
        raise ServerRejectedError(exc.response.status_code) from exc
    try:
        yield ws
    finally:
        await ws.close()


class JetstreamClient:
    """Pushes raw messages into a queue, reconnecting forever with backoff.

    On reconnection it resumes from ``resume_cursor()``: the position of the last message
    *received* by this process. Messages received but not yet delivered are still held
    by the pipeline, so nothing is lost; after a process restart the pipeline starts from
    the last *delivered* position instead (see ``app.py``).
    """

    def __init__(
        self,
        base_url: str,
        collections: Sequence[str],
        rewind_seconds: float,
        connect: ConnectFn = websocket_connect,
        backoff: Backoff | None = None,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self.base_url = base_url
        self.collections = tuple(collections)
        self.rewind_seconds = rewind_seconds
        self._connect = connect
        self._backoff = backoff or Backoff()
        self._sleep = sleep
        self.connections = 0

    async def run(
        self,
        queue: asyncio.Queue[str | bytes],
        resume_cursor: Callable[[], Cursor | None],
    ) -> None:
        ignore_cursor = False
        while True:
            cursor = None if ignore_cursor else resume_cursor()
            ignore_cursor = False
            url = build_subscribe_url(self.base_url, self.collections, cursor, self.rewind_seconds)
            try:
                async with self._connect(url) as source:
                    self.connections += 1
                    log.info("connected to %s (cursor=%s)", self.base_url, cursor)
                    async for message in source:
                        await queue.put(message)
                        self._backoff.reset()
                log.warning("connection closed by the server")
            except ServerRejectedError as exc:
                if exc.status == 400 and cursor is not None:
                    # v2 answers 400 when the cursor is older than the live window (~36 h):
                    # the gap is unavoidable, resume from the live tail.
                    log.error("cursor %s rejected (HTTP 400): resuming live, data gap", cursor)
                    ignore_cursor = True
                else:
                    log.warning("%s", exc)
            except (OSError, TimeoutError, websockets.exceptions.WebSocketException) as exc:
                log.warning("connection error: %s: %s", type(exc).__name__, exc)
            delay = self._backoff.next_delay()
            log.info("reconnecting in %.1fs", delay)
            await self._sleep(delay)
