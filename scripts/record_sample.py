# /// script
# requires-python = ">=3.12"
# dependencies = ["websockets>=13"]
# ///
"""Record a raw Jetstream sample (one JSON message per line) for offline tests.

Usage:
    uv run scripts/record_sample.py --seconds 60 --out data/samples/posts.jsonl
    uv run scripts/record_sample.py --collections app.bsky.feed.post \
        --collections app.bsky.feed.like --seconds 10 --out /tmp/mixed.jsonl

The URL protocol is detected from its path: ``/subscribe`` is Jetstream v1
(``wantedCollections``), anything else is treated as v2 (``collections``).
"""

from __future__ import annotations

import argparse
import asyncio
import os
import time
from pathlib import Path
from urllib.parse import urlencode

import websockets

DEFAULT_URL = (
    "wss://jetstream.us-east.bsky.network/xrpc/network.bsky.jetstream.subscribeEvents"
)


def build_url(base: str, collections: list[str]) -> str:
    param = "wantedCollections" if base.rstrip("/").endswith("/subscribe") else "collections"
    query = urlencode([(param, c) for c in collections])
    sep = "&" if "?" in base else "?"
    return f"{base}{sep}{query}" if query else base


async def record(url: str, seconds: float, out: Path, max_events: int | None) -> int:
    out.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    deadline = time.monotonic() + seconds
    async with websockets.connect(url, open_timeout=15, max_size=2**22) as ws:
        with out.open("w", encoding="utf-8", newline="\n") as fh:
            while time.monotonic() < deadline:
                if max_events is not None and count >= max_events:
                    break
                try:
                    msg = await asyncio.wait_for(ws.recv(), deadline - time.monotonic())
                except TimeoutError:
                    break
                text = msg if isinstance(msg, str) else msg.decode("utf-8")
                fh.write(text.strip() + "\n")
                count += 1
    return count


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--url", default=os.environ.get("JETSTREAM_URL", DEFAULT_URL))
    parser.add_argument("--collections", action="append", default=None)
    parser.add_argument("--seconds", type=float, default=60.0)
    parser.add_argument("--max-events", type=int, default=None)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()

    collections = args.collections or ["app.bsky.feed.post"]
    url = build_url(args.url, collections)
    started = time.monotonic()
    count = asyncio.run(record(url, args.seconds, args.out, args.max_events))
    elapsed = time.monotonic() - started
    size_kb = args.out.stat().st_size / 1024
    print(
        f"recorded {count} messages in {elapsed:.1f}s "
        f"({count / max(elapsed, 1e-9):.1f}/s, {size_kb:.0f} KiB) -> {args.out}"
    )


if __name__ == "__main__":
    main()
