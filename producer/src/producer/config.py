"""Configuration from environment variables (overridable from the command line)."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

from producer.jetstream import DEFAULT_JETSTREAM_URL

DEFAULT_COLLECTIONS = ("app.bsky.feed.post",)
DEFAULT_STREAM_NAME = "bluesky-rt-events"


@dataclass(frozen=True, slots=True)
class Settings:
    jetstream_url: str = DEFAULT_JETSTREAM_URL
    collections: tuple[str, ...] = DEFAULT_COLLECTIONS
    stream_name: str = DEFAULT_STREAM_NAME
    cursor_path: Path = Path(".cursor.json")
    batch_max_bytes: int = 25_000
    batch_linger_seconds: float = 1.0
    cursor_rewind_seconds: float = 5.0
    cursor_flush_seconds: float = 5.0
    stats_interval_seconds: float = 30.0
    queue_max_messages: int = 10_000

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Settings:
        env = os.environ if env is None else env
        values: dict[str, Any] = {}
        if url := env.get("JETSTREAM_URL"):
            values["jetstream_url"] = url
        if raw := env.get("JETSTREAM_COLLECTIONS"):
            values["collections"] = tuple(c.strip() for c in raw.split(",") if c.strip())
        if name := env.get("KINESIS_STREAM_NAME"):
            values["stream_name"] = name
        if path := env.get("CURSOR_PATH"):
            values["cursor_path"] = Path(path)
        for key, field, cast in (
            ("BATCH_MAX_BYTES", "batch_max_bytes", int),
            ("BATCH_LINGER_SECONDS", "batch_linger_seconds", float),
            ("CURSOR_REWIND_SECONDS", "cursor_rewind_seconds", float),
            ("CURSOR_FLUSH_SECONDS", "cursor_flush_seconds", float),
            ("STATS_INTERVAL_SECONDS", "stats_interval_seconds", float),
            ("QUEUE_MAX_MESSAGES", "queue_max_messages", int),
        ):
            if (raw_value := env.get(key)) is not None:
                values[field] = cast(raw_value)
        return cls(**values)

    def with_overrides(self, **changes: Any) -> Settings:
        return replace(self, **{k: v for k, v in changes.items() if v is not None})
