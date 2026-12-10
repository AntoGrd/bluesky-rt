"""Command line entry point: ``python -m producer [--dry-run] [--collections ...]``."""

from __future__ import annotations

import argparse
import asyncio
import logging
import sys
from pathlib import Path

from producer.app import run
from producer.config import Settings
from producer.cursor import FileCursorStore
from producer.jetstream import JetstreamClient
from producer.sinks import DryRunSink, KinesisSink, Sink

log = logging.getLogger("producer")

DRY_RUN_CURSOR_PATH = Path(".cursor.dry-run.json")


def parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="producer", description="Jetstream -> Kinesis producer")
    parser.add_argument(
        "--dry-run", action="store_true", help="do not write to Kinesis, only count batches"
    )
    parser.add_argument(
        "--collections",
        action="append",
        help="collection NSID to subscribe to (repeatable), default app.bsky.feed.post",
    )
    parser.add_argument("--stream-name", help="Kinesis stream (env KINESIS_STREAM_NAME)")
    parser.add_argument("--url", help="Jetstream endpoint (env JETSTREAM_URL)")
    parser.add_argument("--cursor-path", type=Path, help="cursor file (env CURSOR_PATH)")
    parser.add_argument(
        "--no-resume", action="store_true", help="ignore the stored cursor, start live"
    )
    parser.add_argument("--max-seconds", type=float, help="stop after this many seconds")
    parser.add_argument("--log-level", default="INFO")
    return parser.parse_args(argv)


def build_sink(dry_run: bool, stream_name: str) -> Sink:
    if dry_run:
        return DryRunSink()
    import boto3  # imported lazily: dry-run needs no AWS credentials
    from botocore.config import Config

    session = boto3.session.Session()
    client = session.client(
        "kinesis",
        region_name=session.region_name or "us-east-1",
        config=Config(retries={"mode": "standard", "max_attempts": 3}, connect_timeout=5),
    )
    return KinesisSink(client, stream_name)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    logging.basicConfig(
        level=args.log_level.upper(),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    settings = Settings.from_env()
    cursor_path = args.cursor_path
    if cursor_path is None and args.dry_run:
        # A dry run must never move the cursor used by real runs (events would be skipped).
        cursor_path = DRY_RUN_CURSOR_PATH
    settings = settings.with_overrides(
        jetstream_url=args.url,
        collections=tuple(args.collections) if args.collections else None,
        stream_name=args.stream_name,
        cursor_path=cursor_path,
    )
    log.info(
        "mode=%s url=%s collections=%s stream=%s cursor=%s",
        "dry-run" if args.dry_run else "kinesis",
        settings.jetstream_url,
        ",".join(settings.collections),
        "-" if args.dry_run else settings.stream_name,
        settings.cursor_path,
    )
    client = JetstreamClient(
        settings.jetstream_url, settings.collections, settings.cursor_rewind_seconds
    )
    try:
        asyncio.run(
            run(
                settings,
                build_sink(args.dry_run, settings.stream_name),
                FileCursorStore(settings.cursor_path),
                client,
                resume=not args.no_resume,
                max_seconds=args.max_seconds,
            )
        )
    except KeyboardInterrupt:
        log.info("interrupted, state flushed")
        return 130
    return 0


if __name__ == "__main__":
    sys.exit(main())
