"""Destinations for batches: dry-run (counting only) and Kinesis Data Streams."""

from __future__ import annotations

import logging
import random
import time
import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol

from producer.batcher import Batch

if TYPE_CHECKING:
    from mypy_boto3_kinesis import KinesisClient
    from mypy_boto3_kinesis.type_defs import PutRecordsRequestEntryTypeDef

log = logging.getLogger(__name__)

PUT_RECORDS_MAX_ENTRIES = 500
PUT_RECORDS_MAX_BYTES = 5 * 1024 * 1024


class SinkError(RuntimeError):
    """Batches could not be delivered; the cursor must not move past them."""


class Sink(Protocol):
    def send(self, batches: Sequence[Batch]) -> None:
        """Deliver every batch or raise :class:`SinkError`. Blocking call."""
        ...


@dataclass(slots=True)
class DryRunSink:
    """Delivers nothing, only keeps counters (no per-event logging)."""

    batches: int = 0
    events: int = 0
    bytes: int = 0
    max_batch_bytes: int = 0

    def send(self, batches: Sequence[Batch]) -> None:
        for b in batches:
            self.batches += 1
            self.events += b.count
            self.bytes += b.size
            self.max_batch_bytes = max(self.max_batch_bytes, b.size)


class KinesisSink:
    """``PutRecords`` with retries of the records reported as failed.

    Each batch gets a random partition key: batches spread evenly over shards and
    per-shard ordering is not needed (event time comes from the events themselves).
    """

    def __init__(
        self,
        client: KinesisClient,
        stream_name: str,
        max_attempts: int = 8,
        base_delay_seconds: float = 0.2,
        max_delay_seconds: float = 10.0,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._client = client
        self._stream_name = stream_name
        self._max_attempts = max_attempts
        self._base_delay = base_delay_seconds
        self._max_delay = max_delay_seconds
        self._sleep = sleep
        self.records_sent = 0
        self.retried_records = 0

    def send(self, batches: Sequence[Batch]) -> None:
        for chunk in _chunks(batches):
            self._send_chunk(chunk)

    def _send_chunk(self, batches: Sequence[Batch]) -> None:
        entries: list[PutRecordsRequestEntryTypeDef] = [
            {"Data": b.data, "PartitionKey": uuid.uuid4().hex} for b in batches
        ]
        for attempt in range(1, self._max_attempts + 1):
            try:
                response = self._client.put_records(StreamName=self._stream_name, Records=entries)
            except Exception as exc:  # botocore errors, network errors
                if attempt == self._max_attempts:
                    raise SinkError(f"PutRecords failed after {attempt} attempts") from exc
                log.warning("PutRecords call failed (attempt %d): %s", attempt, exc)
                self._backoff(attempt)
                continue
            failed = [
                entry
                for entry, result in zip(entries, response["Records"], strict=True)
                if "ErrorCode" in result
            ]
            self.records_sent += len(entries) - len(failed)
            if not failed:
                return
            codes = {r.get("ErrorCode") for r in response["Records"] if "ErrorCode" in r}
            if attempt == self._max_attempts:
                raise SinkError(f"{len(failed)} records still failing: {sorted(map(str, codes))}")
            log.warning("%d/%d records failed %s, retrying", len(failed), len(entries), codes)
            self.retried_records += len(failed)
            entries = failed
            self._backoff(attempt)

    def _backoff(self, attempt: int) -> None:
        cap = min(self._max_delay, self._base_delay * 2 ** (attempt - 1))
        self._sleep(random.uniform(0, cap))  # full jitter


def _chunks(batches: Sequence[Batch]) -> list[list[Batch]]:
    """Split into groups that respect the PutRecords limits (500 entries, 5 MiB)."""
    chunks: list[list[Batch]] = []
    current: list[Batch] = []
    size = 0
    for b in batches:
        entry_size = b.size + 32  # partition key
        if current and (
            len(current) >= PUT_RECORDS_MAX_ENTRIES or size + entry_size > PUT_RECORDS_MAX_BYTES
        ):
            chunks.append(current)
            current, size = [], 0
        current.append(b)
        size += entry_size
    if current:
        chunks.append(current)
    return chunks
