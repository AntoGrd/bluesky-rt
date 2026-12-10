"""Parsing of Jetstream messages (v1 ``/subscribe`` and v2 ``subscribeEvents``).

The producer forwards raw messages untouched; this module only extracts what the
producer needs (kind, cursor, dedup key) and what downstream code will reuse.

v1 shape::

    {"did": ..., "time_us": 1796930947384919, "cursor": 28475240195, "kind": "commit",
     "commit": {"rev": ..., "operation": "create", "collection": ..., "rkey": ..., "record": {...}}}

v2 shape::

    {"$type": "message", "payload": {"$type": "network.bsky.jetstream.subscribeEvents#commit",
     "did": ..., "seq": 28475270846, "time": "2026-12-10T19:29:45.484934Z",
     "operation": "create", "collection": ..., "rkey": ..., "rev": ..., "record": {...}}}
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Final

KNOWN_KINDS: Final = frozenset({"commit", "identity", "account", "sync"})
OPERATIONS_WITH_RECORD: Final = frozenset({"create", "update"})
V2_TYPE_PREFIX: Final = "network.bsky.jetstream.subscribeEvents#"

_EPOCH: Final = datetime(1970, 1, 1, tzinfo=UTC)
_ONE_MICROSECOND: Final = timedelta(microseconds=1)


class MalformedEventError(ValueError):
    """The message cannot be interpreted as a Jetstream event."""


@dataclass(frozen=True, slots=True)
class Commit:
    collection: str
    operation: str
    rkey: str
    rev: str | None
    record: dict[str, Any] | None


@dataclass(frozen=True, slots=True)
class JetstreamEvent:
    """Normalised view of one Jetstream event, independent of the protocol version."""

    kind: str
    did: str
    time_us: int
    seq: int | None
    commit: Commit | None

    @property
    def is_commit(self) -> bool:
        return self.commit is not None

    @property
    def dedup_key(self) -> str | None:
        """``did|collection|rkey|rev`` for commits, ``None`` otherwise."""
        if self.commit is None:
            return None
        c = self.commit
        return f"{self.did}|{c.collection}|{c.rkey}|{c.rev or ''}"


def iso_to_time_us(value: str) -> int:
    """Convert an RFC 3339 timestamp to integer microseconds since the epoch (no float)."""
    try:
        dt = datetime.fromisoformat(value)
    except ValueError as exc:
        raise MalformedEventError(f"invalid timestamp: {value!r}") from exc
    if dt.tzinfo is None:
        raise MalformedEventError(f"timestamp without timezone: {value!r}")
    return (dt - _EPOCH) // _ONE_MICROSECOND


def parse_event(raw: str | bytes) -> JetstreamEvent:
    """Parse a raw Jetstream message, raising :class:`MalformedEventError` when invalid."""
    try:
        doc = json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise MalformedEventError(f"invalid JSON: {exc}") from exc
    if not isinstance(doc, dict):
        raise MalformedEventError("message is not a JSON object")
    if doc.get("$type") == "message":
        return _parse_v2(doc)
    if "kind" in doc:
        return _parse_v1(doc)
    raise MalformedEventError("unrecognised message envelope")


def _parse_v1(doc: dict[str, Any]) -> JetstreamEvent:
    kind = _require_str(doc, "kind")
    if kind not in KNOWN_KINDS:
        raise MalformedEventError(f"unknown kind: {kind!r}")
    time_us = doc.get("time_us")
    if not isinstance(time_us, int):
        raise MalformedEventError("missing or invalid time_us")
    seq = doc.get("cursor")
    commit = None
    if kind == "commit":
        body = doc.get("commit")
        if not isinstance(body, dict):
            raise MalformedEventError("commit event without commit object")
        commit = _parse_commit(body)
    return JetstreamEvent(
        kind=kind,
        did=_require_str(doc, "did"),
        time_us=time_us,
        seq=seq if isinstance(seq, int) else None,
        commit=commit,
    )


def _parse_v2(doc: dict[str, Any]) -> JetstreamEvent:
    payload = doc.get("payload")
    if not isinstance(payload, dict):
        raise MalformedEventError("v2 message without payload object")
    type_ = _require_str(payload, "$type")
    if not type_.startswith(V2_TYPE_PREFIX):
        raise MalformedEventError(f"unknown payload type: {type_!r}")
    kind = type_.removeprefix(V2_TYPE_PREFIX)
    if kind not in KNOWN_KINDS:
        raise MalformedEventError(f"unknown kind: {kind!r}")
    seq = payload.get("seq")
    if not isinstance(seq, int):
        raise MalformedEventError("missing or invalid seq")
    commit = _parse_commit(payload) if kind == "commit" else None
    return JetstreamEvent(
        kind=kind,
        did=_require_str(payload, "did"),
        time_us=iso_to_time_us(_require_str(payload, "time")),
        seq=seq,
        commit=commit,
    )


def _parse_commit(body: dict[str, Any]) -> Commit:
    operation = _require_str(body, "operation")
    record = body.get("record")
    if operation in OPERATIONS_WITH_RECORD:
        if not isinstance(record, dict):
            raise MalformedEventError(f"{operation} commit without record")
    elif operation == "delete":
        record = None  # a delete never carries a record
    else:
        raise MalformedEventError(f"unknown operation: {operation!r}")
    rev = body.get("rev")
    return Commit(
        collection=_require_str(body, "collection"),
        operation=operation,
        rkey=_require_str(body, "rkey"),
        rev=rev if isinstance(rev, str) else None,
        record=record,
    )


def _require_str(obj: dict[str, Any], key: str) -> str:
    value = obj.get(key)
    if not isinstance(value, str) or not value:
        raise MalformedEventError(f"missing or invalid field {key!r}")
    return value
