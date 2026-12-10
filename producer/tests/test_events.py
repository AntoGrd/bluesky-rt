from __future__ import annotations

import json
from collections import Counter

import pytest

from producer.events import MalformedEventError, iso_to_time_us, parse_event

V2_UPDATE = json.dumps(
    {
        "$type": "message",
        "payload": {
            "$type": "network.bsky.jetstream.subscribeEvents#commit",
            "cid": "bafy",
            "collection": "app.bsky.feed.post",
            "did": "did:plc:abc",
            "operation": "update",
            "record": {"$type": "app.bsky.feed.post", "text": "edited"},
            "rev": "3n4dmglrkmv2b",
            "rkey": "3n4dm6zzn2s2n",
            "seq": 42,
            "time": "2026-12-10T19:29:46.185077Z",
        },
    }
)
V2_SYNC = (
    '{"$type":"message","payload":{"$type":"network.bsky.jetstream.subscribeEvents#sync",'
    '"did":"did:plc:x","seq":7,"sync":{"did":"did:plc:x","rev":"r","seq":0,"time":""},'
    '"time":"2026-12-10T19:30:12.635587Z"}}'
)


def test_v2_sample_parses_entirely(v2_lines: list[str]) -> None:
    kinds: Counter[tuple[str, str | None]] = Counter()
    for line in v2_lines:
        event = parse_event(line)
        kinds[(event.kind, event.commit.operation if event.commit else None)] += 1
    assert kinds[("commit", "create")] > 0
    assert kinds[("commit", "delete")] > 0
    assert kinds[("identity", None)] > 0


def test_v1_sample_parses_entirely(v1_lines: list[str]) -> None:
    events = [parse_event(line) for line in v1_lines]
    assert {e.kind for e in events} >= {"commit", "identity"}
    assert all(e.seq is not None for e in events)  # v1 also exposes the seq as "cursor"


def test_sequences_are_increasing(v2_lines: list[str]) -> None:
    seqs = [parse_event(line).seq or 0 for line in v2_lines]
    assert seqs == sorted(seqs)


def test_delete_has_no_record(v2_lines: list[str]) -> None:
    deletes = [e for e in map(parse_event, v2_lines) if e.commit and e.commit.operation == "delete"]
    assert deletes
    assert all(e.commit is not None and e.commit.record is None for e in deletes)


def test_v1_and_v2_normalise_to_same_fields(v1_lines: list[str]) -> None:
    v1 = next(e for e in map(parse_event, v1_lines) if e.is_commit)
    assert v1.commit is not None
    assert v1.commit.collection == "app.bsky.feed.post"
    assert v1.dedup_key == f"{v1.did}|app.bsky.feed.post|{v1.commit.rkey}|{v1.commit.rev}"


def test_update_and_sync_inline_fixtures() -> None:
    update = parse_event(V2_UPDATE)
    assert update.commit is not None
    assert update.commit.operation == "update"
    assert update.dedup_key == "did:plc:abc|app.bsky.feed.post|3n4dm6zzn2s2n|3n4dmglrkmv2b"
    sync = parse_event(V2_SYNC)
    assert sync.kind == "sync"
    assert sync.dedup_key is None


def test_identity_is_not_a_commit(v2_lines: list[str]) -> None:
    identity = next(e for e in map(parse_event, v2_lines) if e.kind == "identity")
    assert not identity.is_commit
    assert identity.dedup_key is None


def test_iso_to_time_us_keeps_microseconds() -> None:
    assert iso_to_time_us("1970-01-01T00:00:01.000001Z") == 1_000_001
    assert iso_to_time_us("2026-12-10T19:29:45.484934Z") % 1_000_000 == 484_934


@pytest.mark.parametrize(
    "raw",
    [
        "not json",
        "[]",
        "{}",
        '{"kind":"commit","did":"d","time_us":1}',  # commit object missing
        '{"kind":"weird","did":"d","time_us":1}',
        '{"kind":"commit","did":"d","time_us":"x","commit":{}}',
        '{"kind":"commit","did":"d","time_us":1,"commit":{"operation":"create",'
        '"collection":"c","rkey":"r"}}',  # create without record
        '{"kind":"commit","did":"d","time_us":1,"commit":{"operation":"merge",'
        '"collection":"c","rkey":"r"}}',
        '{"$type":"message"}',
        '{"$type":"message","payload":{"$type":"other#commit","did":"d","seq":1}}',
        '{"$type":"message","payload":{"$type":"network.bsky.jetstream.subscribeEvents#commit",'
        '"did":"d","seq":1,"time":"yesterday","operation":"delete","collection":"c","rkey":"r"}}',
        '{"$type":"message","payload":{"$type":"network.bsky.jetstream.subscribeEvents#commit",'
        '"did":"d","time":"2026-01-01T00:00:00Z","operation":"delete","collection":"c",'
        '"rkey":"r"}}',  # no seq
        b"\xff\xfe",
    ],
)
def test_malformed_messages_raise(raw: str | bytes) -> None:
    with pytest.raises(MalformedEventError):
        parse_event(raw)
