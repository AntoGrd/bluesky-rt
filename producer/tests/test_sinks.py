from __future__ import annotations

from typing import Any

import boto3
import pytest
from botocore.stub import Stubber

from producer.batcher import Batch
from producer.sinks import DryRunSink, KinesisSink, SinkError, _chunks


def batches(n: int, size: int = 10) -> list[Batch]:
    return [Batch(data=bytes([65 + i % 26]) * size, count=1, last_cursor=None) for i in range(n)]


@pytest.fixture
def kinesis() -> Any:
    return boto3.client(
        "kinesis",
        region_name="us-east-1",
        aws_access_key_id="testing",
        aws_secret_access_key="testing",  # fake credentials, stubbed client
    )


def ok(n: int) -> dict[str, Any]:
    # FailedRecordCount is omitted: the model forbids 0 (min 1) in stubbed responses
    return {
        "Records": [{"SequenceNumber": str(i), "ShardId": "shardId-0"} for i in range(n)],
    }


def test_success_in_one_call(kinesis: Any) -> None:
    sink = KinesisSink(kinesis, "s", sleep=lambda _: None)
    with Stubber(kinesis) as stub:
        stub.add_response("put_records", ok(3))
        sink.send(batches(3))
        stub.assert_no_pending_responses()
    assert sink.records_sent == 3


def test_only_failed_records_are_retried(kinesis: Any) -> None:
    sent: list[list[bytes]] = []
    kinesis.meta.events.register(
        "provide-client-params.kinesis.PutRecords",
        lambda params, **_: sent.append([r["Data"] for r in params["Records"]]),
    )
    sink = KinesisSink(kinesis, "s", sleep=lambda _: None)
    partial = {
        "FailedRecordCount": 1,
        "Records": [
            {"SequenceNumber": "1", "ShardId": "shardId-0"},
            {"ErrorCode": "ProvisionedThroughputExceededException", "ErrorMessage": "slow"},
            {"SequenceNumber": "3", "ShardId": "shardId-0"},
        ],
    }
    with Stubber(kinesis) as stub:
        stub.add_response("put_records", partial)
        stub.add_response("put_records", ok(1))
        sink.send(batches(3))
        stub.assert_no_pending_responses()
    assert sent[1] == [sent[0][1]]
    assert sink.records_sent == 3
    assert sink.retried_records == 1


def test_gives_up_after_max_attempts(kinesis: Any) -> None:
    sink = KinesisSink(kinesis, "s", max_attempts=2, sleep=lambda _: None)
    with Stubber(kinesis) as stub:
        stub.add_client_error("put_records", "ResourceNotFoundException")
        stub.add_client_error("put_records", "ResourceNotFoundException")
        with pytest.raises(SinkError):
            sink.send(batches(1))


def test_chunks_respect_put_records_limits() -> None:
    assert [len(c) for c in _chunks(batches(1201))] == [500, 500, 201]
    big = batches(6, size=1_000_000)
    assert [len(c) for c in _chunks(big)] == [5, 1]


def test_dry_run_counts() -> None:
    sink = DryRunSink()
    sink.send(batches(4, size=100))
    assert (sink.batches, sink.events, sink.bytes, sink.max_batch_bytes) == (4, 4, 400, 100)
