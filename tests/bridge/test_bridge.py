"""BridgePipeline step order, checkpoint failure, metrics and sticky state."""

from __future__ import annotations

from unittest.mock import MagicMock, create_autospec, patch

import pytest
from google.protobuf.timestamp_pb2 import Timestamp

from fdb_kafka_bridge.bridge.pipeline import BridgeMetrics, BridgePipeline
from fdb_kafka_bridge.cdc.checkpoint import CheckpointWriteError
from fdb_kafka_bridge.cdc.client import FDBClient
from fdb_kafka_bridge.cdc.listener import FDBMutationListener
from fdb_kafka_bridge.kafka.producer import MutationProducer
from fdbkafka.cdc.v1 import mutations_pb2


def _make_batch_record(mutation_count: int = 5) -> mutations_pb2.FDBMutationRecord:
    """Create a sample FDBMutationRecord with a batch of mutations."""
    record = mutations_pb2.FDBMutationRecord()
    record.stream_name = "test_stream"
    record.bridge_timestamp.CopyFrom(Timestamp(seconds=1700000000))
    for i in range(mutation_count):
        mutation = record.batch.mutations.add()
        mutation.single_key_mutation.mutation_type = 0
        mutation.single_key_mutation.key = f"key_{i}".encode()
        mutation.single_key_mutation.value = f"value_{i}".encode()
    return record


def test_bridge_metrics_defaults() -> None:
    """Verify BridgeMetrics initializes counters to zero."""
    metrics = BridgeMetrics()
    assert metrics.mutations_published == 0
    assert metrics.records_published == 0
    assert metrics.batches_acked == 0
    assert metrics.errors_retried == 0


def test_pipeline_execution_order() -> None:
    """Verify produce -> flush -> checkpoint -> acknowledge order via attach_mock."""
    mock_listener = create_autospec(FDBMutationListener, instance=True)
    mock_listener.raw_stream_name = b"test_stream"
    mock_listener.stream_name = "test_stream"
    mock_pos = MagicMock(stream_id=1, last_consumed_version=500)
    mock_listener.get_position.return_value = mock_pos

    mock_producer = create_autospec(MutationProducer, instance=True)
    mock_producer.transactional = False
    mock_producer.flush_or_raise.return_value = 0

    batch_rec = _make_batch_record(2)
    mock_listener.poll_records.return_value = [batch_rec]

    checkpoint_callback = MagicMock()

    manager = MagicMock()
    manager.attach_mock(mock_producer.produce, "produce")
    manager.attach_mock(mock_producer.flush_or_raise, "flush")
    manager.attach_mock(checkpoint_callback, "checkpoint")
    manager.attach_mock(mock_listener.acknowledge, "acknowledge")

    pipeline = BridgePipeline(
        mock_listener,
        mock_producer,
        topic="test_topic",
        checkpoint=checkpoint_callback,
        partition_key=b"test_stream",
        flush_timeout_seconds=5.0,
    )
    published = pipeline.step()
    assert published == 1

    expected_call_names = [
        c[0]
        for c in manager.mock_calls
        if c[0] in ("produce", "flush", "checkpoint", "acknowledge")
    ]
    assert expected_call_names == [
        "produce",
        "flush",
        "checkpoint",
        "acknowledge",
    ]
    checkpoint_callback.assert_called_once_with(mock_pos)


def test_checkpoint_persistence_failure_blocks_ack() -> None:
    """Verify that a checkpoint failure raises and prevents FDB acknowledgement."""
    mock_listener = create_autospec(FDBMutationListener, instance=True)
    mock_listener.raw_stream_name = b"test_stream"
    mock_pos = MagicMock(stream_id=1, last_consumed_version=500)
    mock_listener.get_position.return_value = mock_pos

    mock_producer = create_autospec(MutationProducer, instance=True)
    mock_producer.transactional = False
    mock_producer.flush_or_raise.return_value = 0

    batch_rec = _make_batch_record(2)
    mock_listener.poll_records.return_value = [batch_rec]

    pipeline = BridgePipeline(
        mock_listener,
        mock_producer,
        topic="test_topic",
        checkpoint=MagicMock(side_effect=CheckpointWriteError("FDB timeout")),
        partition_key=b"test_stream",
    )

    with pytest.raises(CheckpointWriteError):
        pipeline.step()

    mock_listener.acknowledge.assert_not_called()


def test_producer_and_listener_expose_sticky_state() -> None:
    """Public state properties track the private flags they guard."""
    with patch("fdb_kafka_bridge.kafka.producer.Producer") as producer_class:
        producer_class.return_value.flush.return_value = 0
        producer = MutationProducer("broker:9092")
        assert (producer.closed, producer.fatal) == (False, False)
        producer.mark_fatal()
        assert producer.fatal is True
        producer.close()
        assert producer.closed is True

    listener = FDBMutationListener(
        create_autospec(FDBClient, instance=True), "test_stream"
    )
    assert (listener.delivery_failed, listener.awaiting_ack) == (False, False)
    listener._delivery_failed = True
    listener._awaiting_ack = True
    assert (listener.delivery_failed, listener.awaiting_ack) == (True, True)
