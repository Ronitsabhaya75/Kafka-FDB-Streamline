"""Live two-stream supervisor verification: isolated checkpoints and topics."""

import os
import time
import uuid
from collections.abc import Callable, Iterator
from dataclasses import dataclass

import pytest
from confluent_kafka import Consumer
from confluent_kafka.admin import AdminClient, NewTopic

from fdb_kafka_bridge.bridge.pipeline import Bridge
from fdb_kafka_bridge.bridge.resolver import StaticConfigResolver
from fdb_kafka_bridge.bridge.stream_spec import StreamSpec
from fdb_kafka_bridge.bridge.supervisor import StreamSupervisor
from fdb_kafka_bridge.bridge.supervisor_config import (
    SupervisorConfig,
    bridge_config_for_spec,
    supervisor_from_dict,
)
from fdb_kafka_bridge.cdc.checkpoint import CheckpointStore, SinkIdentity
from fdb_kafka_bridge.cdc.client import FDBClient
from fdb_kafka_bridge.cdc.listener import strinc
from fdbkafka.cdc.v1 import mutations_pb2

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        os.environ.get("FDB_CDC_INTEGRATION") != "1"
        or os.environ.get("KAFKA_INTEGRATION") != "1",
        reason="requires live FDB and Kafka",
    ),
]

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")


@dataclass
class _Stream:
    """Per-stream live resources for one supervised CDC stream."""

    spec: StreamSpec
    prefix: bytes
    store: CheckpointStore
    consumer: Consumer


@dataclass
class _Live:
    client: FDBClient
    config: SupervisorConfig
    a: _Stream
    b: _Stream


def _wait(predicate: Callable[[], bool], timeout: float = 30.0) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() >= deadline:
            pytest.fail("Timed out waiting for supervisor progress")
        time.sleep(0.1)


@pytest.fixture
def live() -> Iterator[_Live]:
    client = FDBClient()
    client.open()
    run = uuid.uuid4().hex
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    cluster_id = admin.list_topics(timeout=10).cluster_id

    streams: list[_Stream] = []
    topics: list[str] = []
    try:
        for label in ("a", "b"):
            name = f"sup-{label}-{run}"
            prefix = name.encode() + b":"
            topic = f"fdb.cdc.{name}"
            admin.create_topics(
                [NewTopic(topic, num_partitions=3, replication_factor=1)]
            )[topic].result(30)
            topics.append(topic)
            spec = StreamSpec(
                source_id=f"src-{label}-{run}",
                stream_name=name,
                begin_key=prefix,
                end_key=strinc(prefix),
                topic=topic,
                checkpoint_path=("bridge-tests", name),
                transactional_id=f"tx-{name}",
            )
            store = CheckpointStore(
                client,
                sink=SinkIdentity(cluster_id, topic),
                path=("bridge-tests", name),
            )
            store.open()
            consumer = Consumer(
                {
                    "bootstrap.servers": BOOTSTRAP,
                    "group.id": name,
                    "auto.offset.reset": "earliest",
                    "enable.auto.commit": False,
                    "isolation.level": "read_committed",
                }
            )
            consumer.subscribe([topic])
            streams.append(_Stream(spec, prefix, store, consumer))

        config = supervisor_from_dict(
            {
                "kafka_bootstrap_servers": BOOTSTRAP,
                "shutdown_timeout_seconds": 10,
                "streams": [
                    {
                        "source_id": s.spec.source_id,
                        "stream_name": s.spec.stream_name,
                        "begin_key": s.spec.begin_key.hex(),
                        "end_key": s.spec.end_key.hex(),
                        "topic": s.spec.topic,
                        "checkpoint_path": list(s.spec.checkpoint_path or ()),
                        "transactional_id": s.spec.transactional_id,
                    }
                    for s in streams
                ],
            }
        )
        yield _Live(client, config, streams[0], streams[1])
    finally:
        for s in streams:
            s.consumer.close()
            client.remove_cdc_stream(s.spec.stream_name)
            del client.db[s.prefix : strinc(s.prefix)]
            begin, end = s.store.key_range()
            del client.db[begin:end]
        client.close()
        for topic in topics:
            admin.delete_topics([topic])[topic].result(30)


def _write(client: FDBClient, prefix: bytes, count: int) -> tuple[int, set[bytes]]:
    """Commit ``count`` keys in one transaction; return its version and keys."""
    keys = {prefix + f"k{i}".encode() for i in range(count)}
    tr = client.db.create_transaction()
    for key in keys:
        tr[key] = b"v"
    tr.commit().wait()
    return tr.get_committed_version(), keys


def _read_records(
    consumer: Consumer, target_version: int, key: bytes
) -> list[mutations_pb2.FDBMutationRecord]:
    """Consume until a VersionEnd at or past ``target_version`` is seen."""
    records: list[mutations_pb2.FDBMutationRecord] = []
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        message = consumer.poll(1)
        if message is None:
            continue
        assert not message.error(), message.error()
        assert message.key() == key
        record = mutations_pb2.FDBMutationRecord.FromString(message.value())
        records.append(record)
        if (
            record.HasField("version_end")
            and record.version_end.fdb_version >= target_version
        ):
            return records
    pytest.fail("Kafka did not receive the final VersionEnd")


def _assert_stream_records(
    records: list[mutations_pb2.FDBMutationRecord],
    prefix: bytes,
    expected: dict[int, set[bytes]],
) -> None:
    """Check at-least-once delivery, gap-free sequences and VersionEnd per version."""
    sequences: dict[int, dict[int, bytes]] = {}
    ends: dict[int, int] = {}
    for record in records:
        if record.HasField("batch"):
            for mutation in record.batch.mutations:
                index = mutation.version_index
                key = mutation.single_key_mutation.key
                assert key.startswith(prefix), f"cross-stream key {key!r}"
                # Redelivery after a replay must be identical, not divergent.
                assert (
                    sequences.setdefault(index.fdb_version, {}).setdefault(
                        index.sequence_no, key
                    )
                    == key
                )
        elif record.HasField("version_end"):
            ends[record.version_end.fdb_version] = record.version_end.total_mutations
    assert set(sequences) == set(expected)
    for version, keys in expected.items():
        by_seq = sequences[version]
        assert sorted(by_seq) == list(range(len(by_seq))), "sequence gap"
        assert set(by_seq.values()) == keys
        assert ends[version] == len(keys)


def test_two_streams_are_isolated(live: _Live) -> None:
    client, a, b = live.client, live.a, live.b
    supervisor = StreamSupervisor(
        StaticConfigResolver(live.config.streams),
        bridge_factory=lambda spec: Bridge(bridge_config_for_spec(live.config, spec)),
        shutdown_timeout_seconds=live.config.shutdown_timeout_seconds,
    )
    supervisor.start()
    stopped = False
    try:
        _wait(lambda: supervisor.health().ready)
        registered = {s.name for s in client.list_cdc_streams()}
        assert {a.spec.stream_name.encode(), b.spec.stream_name.encode()} <= registered

        version_a, keys_a = _write(client, a.prefix, 4)
        version_b, keys_b = _write(client, b.prefix, 7)
        assert version_a != version_b

        def checkpointed(stream: _Stream, version: int) -> bool:
            cursor = stream.store.load(stream.spec.stream_name.encode())
            return cursor is not None and cursor.last_consumed_version >= version

        _wait(lambda: checkpointed(a, version_a) and checkpointed(b, version_b))
        assert supervisor.health().unhealthy_count == 0

        records_a = _read_records(a.consumer, version_a, a.spec.stream_name.encode())
        records_b = _read_records(b.consumer, version_b, b.spec.stream_name.encode())
        _assert_stream_records(records_a, a.prefix, {version_a: keys_a})
        _assert_stream_records(records_b, b.prefix, {version_b: keys_b})

        # Neither checkpoint subspace holds the other stream's identity.
        assert a.store.load(b.spec.stream_name.encode()) is None
        assert b.store.load(a.spec.stream_name.encode()) is None
        cursor_a = a.store.load(a.spec.stream_name.encode())
        cursor_b = b.store.load(b.spec.stream_name.encode())
        assert cursor_a is not None and cursor_b is not None
        assert cursor_a.last_consumed_version >= version_a
        assert cursor_b.last_consumed_version >= version_b

        supervisor.stop()
        stopped = True
        assert supervisor.health().workers == ()
    finally:
        if not stopped:
            supervisor.stop()
