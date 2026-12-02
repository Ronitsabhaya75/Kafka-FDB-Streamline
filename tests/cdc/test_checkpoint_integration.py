"""Checkpoint durability and optimistic guards against a real FoundationDB."""

import os
import uuid
from collections.abc import Iterator
from importlib import import_module
from typing import Any

import pytest

from fdb_kafka_bridge.cdc.checkpoint import (
    CheckpointCursor,
    CheckpointError,
    CheckpointFormatError,
    CheckpointOverlapError,
    CheckpointRegressionError,
    CheckpointStore,
    CheckpointStreamMismatchError,
    CheckpointWriteError,
    SinkIdentity,
)
from fdb_kafka_bridge.cdc.client import FDBClient
from fdb_kafka_bridge.cdc.lease import Lease, Leases

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        os.environ.get("FDB_CDC_INTEGRATION") != "1", reason="requires live FDB"
    ),
]


@pytest.fixture
def store() -> Iterator[CheckpointStore]:
    client = FDBClient()
    client.open()
    store = CheckpointStore(
        client,
        sink=SinkIdentity("cluster", "topic"),
        path=("bridge-tests", uuid.uuid4().hex),
    )
    try:
        yield store
    finally:
        store.open()
        begin, end = store.key_range()
        del client.db[begin:end]
        client.close()


def _claim(store: CheckpointStore, name: bytes = b"s") -> Lease:
    claimed = Leases(store, pod_name="test").claim(name)
    assert claimed is not None
    return claimed.lease


def test_live_store_guards_and_restart(store: CheckpointStore) -> None:
    store.open(create=False)
    assert store.key_range()
    lease = _claim(store)
    assert store.load(b"s", lease) is None
    store.open()
    assert store.load(b"s", lease) is None
    initial = CheckpointCursor(2**64 - 1, 10)
    store.save(b"s", initial, lease)
    store.save(b"s", initial, lease)
    reopened = CheckpointStore(store.client, sink=store.sink, path=store.path)
    reopened.open(create=False)
    assert reopened.load(b"s", lease) == initial
    store.save(b"s", CheckpointCursor(initial.stream_id, 11), lease)
    with pytest.raises(CheckpointRegressionError):
        store.save(b"s", initial, lease)
    with pytest.raises(CheckpointStreamMismatchError):
        store.save(b"s", CheckpointCursor(1, 12), lease)
    assert store.load(b"s", lease) == CheckpointCursor(initial.stream_id, 11)
    store.delete(b"s")
    assert store.load(b"s", lease) is None


@pytest.mark.parametrize("value", [b"bad", b"", b"\x15\x02", b"\x00", b"\x21\x00"])
def test_corrupt_value_rejected(store: CheckpointStore, value: bytes) -> None:
    store.open()
    lease = _claim(store)
    key = store.subspace.pack((b"s",))
    store.client.db[key] = value
    with pytest.raises(CheckpointFormatError):
        store.load(b"s", lease)


def test_overlap_refuses_without_allocation(store: CheckpointStore) -> None:
    with pytest.raises(CheckpointOverlapError):
        store.open(forbidden_ranges=[(b"", b"\xfe")])
    store.open(forbidden_ranges=[(b"\xfe", b"\xff")])
    store.open()
    with pytest.raises(CheckpointOverlapError):
        store.open(create=False, forbidden_ranges=[store.key_range()])


def test_transaction_timeout_is_wrapped(store: CheckpointStore) -> None:
    def expired(tr: Any) -> None:
        tr.options.set_timeout(1)
        import time

        time.sleep(0.01)
        tr.get(b"bridge-timeout-test").wait()

    with pytest.raises(CheckpointWriteError) as error:
        store.run_transaction(expired)
    assert error.value.__cause__.code == 1031


def test_retry_conflict_and_exhaustion(store: CheckpointStore) -> None:
    fdb = import_module("fdb")
    calls = 0

    def conflict_once(tr: Any) -> str:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise fdb.FDBError(1020)
        return "success"

    assert store.run_transaction(conflict_once) == "success"
    assert calls == 2
    store.retry_limit = 0

    def conflict(tr: Any) -> None:
        raise fdb.FDBError(1020)

    with pytest.raises(CheckpointWriteError, match="retries exhausted"):
        store.run_transaction(conflict)


@pytest.mark.parametrize(
    "sink",
    [SinkIdentity("other-cluster", "topic"), SinkIdentity("cluster", "other-topic")],
)
def test_sink_identity_blocks_load_and_save(
    store: CheckpointStore, sink: SinkIdentity
) -> None:
    from fdb_kafka_bridge.cdc.checkpoint import CheckpointSinkMismatchError

    store.open()
    cursor = CheckpointCursor(1, 10)
    lease = _claim(store)
    store.save(b"s", cursor, lease)
    other = CheckpointStore(store.client, sink=sink, path=store.path)
    other.open(create=False)
    with pytest.raises(CheckpointSinkMismatchError):
        other.load(b"s", lease)
    with pytest.raises(CheckpointSinkMismatchError):
        other.save(b"s", CheckpointCursor(1, 11), lease)
    assert store.load(b"s", lease) == cursor


def test_unversioned_owner_is_unreadable(store: CheckpointStore) -> None:
    from uuid import uuid4

    fdb = import_module("fdb")
    store.open()
    token = uuid4().bytes
    store.client.db[store.subspace.pack((b"s", "owner"))] = fdb.tuple.pack((1, token))
    with pytest.raises(CheckpointFormatError):
        store.verify_owner(b"s", Lease(b"s", 1, token))
    assert Leases(store, pod_name="test").claim(b"s") is None


def test_unopened_subspace_is_rejected(store: CheckpointStore) -> None:
    with pytest.raises(CheckpointError, match="not open"):
        store.key_range()


def test_transaction_timeout_is_write_error(store: CheckpointStore) -> None:
    fdb = import_module("fdb")
    calls = 0

    def fail(tr: Any) -> None:
        nonlocal calls
        calls += 1
        raise fdb.FDBError(1031)

    with pytest.raises(CheckpointWriteError):
        store.run_transaction(fail)
    assert calls == 1


def test_nonretryable_native_error_is_fatal(store: CheckpointStore) -> None:
    fdb = import_module("fdb")
    calls = 0

    def fail(tr: Any) -> None:
        nonlocal calls
        calls += 1
        raise fdb.FDBError(2004)

    with pytest.raises(CheckpointError) as error:
        store.run_transaction(fail)
    assert not isinstance(error.value, CheckpointWriteError)
    assert calls == 1


@pytest.mark.parametrize("code", [1031, 1020, 2004])
def test_error_during_backoff_is_classified(
    store: CheckpointStore, monkeypatch: pytest.MonkeyPatch, code: int
) -> None:
    from unittest.mock import MagicMock

    fdb = import_module("fdb")
    tr = store.client.db.create_transaction()
    tr.on_error = MagicMock(
        return_value=MagicMock(wait=MagicMock(side_effect=fdb.FDBError(code)))
    )
    monkeypatch.setattr(store.client.db, "create_transaction", lambda: tr)

    def conflict(tr: Any) -> None:
        raise fdb.FDBError(1020)

    with pytest.raises(CheckpointError) as error:
        store.run_transaction(conflict)
    assert isinstance(error.value, CheckpointWriteError) is (code in (1031, 1020))


def test_timeout_save_retries_checkpoint_without_republication(
    store: CheckpointStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    import time
    from collections.abc import Callable
    from unittest.mock import MagicMock

    from fdb_kafka_bridge.bridge.pipeline import BridgePipeline
    from fdbkafka.cdc.v1 import mutations_pb2

    store.open()
    lease = _claim(store)
    run_transaction = store.run_transaction
    first = True

    def timeout_once(operation: Callable[[Any], Any], *, write: bool = False) -> Any:
        nonlocal first
        if first and write:
            first = False

            def expired(tr: Any) -> Any:
                tr.options.set_timeout(1)
                time.sleep(0.01)
                return operation(tr)

            return run_transaction(expired, write=write)
        return run_transaction(operation, write=write)

    monkeypatch.setattr(store, "run_transaction", timeout_once)
    listener, producer = MagicMock(), MagicMock()
    listener.raw_stream_name = b"s"
    listener.poll_records.return_value = [
        mutations_pb2.FDBMutationRecord(stream_name="s")
    ]
    listener.get_position.return_value = CheckpointCursor(1, 10)
    producer.transactional = False
    pipeline = BridgePipeline(
        listener, producer, "topic", lambda cursor: store.save(b"s", cursor, lease)
    )
    with pytest.raises(CheckpointWriteError) as error:
        pipeline.step()
    assert error.value.__cause__.code == 1031
    listener.acknowledge.assert_not_called()
    assert store.load(b"s", lease) is None
    assert pipeline.step() == 1
    listener.poll_records.assert_called_once()
    producer.produce.assert_called_once()
    listener.acknowledge.assert_called_once()
    assert store.load(b"s", lease) == CheckpointCursor(1, 10)


def test_truncated_cursor_blocks_the_tenure(store: CheckpointStore) -> None:
    import threading
    from unittest.mock import MagicMock

    from fdb_kafka_bridge.bridge.config import from_dict
    from fdb_kafka_bridge.bridge.pipeline import Bridge
    from fdb_kafka_bridge.bridge.startup import StreamSpec
    from fdb_kafka_bridge.bridge.tenure import Tenure, TenureOutcome
    from fdb_kafka_bridge.cdc.lease import SystemClock

    store.open()
    client = store.client
    client.register_cdc_stream(b"s", b"s/", b"s0")
    try:
        leases = Leases(store, pod_name="test")
        claimed = leases.claim(b"s")
        assert claimed is not None
        store.client.db[store.subspace.pack((b"s",))] = b"\x21\x00"
        tenure = Tenure(claimed.lease, threading.Event(), claimed.started)
        producer = MagicMock()
        producer.transactional = False
        clock = SystemClock()

        class Renewing:
            # No renew thread here: keep the self-drop deadline in the future.
            def monotonic(self) -> float:
                tenure.last_ok_start = clock.monotonic()
                return clock.monotonic()

            def sleep(self, seconds: float) -> None:
                clock.sleep(seconds)

            def wait(self, event: threading.Event, timeout: float) -> bool:
                # The first wait is the blocked recheck: shut down instead.
                bridge.request_release("shutdown", clock.monotonic() + 5)
                return event.is_set()

        bridge = Bridge(
            tenure,
            StreamSpec(b"s", "topic", (b"s/", b"s0")),
            from_dict(
                {
                    "cdc": {"stream_name": "s", "checkpoint_path": ["c"]},
                    "kafka": {"topic": "topic"},
                }
            ),
            client=client,
            store=store,
            leases=leases,
            producer=producer,
            producer_factory=MagicMock,
            clock=Renewing(),
        )
        assert bridge.run() == TenureOutcome("released", "shutdown", failed=False)
        assert bridge.blocked_reason == "checkpoint_format"
    finally:
        client.remove_cdc_stream(b"s")


def test_truncated_owner_record_is_never_claimed(store: CheckpointStore) -> None:
    store.open()
    store.client.db[store.subspace.pack((b"s", "owner"))] = b"\x21\x00"
    assert Leases(store, pod_name="test").claim(b"s") is None
