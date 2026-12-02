"""Pod start: refusals that exit 3, and steps that retry until they succeed."""

import threading
from types import SimpleNamespace
from typing import Any

import pytest

from fdb_kafka_bridge.bridge.config import BridgeConfig, from_dict
from fdb_kafka_bridge.bridge.pod import PodStartRefusedError, pod_start
from fdb_kafka_bridge.cdc.checkpoint import SinkIdentity
from fdb_kafka_bridge.cdc.errors import CDCNotSupportedError, CDCRangeConflictError
from fdb_kafka_bridge.cdc.lease import Leases
from tests.cdc.fake_fdb import LeaseEnv, make_env

RANGE = (b"a", b"b")


@pytest.fixture
def env(monkeypatch: pytest.MonkeyPatch) -> LeaseEnv:
    return make_env(monkeypatch)


def _config(**cdc: Any) -> BridgeConfig:
    return from_dict(
        {
            "cdc": {
                "stream_name": "s",
                "checkpoint_path": ["c"],
                "begin_key": RANGE[0],
                "end_key": RANGE[1],
                **cdc,
            },
            "kafka": {"topic": "topic"},
            "pod": {"name": "pod-a"},
        }
    )


class Client:
    """FDB client over the fake database with a scripted CDC registry."""

    def __init__(self, env: LeaseEnv) -> None:
        self.db = env.db
        self.streams: list[Any] = []
        self.list_errors: list[Exception] = []
        self.register_errors: list[Exception] = []
        self.registered: list[tuple[bytes, bytes, bytes]] = []

    def open(self) -> Any:
        return self.db

    def list_cdc_streams(self) -> list[Any]:
        if self.list_errors:
            raise self.list_errors.pop(0)
        return list(self.streams)

    def register_cdc_stream(self, name: bytes, begin: bytes, end: bytes) -> int:
        if self.register_errors:
            raise self.register_errors.pop(0)
        self.registered.append((name, begin, end))
        self.streams.append(
            SimpleNamespace(name=name, stream_id=1, begin_key=begin, end_key=end)
        )
        return 1


class Producer:
    def __init__(self, log: list[str], failures: list[Exception]) -> None:
        self.log = log
        self.failures = failures
        self.fatal = False
        self.closed = False

    def cluster_id(self, timeout: float) -> str:
        self.log.append("cluster_id")
        if self.failures:
            raise self.failures.pop(0)
        return "cluster"

    def close(self, timeout: float = 10.0) -> None:
        self.closed = True


class Rig:
    def __init__(self, env: LeaseEnv, config: BridgeConfig | None = None) -> None:
        self.env = env
        self.config = config or _config()
        self.client = Client(env)
        self.stop = threading.Event()
        self.log: list[str] = []
        self.cluster_failures: list[Exception] = []
        self.producers: list[Producer] = []
        self.open_error: Exception | None = None

    def open_client(self) -> Client:
        self.log.append("open")
        if self.open_error is not None:
            raise self.open_error
        return self.client

    def new_producer(self) -> Producer:
        producer = Producer(self.log, self.cluster_failures)
        self.producers.append(producer)
        return producer

    def start(self) -> Any:
        return pod_start(
            self.config,
            clock=self.env.clock,
            stop=self.stop,
            open_client=self.open_client,  # type: ignore[arg-type]
            new_producer=self.new_producer,  # type: ignore[arg-type]
        )

    def pod_name(self, handles: Any) -> bytes | None:
        key = handles.store.subspace.pack(("pod", handles.leases.instance_id, "name"))
        return self.env.get(key)


def test_pod_start_registers_the_stream_and_the_pod(env: LeaseEnv) -> None:
    rig = Rig(env)
    handles = rig.start()
    assert rig.client.registered == [(b"s", *RANGE)]
    assert handles.store.sink == SinkIdentity("cluster", "topic")
    assert handles.store.path == ("c",)
    leases = handles.leases
    assert leases.pod_name == "pod-a"
    assert rig.pod_name(handles) == b"pod-a"
    # The producer that fetched the cluster ID becomes the first spare.
    assert handles.spare.take() is rig.producers[0]
    assert handles.new_producer() is rig.producers[1]


def test_fdb_open_failure_refuses_start(env: LeaseEnv) -> None:
    rig = Rig(env)
    rig.open_error = CDCNotSupportedError("no CDC")
    with pytest.raises(PodStartRefusedError) as refused:
        rig.start()
    assert refused.value.reason == "fdb_open"


def test_checkpoint_store_inside_a_captured_range_refuses_before_kafka(
    env: LeaseEnv,
) -> None:
    rig = Rig(env, _config(begin_key=b"\x00", end_key=b"\xff"))
    with pytest.raises(PodStartRefusedError) as refused:
        rig.start()
    assert refused.value.reason == "overlap"
    assert rig.log == ["open"]
    assert rig.client.registered == []


def test_transient_failures_retry_with_backoff(env: LeaseEnv) -> None:
    rig = Rig(env)
    rig.client.list_errors.append(RuntimeError("list blip"))
    rig.cluster_failures += [RuntimeError("broker down"), RuntimeError("again")]
    began = env.clock.monotonic()
    handles = rig.start()
    assert rig.log.count("cluster_id") == 3
    assert handles.store.sink.kafka_cluster_id == "cluster"
    # 0.1 (list) + 0.1 + 0.15 (cluster_id)
    assert env.clock.monotonic() - began == pytest.approx(0.35)


def test_fatal_producer_is_rebuilt_while_fetching_the_cluster_id(
    env: LeaseEnv,
) -> None:
    rig = Rig(env)
    original = Producer.cluster_id

    def cluster_id(self: Producer, timeout: float) -> str:
        if self is rig.producers[0]:
            self.fatal = True
            raise RuntimeError("fatal")
        return original(self, timeout)

    env.monkeypatch.setattr(Producer, "cluster_id", cluster_id)
    handles = rig.start()
    assert rig.producers[0].closed
    assert handles.spare.take() is rig.producers[1]


def test_range_conflict_logs_stream_register_failed_and_continues(
    env: LeaseEnv, caplog: pytest.LogCaptureFixture
) -> None:
    rig = Rig(env)
    rig.client.register_errors.append(CDCRangeConflictError("other range"))
    assert rig.start() is not None
    events = [r.getMessage() for r in caplog.records if r.name.endswith("events")]
    assert events == [
        'stream_register_failed stream=s error="CDCRangeConflictError: other range"'
    ]


def test_transient_registration_failure_is_retried(env: LeaseEnv) -> None:
    rig = Rig(env)
    rig.client.register_errors.append(RuntimeError("timed out"))
    rig.start()
    assert rig.client.registered == [(b"s", *RANGE)]


def test_register_pod_failure_is_retried(env: LeaseEnv) -> None:
    rig = Rig(env)
    calls: list[int] = []
    original = Leases.register_pod

    def flaky(self: Leases) -> None:
        calls.append(1)
        if len(calls) == 1:
            raise RuntimeError("commit failed")
        original(self)

    env.monkeypatch.setattr(Leases, "register_pod", flaky)
    handles = rig.start()
    assert len(calls) == 2
    assert rig.pod_name(handles) == b"pod-a"


def test_stop_during_start_returns_none(env: LeaseEnv) -> None:
    rig = Rig(env)

    def stop_then_fail() -> str:
        rig.stop.set()
        raise RuntimeError("broker down")

    rig.env.monkeypatch.setattr(
        Producer, "cluster_id", lambda self, timeout: stop_then_fail()
    )
    assert rig.start() is None
    assert rig.client.registered == []
