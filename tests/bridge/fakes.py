"""Fakes for driving one per-tenure ``Bridge`` on the test thread.

Leases and the checkpoint store are the real code over the fake fdb, so fences are
real. The listener and producer are scripted fakes that append every call to one
shared ``log``, so tests assert cross-component order.
"""

import threading
from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any
from unittest.mock import create_autospec

import pytest

from fdb_kafka_bridge.bridge.config import BridgeConfig, from_dict
from fdb_kafka_bridge.bridge.pipeline import Bridge
from fdb_kafka_bridge.bridge.startup import StreamSpec
from fdb_kafka_bridge.bridge.tenure import Tenure
from fdb_kafka_bridge.cdc.checkpoint import CheckpointCursor
from fdb_kafka_bridge.cdc.client import FDBClient
from fdb_kafka_bridge.cdc.errors import CDCConsumerClosedError, CDCError
from fdb_kafka_bridge.cdc.lease import Leases
from fdb_kafka_bridge.serialization.errors import SerializationError
from fdbkafka.cdc.v1 import mutations_pb2
from tests.cdc.fake_fdb import FakeClock, LeaseEnv, make_env

NAME = b"s"
TOPIC = "topic"
STREAM_ID = 1
STREAM = SimpleNamespace(name=NAME, stream_id=STREAM_ID, begin_key=b"a", end_key=b"b")


class Runaway(BaseException):
    """A scripted loop ran past its guard; escapes the Bridge's error handling."""


Step = list[mutations_pb2.FDBMutationRecord] | BaseException | Callable[[], Any]


def record(mutations: int = 1) -> mutations_pb2.FDBMutationRecord:
    """A batch record holding ``mutations`` mutations."""
    rec = mutations_pb2.FDBMutationRecord(stream_name="s")
    for i in range(mutations):
        m = rec.batch.mutations.add()
        m.single_key_mutation.key = f"k{i}".encode()
    return rec


class RenewingClock(FakeClock):
    """``FakeClock`` that renews the tenure every time it moves, until stalled."""

    def __init__(self) -> None:
        super().__init__()
        self.tenure: Tenure | None = None
        self.renewing = True

    def _renew(self) -> None:
        if self.renewing and self.tenure is not None and not self.tenure.lost.is_set():
            self.tenure.last_ok_start = self.now

    def advance(self, seconds: float) -> None:
        super().advance(seconds)
        self._renew()

    def sleep(self, seconds: float) -> None:
        super().sleep(seconds)
        self._renew()

    def wait(self, event: threading.Event, timeout: float) -> bool:
        result = super().wait(event, timeout)
        self._renew()
        return result


class FakeListener:
    """Scripted listener with the real one's sticky delivery states."""

    def __init__(
        self, h: "Harness", cursor: Any, before_ack: Callable[[], None] | None
    ) -> None:
        self.h = h
        self.cursor = cursor
        self.before_ack = before_ack
        self.raw_stream_name = NAME
        self.stream_name = "s"
        self.delivery_failed = False
        self.awaiting_ack = False
        self.stopping = False
        self.closed = False
        version = 10 if cursor is None else cursor.last_consumed_version
        self.position = CheckpointCursor(STREAM_ID, version)

    def start(self) -> None:
        self.h.log.append("listener.start")
        if self.h.start_errors:
            item = self.h.start_errors.pop(0)
            if isinstance(item, BaseException):
                raise item
            item()
        if self.cursor is not None and self.before_ack is not None:
            self.before_ack()
            self.h.log.append("restore_ack")
            if self.stopping:
                raise CDCConsumerClosedError("CDC consumer is stopping")

    def poll_records(
        self, bridge_timestamp_ns: int | None = None
    ) -> list[mutations_pb2.FDBMutationRecord]:
        if self.closed or self.stopping:
            raise CDCConsumerClosedError("closed")
        if self.delivery_failed or self.awaiting_ack:
            raise CDCError("sticky listener state")
        self.h.polls += 1
        if self.h.polls > self.h.guard:
            raise Runaway(f"{self.h.polls} polls")
        self.h.log.append("poll")
        item: Any = self.h.script.pop(0) if self.h.script else []
        if callable(item) and not isinstance(item, BaseException):
            item = item()
            item = [] if item is None else item
        if isinstance(item, SerializationError):
            self.delivery_failed = True
        if isinstance(item, BaseException):
            raise item
        self.awaiting_ack = bool(item)
        if item:
            self.position = CheckpointCursor(
                STREAM_ID, self.position.last_consumed_version + 1
            )
        return item

    def get_position(self) -> CheckpointCursor:
        return self.position

    def acknowledge(self) -> None:
        self.h.log.append("ack")
        if self.closed or self.stopping:
            raise CDCConsumerClosedError("stopping")
        if self.h.ack_errors:
            raise self.h.ack_errors.pop(0)
        self.awaiting_ack = False

    def cancel_pending(self) -> None:
        self.h.log.append("cancel_pending")
        self.stopping = True

    def close(self) -> None:
        self.h.log.append("listener.close")
        self.closed = True


class FakeProducer:
    """Producer recording calls; ``fail[method]`` holds errors or hooks to run."""

    def __init__(self, h: "Harness", transactional: bool, name: str) -> None:
        self.h = h
        self.name = name
        self.transactional = transactional
        self.closed = False
        self.fatal = False
        self.produced: list[Any] = []
        self.close_timeouts: list[float] = []
        self.fail: dict[str, list[Any]] = defaultdict(list)

    def _call(self, method: str) -> None:
        self.h.log.append(method)
        if self.fail[method]:
            item = self.fail[method].pop(0)
            if isinstance(item, BaseException):
                raise item
            item()

    def produce(self, topic: str, rec: Any, key: bytes | None = None) -> None:
        self._call("produce")
        self.produced.append((topic, key))

    def flush_or_raise(self, timeout: float = 10.0) -> None:
        self._call("flush")

    def init_transactions(self, timeout: float = 30.0) -> None:
        self._call("init_transactions")

    def begin_transaction(self) -> None:
        self._call("begin")

    def commit_transaction(self, timeout: float = 30.0) -> None:
        self._call("commit")

    def abort_transaction(self, timeout: float = 30.0) -> None:
        self._call("abort")

    def mark_fatal(self) -> None:
        self.fatal = True

    def purge(self) -> None:
        self.h.log.append("purge")

    def close(self, timeout: float = 10.0) -> None:
        self.h.log.append("producer.close")
        self.close_timeouts.append(timeout)
        self.closed = True


@dataclass
class Harness:
    env: LeaseEnv
    clock: RenewingClock
    leases: Leases
    tenure: Tenure
    client: Any
    config: BridgeConfig
    log: list[str] = field(default_factory=list)
    script: list[Step] = field(default_factory=list)
    start_errors: list[Any] = field(default_factory=list)
    ack_errors: list[BaseException] = field(default_factory=list)
    save_hooks: list[Any] = field(default_factory=list)
    listeners: list[FakeListener] = field(default_factory=list)
    producers: list[FakeProducer] = field(default_factory=list)
    listener_kwargs: list[dict[str, Any]] = field(default_factory=list)
    transactional: bool = False
    streams: Any = None
    polls: int = 0
    lists: int = 0
    guard: int = 200
    bridge: Bridge = field(init=False)

    def list_streams(self) -> list[Any]:
        """``list_cdc_streams``: ``streams`` is a list, or a callable returning one."""
        self.lists += 1
        if self.lists > self.guard:
            raise Runaway(f"{self.lists} stream listings")
        return self.streams() if callable(self.streams) else self.streams

    @property
    def producer(self) -> FakeProducer:
        return self.producers[-1]

    @property
    def listener(self) -> FakeListener:
        return self.listeners[-1]

    def new_producer(self) -> FakeProducer:
        producer = FakeProducer(self, self.transactional, f"p{len(self.producers)}")
        self.producers.append(producer)
        return producer

    def shutdown(self, budget: float = 15.0) -> Callable[[], None]:
        """A script step that requests a shutdown release."""
        return lambda: self.bridge.request_release(
            "shutdown", self.clock.monotonic() + budget
        )

    def events(self, caplog: pytest.LogCaptureFixture) -> list[str]:
        return [
            r.getMessage()
            for r in caplog.records
            if r.name == "fdb_kafka_bridge.events"
        ]


def harness(
    monkeypatch: pytest.MonkeyPatch,
    *,
    script: list[Step] | None = None,
    transactional: bool = False,
    pipeline: dict[str, Any] | None = None,
    streams: list[Any] | None = None,
    key_range: tuple[bytes, bytes] | None = None,
) -> Harness:
    """Claim stream ``s`` over the fake fdb and build its tenure's ``Bridge``."""
    clock = RenewingClock()
    env = make_env(monkeypatch, clock=clock)
    leases = env.leases()
    claimed = leases.claim(NAME)
    assert claimed is not None
    tenure = Tenure(claimed.lease, threading.Event(), claimed.started)
    clock.tenure = tenure
    client = create_autospec(FDBClient, instance=True)
    config = from_dict(
        {
            "cdc": {"stream_name": "s", "checkpoint_path": ["c"]},
            "kafka": {"topic": TOPIC},
            "pipeline": {
                "backoff_base_seconds": 0.1,
                "backoff_max_seconds": 0.4,
                **(pipeline or {}),
            },
        }
    )
    h = Harness(env, clock, leases, tenure, client, config)
    h.transactional = transactional
    h.streams = [STREAM] if streams is None else streams
    client.list_cdc_streams.side_effect = h.list_streams
    h.script.extend(script or [])

    def build_listener(*_: Any, **kwargs: Any) -> FakeListener:
        h.listener_kwargs.append(kwargs)
        listener = FakeListener(h, kwargs.get("cursor"), kwargs.get("before_ack"))
        h.listeners.append(listener)
        return listener

    monkeypatch.setattr(
        "fdb_kafka_bridge.bridge.pipeline.FDBMutationListener", build_listener
    )
    store = env.store
    save = store.save

    def logged_save(*args: Any, **kwargs: Any) -> None:
        h.log.append("save")
        if h.save_hooks:
            item = h.save_hooks.pop(0)
            if isinstance(item, BaseException):
                raise item
            item()
        save(*args, **kwargs)

    monkeypatch.setattr(store, "save", logged_save)
    h.bridge = Bridge(
        tenure,
        StreamSpec(NAME, TOPIC, key_range),
        config,
        client=client,
        store=store,
        leases=leases,
        producer=h.new_producer(),
        producer_factory=h.new_producer,
        clock=clock,
    )
    return h


def owner(h: Harness) -> bytes | None:
    """Raw owner record of stream ``s``."""
    return h.env.get(h.env.store.subspace.pack((NAME, "owner")))
