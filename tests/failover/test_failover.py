"""Multi-process failover: real CLI pods against live FDB and Kafka.

Each case runs two pods of the pool on one stream with a fixed-rate writer, then
signals the leader and checks timing, lease state and what reached Kafka.
"""

import os
import signal
import subprocess
import threading
import time
import uuid
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from pathlib import Path

import pytest

from fdb_kafka_bridge.cdc.checkpoint import (
    CheckpointCursor,
    CheckpointStore,
    SinkIdentity,
)
from fdb_kafka_bridge.cdc.client import FDBClient
from fdb_kafka_bridge.cdc.lease import STALE_S, decode_heartbeat, decode_owner
from fdb_kafka_bridge.cdc.listener import strinc
from scripts.takeover_bench.harness import (
    Event,
    PodProcess,
    Writer,
    bridge_command,
    check_delivery,
    read_topic,
)
from tests.checkpoints import peek_cursor

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        not all(
            os.environ.get(flag) == "1"
            for flag in (
                "FDB_CDC_INTEGRATION",
                "KAFKA_INTEGRATION",
                "FAILOVER_INTEGRATION",
            )
        ),
        reason="requires live FDB, Kafka and FAILOVER_INTEGRATION=1",
    ),
]

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
REPO = Path(__file__).resolve().parents[2]
TAKEOVER_BOUND_S = 5.0
DROP_REASONS = {"self_drop", "lease_lost", "fenced"}


@pytest.fixture(scope="session")
def fdb_available() -> None:
    # Pods spawned before the single-node cluster is up would only measure its boot.
    for _ in range(30):
        status = subprocess.run(
            ["fdbcli", "--exec", "status minimal"],
            capture_output=True,
            text=True,
            check=False,
        )
        if "The database is available" in status.stdout:
            return
        time.sleep(1)
    pytest.fail("FDB cluster not available within 30 s")


@dataclass
class Pool:
    client: FDBClient
    store: CheckpointStore
    name: str
    prefix: bytes
    topic: str
    log_dir: Path | None
    pods: list[PodProcess] = field(default_factory=list)

    def spawn(self, pod_name: str, *, with_range: bool = True) -> PodProcess:
        command = bridge_command(
            stream=self.name,
            topic=self.topic,
            checkpoint_path="/".join(self.store.path),
            bootstrap=BOOTSTRAP,
            pod_name=pod_name,
            subspace_prefix=self.prefix.decode() if with_range else None,
        )
        pod = PodProcess(
            pod_name,
            command,
            log_dir=self.log_dir,
            env={"PYTHONPATH": f"{REPO}:{REPO / 'src'}:{REPO / 'protobuf/gen'}"},
        )
        self.pods.append(pod)
        return pod

    def standby(self, pod_name: str) -> PodProcess:
        pod = self.spawn(pod_name)
        pod.wait_event("pod_start")
        return pod

    def events(self, name: str, since: float = 0.0) -> list[Event]:
        found = [e for pod in self.pods for e in pod.events_since(since, name)]
        return sorted(found, key=lambda e: e.t_recv)

    def cursor(self) -> CheckpointCursor | None:
        return peek_cursor(self.store, self.name.encode())

    def _raw(self, kind: str) -> bytes | None:
        key = self.store.subspace.pack((self.name.encode(), kind))
        return self.store.run_transaction(lambda tr: tr.get(key).value)

    def owner_epoch(self) -> int:
        record = decode_owner(self._raw("owner"))
        assert record is not None
        return record.epoch

    def heartbeat(self) -> int:
        return decode_heartbeat(self._raw("hb"))

    def wait_checkpoint(self, version: int, timeout: float = 30.0) -> None:
        _wait(
            lambda: (c := self.cursor()) is not None
            and c.last_consumed_version >= version,
            timeout,
            f"checkpoint never reached {version}",
        )

    def resumes(self) -> list[int | None]:
        """Resume version of every takeover after the first leader, in claim order."""
        checks = self.events("checks_done")[1:]
        return [
            (
                None
                if e.fields["resume_version"] == "none"
                else int(e.fields["resume_version"])
            )
            for e in checks
        ]

    def drops(self) -> list[Event]:
        return self.events("stream_dropped")


def _wait(predicate: Callable[[], bool], timeout: float, what: str) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() >= deadline:
            pytest.fail(what)
        time.sleep(0.1)


@pytest.fixture
def pool(request: pytest.FixtureRequest, fdb_available: None) -> Iterator[Pool]:
    from confluent_kafka.admin import AdminClient, NewTopic

    client = FDBClient()
    client.open()
    name = f"failover-{uuid.uuid4().hex[:12]}"
    topic = f"fdb.cdc.{name}"
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    # One partition, so partition order is the topic's global order.
    admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)])[
        topic
    ].result(30)
    store = CheckpointStore(
        client, sink=SinkIdentity("observer", topic), path=("failover-tests", name)
    )
    store.open()
    log_root = os.environ.get("FAILOVER_LOG_DIR")
    pool = Pool(
        client,
        store,
        name,
        name.encode() + b":",
        topic,
        Path(log_root) / request.node.name if log_root else None,
    )
    try:
        yield pool
    finally:
        for pod in pool.pods:
            if pod.process.poll() is None:
                pod.process.send_signal(signal.SIGCONT)
            pod.kill()
        try:
            client.remove_cdc_stream(name)
        except Exception:
            pass
        del client.db[pool.prefix : strinc(pool.prefix)]
        begin, end = store.key_range()
        del client.db[begin:end]
        client.close()
        admin.delete_topics([topic])[topic].result(30)


def _start(pool: Pool) -> tuple[PodProcess, PodProcess, Writer]:
    """Leader a, standby b, and a running writer with data already checkpointed."""
    a = pool.spawn("pod-a")
    a.wait_event("first_consume")
    b = pool.standby("pod-b")
    writer = Writer(pool.client.db, pool.prefix)
    writer.start()
    _wait(lambda: bool(writer.committed), 10, "writer never committed")
    pool.wait_checkpoint(min(writer.committed))
    return a, b, writer


def _finish(pool: Pool, writer: Writer) -> dict[int, bytes]:
    expected = writer.stop()
    pool.wait_checkpoint(max(expected))
    return expected


def _stop_all(pool: Pool) -> None:
    live = [p for p in pool.pods if p.process.poll() is None]
    for pod in live:
        pod.signal(signal.SIGTERM)
    for pod in live:
        assert pod.exit_code(30) == 0, f"{pod.name} did not exit 0 on SIGTERM"


def test_sigkill_takeovers_lose_nothing(pool: Pool) -> None:
    leader, survivor, writer = _start(pool)
    for kill in range(3):
        killed_at = leader.signal(signal.SIGKILL)
        leader.exit_code(10)
        first = survivor.wait_event("first_consume", since=killed_at, timeout=15)
        assert first.t_recv - killed_at < TAKEOVER_BOUND_S, f"kill {kill}"
        leader, survivor = survivor, pool.standby(f"pod-{kill + 3}")
        time.sleep(1)
    expected = _finish(pool, writer)
    _stop_all(pool)
    resumes = pool.resumes()
    assert len(resumes) >= 3
    delivered = read_topic(BOOTSTRAP, pool.topic, max(expected))
    assert check_delivery(expected, delivered, resumes) == []


def test_sigterm_hands_over_with_no_duplicates(pool: Pool) -> None:
    a, b, writer = _start(pool)
    sent = a.signal(signal.SIGTERM)
    released = a.wait_event("stream_released", since=sent, timeout=10)
    assert released.fields["reason"] == "shutdown"
    assert a.exit_code(15) == 0
    claim = b.wait_event("claim_commit", since=sent, timeout=10)
    assert claim.t_recv - released.t_recv < STALE_S
    first = b.wait_event("first_consume", since=sent, timeout=10)
    assert first.t_recv - sent < TAKEOVER_BOUND_S
    time.sleep(1)
    expected = _finish(pool, writer)
    _stop_all(pool)
    delivered = read_topic(BOOTSTRAP, pool.topic, max(expected))
    # Strict: a graceful handoff re-emits nothing. A self-drop under runner noise
    # is a real signal, so name it rather than tolerate it.
    assert check_delivery(expected, delivered, []) == [], pool.drops()


def test_sigstop_zombie_drops_and_never_writes_after_takeover(pool: Pool) -> None:
    zombie, b, writer = _start(pool)
    samples: list[CheckpointCursor] = []
    sampling = threading.Event()

    def sample() -> None:
        while not sampling.is_set():
            cursor = pool.cursor()
            if cursor is not None:
                samples.append(cursor)
            time.sleep(0.05)

    sampler = threading.Thread(target=sample, daemon=True)
    sampler.start()
    stopped = zombie.signal(signal.SIGSTOP)
    b.wait_event("first_consume", since=stopped, timeout=15)
    claim = b.events_since(stopped, "claim_commit")[-1]
    time.sleep(1)
    zombie.signal(signal.SIGCONT)
    dropped = zombie.wait_event("stream_dropped", since=stopped, timeout=10)
    assert dropped.fields["reason"] in DROP_REASONS
    time.sleep(2)
    assert zombie.events_since(stopped, "stream_released") == []
    assert zombie.events_since(stopped, "claim_start") == []
    assert pool.owner_epoch() == int(claim.fields["epoch"])
    assert zombie.process.poll() is None
    expected = _finish(pool, writer)
    sampling.set()
    sampler.join(5)
    versions = [c.last_consumed_version for c in samples]
    assert versions == sorted(versions), "checkpoint moved backwards"
    _stop_all(pool)
    delivered = read_topic(BOOTSTRAP, pool.topic, max(expected))
    assert check_delivery(expected, delivered, pool.resumes()) == []


def test_blocked_stream_stays_led_then_resumes_once_fixed(pool: Pool) -> None:
    a = pool.spawn("pod-a", with_range=False)
    blocked = a.wait_event(
        "stream_blocked", where=lambda e: e.fields["reason"] == "missing_stream"
    )
    b = pool.spawn("pod-b", with_range=False)
    b.wait_event("pod_start")
    epoch, heartbeat = pool.owner_epoch(), pool.heartbeat()
    time.sleep(12)
    assert b.events_since(0, "claim_start") == []
    assert pool.owner_epoch() == epoch
    assert pool.heartbeat() > heartbeat
    assert len(a.events_since(blocked.t_recv - 0.001, "stream_blocked")) >= 2
    pool.client.register_cdc_stream(
        pool.name.encode(), pool.prefix, strinc(pool.prefix)
    )
    fixed = time.monotonic()
    a.wait_event("stream_unblocked", since=fixed, timeout=15)
    a.wait_event("first_consume", since=fixed, timeout=5)
    _stop_all(pool)
