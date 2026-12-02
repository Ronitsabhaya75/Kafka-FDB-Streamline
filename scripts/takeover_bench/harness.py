"""Multi-process takeover harness: pod processes, a fixed-rate writer, a Kafka reader.

Pods are the real CLI. Their stdout is parsed as ``log_event`` lines, so the event
format in ``fdb_kafka_bridge.bridge.events`` is this harness's input contract.
"""

import json
import os
import re
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from importlib import import_module
from pathlib import Path
from typing import Any, TextIO

from fdbkafka.cdc.v1 import mutations_pb2

EVENT_LOGGER = "fdb_kafka_bridge.events"
# asctime (two tokens), level, logger, then the event message.
_LINE = re.compile(r"^\S+ \S+ \S+ (?P<logger>\S+) (?P<message>.*)$")
_FIELD = re.compile(r'(\w+)=("(?:[^"\\]|\\.)*"|\S+)')


def parse_event(line: str) -> tuple[str, dict[str, str]] | None:
    """Parse one CLI log line into an event name and its raw field values.

    Args:
        line: One line of pod output, in the CLI's
            ``%(asctime)s %(levelname)s %(name)s %(message)s`` format.

    Returns:
        ``(event, fields)`` with JSON-quoted values unquoted, or None if the line
        is not an event line.
    """
    match = _LINE.match(line.rstrip("\n"))
    if match is None or match["logger"] != EVENT_LOGGER:
        return None
    name, _, rest = match["message"].partition(" ")
    fields = {
        key: json.loads(value) if value.startswith('"') else value
        for key, value in _FIELD.findall(rest)
    }
    return name, fields


Delivered = Sequence[tuple[int, frozenset[bytes]]]


def check_delivery(
    expected: Mapping[int, bytes],
    delivered: Delivered,
    resumes: Sequence[int | None],
) -> list[str]:
    """Check a topic against what the writer committed, allowing takeover replays.

    A rewind is a run of version groups at or below the highest one already
    delivered. Each takeover may explain at most one rewind, in order, and only one
    that starts above the new leader's resume version: nothing at or below a saved
    checkpoint is ever re-emitted. Reply boundaries are not visible in Kafka, so
    "at most one duplicated reply" is checked as at most one rewind per takeover.

    Args:
        expected: Writer's committed version to the one key it wrote there.
        delivered: ``(fdb_version, keys)`` per ``VersionEnd`` in topic order.
        resumes: Resume version of each takeover's new leader, in claim order;
            None when it started with no checkpoint.

    Returns:
        One message per violation; empty when the topic is acceptable.
    """
    problems = [
        f"missing version {version} (key {key!r})"
        for version, key in sorted(expected.items())
        if not any(v == version and key in keys for v, keys in delivered)
    ]
    rewinds: list[int] = []
    high: int | None = None
    run_high: int | None = None
    for version, _ in delivered:
        if run_high is not None and version <= run_high:
            continue
        run_high = None
        if high is not None and version <= high:
            rewinds.append(version)
            run_high = high
        else:
            high = version
    pending = iter(resumes)
    for first in rewinds:
        for resume in pending:
            if resume is None or resume < first:
                break
        else:
            problems.append(f"rewind to version {first} not explained by a takeover")
    return problems


def group_versions(values: Iterable[bytes]) -> list[tuple[int, frozenset[bytes]]]:
    """Fold a topic's record values into one entry per ``VersionEnd``.

    Args:
        values: Serialized ``FDBMutationRecord`` values in partition order.

    Returns:
        ``(fdb_version, keys)`` per ``VersionEnd``, where ``keys`` are the
        single-key mutation keys delivered since the previous ``VersionEnd``.
    """
    groups: list[tuple[int, frozenset[bytes]]] = []
    keys: set[bytes] = set()
    for value in values:
        record = mutations_pb2.FDBMutationRecord.FromString(value)
        if record.HasField("batch"):
            keys.update(
                m.single_key_mutation.key
                for m in record.batch.mutations
                if m.HasField("single_key_mutation")
            )
        elif record.HasField("version_end"):
            groups.append((record.version_end.fdb_version, frozenset(keys)))
            keys = set()
    return groups


@dataclass(frozen=True)
class Event:
    """One parsed event line from a pod.

    Attributes:
        pod: Harness name of the pod that logged it.
        name: Event name.
        fields: Raw field values.
        t_recv: Harness ``time.monotonic()`` when the line arrived. One clock for
            every pod; pipe latency is milliseconds against second-scale bounds.
    """

    pod: str
    name: str
    fields: dict[str, str]
    t_recv: float


def bridge_command(
    *,
    stream: str,
    topic: str,
    checkpoint_path: str,
    bootstrap: str,
    pod_name: str,
    subspace_prefix: str | None = None,
    shutdown_timeout_s: float = 5.0,
) -> list[str]:
    """Build the CLI command line for one pod of the pool.

    Args:
        stream: CDC stream name.
        topic: Kafka topic.
        checkpoint_path: ``/``-separated checkpoint directory path.
        bootstrap: Kafka bootstrap servers.
        pod_name: Pod display name.
        subspace_prefix: Captured key prefix; None leaves the stream's range
            unconfigured, so the pod neither registers nor range-checks it.
        shutdown_timeout_s: SIGTERM release budget.

    Returns:
        The argv list.
    """
    command = [
        sys.executable,
        "-m",
        "fdb_kafka_bridge.bridge",
        "--stream-name",
        stream,
        "--topic",
        topic,
        "--checkpoint-path",
        checkpoint_path,
        "--kafka-bootstrap-servers",
        bootstrap,
        "--pod-name",
        pod_name,
        "--shutdown-timeout-s",
        str(shutdown_timeout_s),
    ]
    if subspace_prefix is not None:
        command += ["--subspace-prefix", subspace_prefix]
    return command


class PodProcess:
    """One pod subprocess whose output is parsed into events as it arrives."""

    def __init__(
        self,
        name: str,
        command: Sequence[str],
        *,
        log_dir: Path | None = None,
        env: Mapping[str, str] | None = None,
    ) -> None:
        """Start the process and its output reader.

        Args:
            name: Harness name, attached to every event.
            command: argv to run.
            log_dir: Directory for a raw ``<name>.log`` copy of the output.
            env: Extra environment over ``os.environ``.
        """
        self.name = name
        self._events: list[Event] = []
        self._cond = threading.Condition()
        self._log: TextIO | None = None
        if log_dir is not None:
            log_dir.mkdir(parents=True, exist_ok=True)
            self._log = (log_dir / f"{name}.log").open("w")
        self.process = subprocess.Popen(
            list(command),
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
            env={**os.environ, "PYTHONUNBUFFERED": "1", **(env or {})},
        )
        self._reader = threading.Thread(
            target=self._read, name=f"reader-{name}", daemon=True
        )
        self._reader.start()

    def _read(self) -> None:
        assert self.process.stdout is not None
        for line in self.process.stdout:
            received = time.monotonic()
            if self._log is not None:
                self._log.write(line)
                self._log.flush()
            parsed = parse_event(line)
            if parsed is not None:
                with self._cond:
                    self._events.append(Event(self.name, *parsed, received))
                    self._cond.notify_all()
        if self._log is not None:
            self._log.close()

    def events_since(self, since: float, name: str | None = None) -> list[Event]:
        """Return events received after ``since``, optionally of one name.

        Args:
            since: Harness monotonic time.
            name: Event name filter.

        Returns:
            Matching events in arrival order.
        """
        with self._cond:
            return [
                e
                for e in self._events
                if e.t_recv > since and (name is None or e.name == name)
            ]

    def wait_event(
        self,
        name: str,
        *,
        since: float = 0.0,
        where: Callable[[Event], bool] = lambda _: True,
        timeout: float = 30.0,
    ) -> Event:
        """Block until a matching event arrives.

        Args:
            name: Event name.
            since: Only events received after this harness time count.
            where: Extra predicate on the event.
            timeout: Seconds to wait.

        Returns:
            The first matching event.

        Raises:
            TimeoutError: If none arrives in time.
        """
        deadline = time.monotonic() + timeout
        with self._cond:
            while True:
                for event in self._events:
                    if event.name == name and event.t_recv > since and where(event):
                        return event
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(f"{self.name}: no {name} within {timeout} s")
                self._cond.wait(remaining)

    def signal(self, sig: signal.Signals) -> float:
        """Send a signal.

        Args:
            sig: Signal to send.

        Returns:
            Harness monotonic time just before sending.
        """
        sent = time.monotonic()
        self.process.send_signal(sig)
        return sent

    def exit_code(self, timeout: float) -> int:
        """Wait for the process to exit and its output to drain.

        Args:
            timeout: Seconds to wait.

        Returns:
            The exit status.
        """
        code = self.process.wait(timeout)
        self._reader.join(timeout)
        return code

    def kill(self) -> None:
        """SIGKILL the process if it is still running (and SIGCONT a stopped one)."""
        if self.process.poll() is None:
            self.process.kill()
            self.process.wait(10)
        self._reader.join(10)


class Writer:
    """Commits one key per transaction at a fixed rate, recording each version."""

    def __init__(self, db: Any, prefix: bytes, period_s: float = 0.05) -> None:
        """Bind the writer; ``start`` begins writing.

        Args:
            db: Open ``fdb.Database``.
            prefix: Captured prefix; keys are ``prefix + seq``.
            period_s: Seconds between transaction starts.
        """
        self._db = db
        self._prefix = prefix
        self._period = period_s
        self._stop = threading.Event()
        self.committed: dict[int, bytes] = {}
        self._error: BaseException | None = None
        self._thread = threading.Thread(target=self._run, name="writer", daemon=True)

    def start(self) -> None:
        """Start writing on a background thread."""
        self._thread.start()

    def _run(self) -> None:
        fdb_error = import_module("fdb").FDBError
        seq = 0
        next_at = time.monotonic()
        try:
            while not self._stop.is_set():
                key = self._prefix + b"%08d" % seq
                tr = self._db.create_transaction()
                while True:
                    try:
                        tr[key] = b"v"
                        tr.commit().wait()
                        break
                    except fdb_error as exc:
                        tr.on_error(exc).wait()
                # A commit_unknown_result retry may land the key twice; only the
                # version that reported success is expected.
                self.committed[tr.get_committed_version()] = key
                seq += 1
                next_at += self._period
                self._stop.wait(max(0.0, next_at - time.monotonic()))
        except BaseException as exc:
            self._error = exc

    def stop(self) -> dict[int, bytes]:
        """Stop writing.

        Returns:
            Committed version to the key written there.

        Raises:
            RuntimeError: If the writer thread failed.
        """
        self._stop.set()
        self._thread.join(10)
        if self._error is not None:
            raise RuntimeError("writer failed") from self._error
        return dict(self.committed)


def read_topic(
    bootstrap: str, topic: str, until_version: int, timeout: float = 60.0
) -> list[tuple[int, frozenset[bytes]]]:
    """Read a one-partition topic from the start, committed records only.

    Reads until a ``VersionEnd`` at or above ``until_version`` has arrived and
    the topic then stays idle for a second.

    Args:
        bootstrap: Kafka bootstrap servers.
        topic: Topic to read.
        until_version: Highest version the caller expects.
        timeout: Seconds before giving up.

    Returns:
        ``group_versions`` of the topic.

    Raises:
        TimeoutError: If ``until_version`` never arrives.
    """
    from confluent_kafka import Consumer

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": f"harness-{topic}-{time.monotonic_ns()}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "isolation.level": "read_committed",
        }
    )
    values: list[bytes] = []
    reached = False
    deadline = time.monotonic() + timeout
    try:
        consumer.subscribe([topic])
        while time.monotonic() < deadline:
            message = consumer.poll(1.0)
            if message is None:
                if reached:
                    return group_versions(values)
                continue
            if message.error():
                raise RuntimeError(str(message.error()))
            values.append(message.value())
            record = mutations_pb2.FDBMutationRecord.FromString(message.value())
            if (
                record.HasField("version_end")
                and record.version_end.fdb_version >= until_version
            ):
                reached = True
    finally:
        consumer.close()
    raise TimeoutError(f"{topic}: version {until_version} not delivered")
