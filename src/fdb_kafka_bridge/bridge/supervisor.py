"""Concurrent multi-stream supervisor: one isolated Bridge thread per CDC stream.

Each worker owns its own ``Bridge`` (and therefore its own consume, produce,
checkpoint and acknowledge loop); the supervisor shares no delivery or cursor
state between workers. A permanent failure in one worker marks only that worker
unhealthy. Startup and registration failures roll back and fail loudly, and
global shutdown runs under a single deadline.
"""

from __future__ import annotations

import contextlib
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Protocol

from fdb_kafka_bridge.bridge.resolver import StreamResolver
from fdb_kafka_bridge.bridge.stream_spec import (
    StreamKey,
    StreamSpec,
    stream_key,
    validate_stream_specs,
)


class WorkerBridge(Protocol):
    """Subset of the ``Bridge`` API that the supervisor drives."""

    def start(self) -> None:
        """Initialize resources; must complete before :meth:`run`."""
        ...

    def run(self) -> None:
        """Block running the stream loop until shutdown or a terminal error."""
        ...

    def request_shutdown(self) -> None:
        """Ask :meth:`run` to return; must not block."""
        ...

    def stop(self, *, deadline: float | None = None) -> None:
        """Tear down within the absolute monotonic ``deadline``."""
        ...


BridgeFactory = Callable[[StreamSpec], WorkerBridge]


class WorkerState(StrEnum):
    """Lifecycle state of a single stream worker."""

    STARTING = "starting"
    RUNNING = "running"
    UNHEALTHY = "unhealthy"
    STOPPED = "stopped"


@dataclass(frozen=True, slots=True)
class WorkerHealth:
    """Point-in-time health of one worker."""

    source_id: str
    stream_name: str
    state: WorkerState
    error: str | None = None


@dataclass(frozen=True, slots=True)
class SupervisorHealth:
    """Aggregate health across all registered workers."""

    workers: tuple[WorkerHealth, ...]
    running_count: int
    unhealthy_count: int
    ready: bool


@dataclass
class _Worker:
    """Registry entry; mutable fields are guarded by the supervisor lock."""

    spec: StreamSpec
    state: WorkerState = WorkerState.STARTING
    error: str | None = None
    bridge: WorkerBridge | None = None
    thread: threading.Thread | None = None
    stopping: bool = field(default=False)


class StreamSupervisor:
    """Run and supervise one ``Bridge`` worker thread per stream.

    Failure policy: startup and ``add_worker`` failures raise and leave no
    registration; a runtime failure of one worker isolates that worker as
    ``UNHEALTHY`` while siblings keep running.
    """

    def __init__(
        self,
        resolver: StreamResolver,
        *,
        bridge_factory: BridgeFactory,
        shutdown_timeout_seconds: float = 20.0,
    ) -> None:
        """Create a supervisor; no workers run until :meth:`start`.

        Args:
            resolver: Source of the initial stream specifications.
            bridge_factory: Builds an unstarted bridge for one spec.
            shutdown_timeout_seconds: Budget used when a stop or removal does
                not receive an explicit deadline.
        """
        self._resolver = resolver
        self._bridge_factory = bridge_factory
        self._shutdown_timeout = shutdown_timeout_seconds
        self._lock = threading.RLock()
        self._workers: dict[StreamKey, _Worker] = {}
        self._shutting_down = False

    def start(self) -> None:
        """Resolve, validate and start every configured worker.

        Raises:
            ValueError: If the resolved specs are invalid or conflicting.
            RuntimeError: If the supervisor is shutting down.
            Exception: Any worker startup failure, after already-started
                workers have been stopped and joined.
        """
        specs = tuple(self._resolver.resolve())
        validate_stream_specs(specs)
        started: list[_Worker] = []
        try:
            for spec in specs:
                started.append(self._start_worker(spec))
        except BaseException:
            with contextlib.suppress(Exception):
                self._stop_workers(started, self._default_deadline())
            raise

    def add_worker(self, spec: StreamSpec) -> None:
        """Validate ``spec`` against the live registry, then start its worker.

        Raises:
            RuntimeError: If the supervisor is shutting down.
            ValueError: On duplicate identity, overlapping range or duplicate
                transactional id relative to currently registered streams.
            Exception: Any startup failure; nothing remains registered.
        """
        self._start_worker(spec)

    def remove_worker(self, key: StreamKey) -> None:
        """Stop one worker within the default budget and drop it.

        Raises:
            KeyError: If no worker is registered under ``key``.
            TimeoutError: If the worker does not stop within the budget; it
                stays registered so removal can be retried.
        """
        with self._lock:
            worker = self._workers[key]
        self._stop_workers([worker], self._default_deadline())

    def health(self) -> SupervisorHealth:
        """Return a consistent snapshot of every worker's state."""
        with self._lock:
            workers = tuple(
                WorkerHealth(
                    source_id=w.spec.source_id,
                    stream_name=w.spec.stream_name,
                    state=w.state,
                    error=w.error,
                )
                for w in self._workers.values()
            )
        running = sum(1 for w in workers if w.state is WorkerState.RUNNING)
        unhealthy = sum(1 for w in workers if w.state is WorkerState.UNHEALTHY)
        return SupervisorHealth(
            workers=workers,
            running_count=running,
            unhealthy_count=unhealthy,
            ready=bool(workers) and running == len(workers),
        )

    def request_shutdown(self) -> None:
        """Refuse further adds and ask every bridge to stop, without blocking."""
        with self._lock:
            self._shutting_down = True
            bridges = [w.bridge for w in self._workers.values() if w.bridge]
        for bridge in bridges:
            bridge.request_shutdown()

    def stop(self, *, deadline: float | None = None) -> None:
        """Stop all workers under one shared deadline.

        Args:
            deadline: Absolute ``time.monotonic()`` deadline; defaults to now
                plus ``shutdown_timeout_seconds``.

        Raises:
            TimeoutError: If any bridge teardown or worker thread outlives the
                deadline. Unfinished workers remain registered.
            Exception: The first bridge teardown failure otherwise.
        """
        with self._lock:
            self._shutting_down = True
            workers = [w for w in self._workers.values() if w.bridge is not None]
        self._stop_workers(
            workers, deadline if deadline is not None else self._default_deadline()
        )

    def _default_deadline(self) -> float:
        return time.monotonic() + self._shutdown_timeout

    def _start_worker(self, spec: StreamSpec) -> _Worker:
        key = stream_key(spec)
        worker = _Worker(spec=spec)
        # Reserve under the lock so concurrent adds see this spec while the
        # (potentially slow) bridge start runs outside it.
        with self._lock:
            if self._shutting_down:
                raise RuntimeError("supervisor is shutting down")
            live = [w.spec for w in self._workers.values()]
            validate_stream_specs([*live, spec])
            self._workers[key] = worker

        bridge: WorkerBridge | None = None
        try:
            bridge = self._bridge_factory(spec)
            bridge.start()
            thread = threading.Thread(
                target=self._run_worker,
                args=(worker, bridge),
                name=f"bridge-worker-{spec.stream_name}",
                daemon=True,
            )
            with self._lock:
                if self._shutting_down:
                    raise RuntimeError("supervisor is shutting down")
                worker.bridge = bridge
                worker.thread = thread
                # RUNNING before the thread starts so an instant failure in
                # run() cannot be overwritten by this assignment.
                worker.state = WorkerState.RUNNING
                thread.start()
        except BaseException:
            with self._lock:
                if self._workers.get(key) is worker:
                    del self._workers[key]
            if bridge is not None:
                with contextlib.suppress(Exception):
                    bridge.stop(deadline=self._default_deadline())
            raise
        return worker

    def _run_worker(self, worker: _Worker, bridge: WorkerBridge) -> None:
        try:
            bridge.run()
        except BaseException as exc:
            with self._lock:
                worker.error = repr(exc)
                worker.state = (
                    WorkerState.STOPPED if worker.stopping else WorkerState.UNHEALTHY
                )
        else:
            with self._lock:
                worker.state = WorkerState.STOPPED

    def _stop_workers(self, workers: list[_Worker], deadline: float) -> None:
        """Stop and join ``workers`` under ``deadline``; drop those that finish.

        Each ``bridge.stop`` runs on its own daemon thread so a bridge that
        ignores its deadline cannot extend the caller's budget, and so stops
        proceed in parallel against the one shared deadline.
        """
        stoppers: list[tuple[_Worker, threading.Thread, list[BaseException]]] = []
        with self._lock:
            for worker in workers:
                worker.stopping = True
        for worker in workers:
            if worker.bridge is not None:
                worker.bridge.request_shutdown()

        for worker in workers:
            bridge = worker.bridge
            if bridge is None:
                continue
            failures: list[BaseException] = []

            def _stop(
                b: WorkerBridge = bridge, f: list[BaseException] = failures
            ) -> None:
                try:
                    b.stop(deadline=deadline)
                except BaseException as exc:
                    f.append(exc)

            thread = threading.Thread(
                target=_stop,
                name=f"bridge-stop-{worker.spec.stream_name}",
                daemon=True,
            )
            thread.start()
            stoppers.append((worker, thread, failures))

        stuck: list[str] = []
        errors: list[BaseException] = []
        for worker, stopper, failures in stoppers:
            stopper.join(max(0.0, deadline - time.monotonic()))
            if worker.thread is not None:
                worker.thread.join(max(0.0, deadline - time.monotonic()))
            stopper_alive = stopper.is_alive()
            worker_alive = worker.thread is not None and worker.thread.is_alive()
            if stopper_alive or worker_alive:
                stuck.append(worker.spec.stream_name)
                continue
            if failures:
                errors.append(failures[0])
            with self._lock:
                worker.state = WorkerState.STOPPED
                if self._workers.get(stream_key(worker.spec)) is worker:
                    del self._workers[stream_key(worker.spec)]

        if stuck:
            raise TimeoutError(
                f"workers did not stop before the shutdown deadline: {sorted(stuck)}"
            )
        if errors:
            raise errors[0]
