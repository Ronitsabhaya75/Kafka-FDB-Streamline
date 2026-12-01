"""Tests for StreamSupervisor lifecycle, health and bounded shutdown."""

from __future__ import annotations

import threading
import time
from collections.abc import Callable, Iterator

import pytest

from fdb_kafka_bridge.bridge.resolver import StaticConfigResolver
from fdb_kafka_bridge.bridge.stream_spec import StreamSpec
from fdb_kafka_bridge.bridge.supervisor import (
    StreamSupervisor,
    WorkerState,
)


class _Gate:
    """Lets a test hold a call in flight and observe that it has arrived."""

    def __init__(self) -> None:
        self.entered = threading.Event()
        self.release = threading.Event()

    def pass_through(self) -> None:
        self.entered.set()
        self.release.wait(10)


class _FakeBridge:
    """Event-driven stand-in for ``Bridge`` with controllable failure modes."""

    def __init__(
        self,
        spec: StreamSpec,
        *,
        fail_start: bool = False,
        hang_stop: threading.Event | None = None,
        start_gate: _Gate | None = None,
        fail_request_shutdown: bool = False,
        stop_error: BaseException | None = None,
    ) -> None:
        self.spec = spec
        self.fail_start = fail_start
        self.hang_stop = hang_stop
        self.start_gate = start_gate
        self.fail_request_shutdown = fail_request_shutdown
        self.stop_error = stop_error
        self.start_called = False
        self.started = False
        self.stopped = False
        self.request_shutdown_calls = 0
        self.stop_deadlines: list[float | None] = []
        self._shutdown = threading.Event()
        self._wake = threading.Event()
        self._crash: BaseException | None = None

    def start(self) -> None:
        self.start_called = True
        if self.start_gate is not None:
            self.start_gate.pass_through()
        if self.fail_start:
            raise RuntimeError(f"start failed for {self.spec.stream_name}")
        self.started = True

    def run(self) -> None:
        while not self._shutdown.is_set():
            self._wake.wait(0.01)
            if self._crash is not None:
                raise self._crash

    def crash(self, exc: BaseException) -> None:
        self._crash = exc
        self._wake.set()

    def request_shutdown(self) -> None:
        self.request_shutdown_calls += 1
        self._shutdown.set()
        if self.fail_request_shutdown:
            raise RuntimeError("request_shutdown failed")

    def stop(self, *, deadline: float | None = None) -> None:
        self.stop_deadlines.append(deadline)
        self.request_shutdown()
        if self.hang_stop is not None:
            self.hang_stop.wait(30)
        if self.stop_error is not None:
            raise self.stop_error
        self.stopped = True


class _Factory:
    """Records the bridges it builds; optionally fails for chosen streams."""

    def __init__(self) -> None:
        self.bridges: dict[str, _FakeBridge] = {}
        self.fail_factory_for: set[str] = set()
        self.fail_start_for: set[str] = set()
        self.hang_stop = threading.Event()
        self.hang_for: set[str] = set()
        self.factory_gates: dict[str, _Gate] = {}
        self.start_gates: dict[str, _Gate] = {}
        self.fail_request_shutdown_for: set[str] = set()
        self.stop_error_for: dict[str, BaseException] = {}

    def __call__(self, spec: StreamSpec) -> _FakeBridge:
        if spec.stream_name in self.factory_gates:
            self.factory_gates[spec.stream_name].pass_through()
        if spec.stream_name in self.fail_factory_for:
            raise RuntimeError(f"factory failed for {spec.stream_name}")
        bridge = _FakeBridge(
            spec,
            fail_start=spec.stream_name in self.fail_start_for,
            hang_stop=self.hang_stop if spec.stream_name in self.hang_for else None,
            start_gate=self.start_gates.get(spec.stream_name),
            fail_request_shutdown=spec.stream_name in self.fail_request_shutdown_for,
            stop_error=self.stop_error_for.get(spec.stream_name),
        )
        self.bridges[spec.stream_name] = bridge
        return bridge


def _spec(name: str, begin: bytes, end: bytes) -> StreamSpec:
    return StreamSpec(
        source_id="src",
        stream_name=name,
        begin_key=begin,
        end_key=end,
        topic=f"t-{name}",
        cursor_file=f"/tmp/{name}.json",
    )


A = _spec("a", b"a", b"m")
B = _spec("b", b"m", b"z")


def _wait_until(predicate: Callable[[], bool], timeout: float = 2.0) -> None:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if predicate():
            return
        time.sleep(0.005)
    raise AssertionError("condition not met in time")


@pytest.fixture
def factory() -> Iterator[_Factory]:
    f = _Factory()
    yield f
    f.hang_stop.set()
    for gate in (*f.factory_gates.values(), *f.start_gates.values()):
        gate.release.set()


def _supervisor(
    factory: _Factory, *specs: StreamSpec, timeout: float = 2.0
) -> StreamSupervisor:
    return StreamSupervisor(
        StaticConfigResolver(specs),
        bridge_factory=factory,
        shutdown_timeout_seconds=timeout,
    )


def test_start_runs_two_workers_ready(factory: _Factory) -> None:
    sup = _supervisor(factory, A, B)
    sup.start()
    try:
        health = sup.health()
        assert health.running_count == 2
        assert health.unhealthy_count == 0
        assert health.ready is True
        assert {(w.source_id, w.stream_name) for w in health.workers} == {
            ("src", "a"),
            ("src", "b"),
        }
        assert all(w.state is WorkerState.RUNNING for w in health.workers)
        assert all(w.error is None for w in health.workers)
        names = {t.name for t in threading.enumerate()}
        assert {"bridge-worker-a", "bridge-worker-b"} <= names
    finally:
        sup.stop()


def test_empty_supervisor_is_not_ready(factory: _Factory) -> None:
    sup = _supervisor(factory)
    sup.start()
    assert sup.health().ready is False
    sup.stop()


def test_duplicate_add_worker_rejected(factory: _Factory) -> None:
    sup = _supervisor(factory, A)
    sup.start()
    try:
        with pytest.raises(ValueError, match="duplicate"):
            sup.add_worker(A)
        assert sup.health().running_count == 1
    finally:
        sup.stop()


def test_overlapping_add_worker_rejected(factory: _Factory) -> None:
    sup = _supervisor(factory, A)
    sup.start()
    try:
        with pytest.raises(ValueError, match="overlapping"):
            sup.add_worker(_spec("c", b"k", b"p"))
        assert sup.health().running_count == 1
        assert "c" not in factory.bridges
    finally:
        sup.stop()


def test_factory_failure_on_second_worker_rolls_back_first(
    factory: _Factory,
) -> None:
    factory.fail_factory_for = {"b"}
    sup = _supervisor(factory, A, B)
    with pytest.raises(RuntimeError, match="factory failed for b"):
        sup.start()
    first = factory.bridges["a"]
    assert first.stopped is True
    assert sup.health().workers == ()
    _wait_until(
        lambda: "bridge-worker-a" not in {t.name for t in threading.enumerate()}
    )


def test_bridge_start_failure_rolls_back_first(factory: _Factory) -> None:
    factory.fail_start_for = {"b"}
    sup = _supervisor(factory, A, B)
    with pytest.raises(RuntimeError, match="start failed for b"):
        sup.start()
    assert factory.bridges["a"].stopped is True
    assert sup.health().workers == ()


def test_run_failure_isolated_to_one_worker(factory: _Factory) -> None:
    sup = _supervisor(factory, A, B)
    sup.start()
    try:
        factory.bridges["a"].crash(RuntimeError("boom"))
        _wait_until(lambda: sup.health().unhealthy_count == 1)
        health = sup.health()
        by_name = {w.stream_name: w for w in health.workers}
        assert by_name["a"].state is WorkerState.UNHEALTHY
        assert by_name["a"].error is not None and "boom" in by_name["a"].error
        assert by_name["b"].state is WorkerState.RUNNING
        assert by_name["b"].error is None
        assert health.running_count == 1
        assert health.ready is False
        assert factory.bridges["b"].stopped is False
        # A's fault must not drive B's shutdown, stop or ack paths.
        assert factory.bridges["b"].request_shutdown_calls == 0
        assert factory.bridges["b"].stop_deadlines == []
    finally:
        sup.stop()


def test_clean_run_return_marks_stopped(factory: _Factory) -> None:
    sup = _supervisor(factory, A, B)
    sup.start()
    try:
        factory.bridges["a"].request_shutdown()
        _wait_until(
            lambda: any(
                w.state is WorkerState.STOPPED and w.stream_name == "a"
                for w in sup.health().workers
            )
        )
        assert sup.health().ready is False
    finally:
        sup.stop()


def test_stop_joins_within_deadline(factory: _Factory) -> None:
    sup = _supervisor(factory, A, B)
    sup.start()
    deadline = time.monotonic() + 1.0
    sup.stop(deadline=deadline)
    for bridge in factory.bridges.values():
        assert bridge.stopped is True
        # One shared deadline, not per-worker budgets.
        assert bridge.stop_deadlines == [deadline]
    assert sup.health().workers == ()
    names = {t.name for t in threading.enumerate()}
    assert "bridge-worker-a" not in names
    assert "bridge-worker-b" not in names


def test_stop_is_idempotent(factory: _Factory) -> None:
    sup = _supervisor(factory, A)
    sup.start()
    sup.stop()
    sup.stop()


def test_hanging_stop_raises_timeout(factory: _Factory) -> None:
    factory.hang_for = {"b"}
    sup = _supervisor(factory, A, B)
    sup.start()
    began = time.monotonic()
    with pytest.raises(TimeoutError, match="b"):
        sup.stop(deadline=time.monotonic() + 0.2)
    assert time.monotonic() - began < 1.5
    factory.hang_stop.set()
    sup.stop()


def test_default_stop_deadline_uses_shutdown_timeout(factory: _Factory) -> None:
    factory.hang_for = {"a"}
    sup = _supervisor(factory, A, timeout=0.2)
    sup.start()
    began = time.monotonic()
    with pytest.raises(TimeoutError):
        sup.stop()
    assert time.monotonic() - began < 1.5


def test_remove_worker_drops_handle(factory: _Factory) -> None:
    sup = _supervisor(factory, A, B)
    sup.start()
    try:
        sup.remove_worker(("src", "a"))
        assert factory.bridges["a"].stopped is True
        health = sup.health()
        assert [w.stream_name for w in health.workers] == ["b"]
        assert health.ready is True
        sup.add_worker(A)
        assert sup.health().running_count == 2
    finally:
        sup.stop()


def test_remove_unknown_worker_raises(factory: _Factory) -> None:
    sup = _supervisor(factory, A)
    sup.start()
    try:
        with pytest.raises(KeyError):
            sup.remove_worker(("src", "nope"))
    finally:
        sup.stop()


def test_add_worker_after_start_registers(factory: _Factory) -> None:
    sup = _supervisor(factory, A)
    sup.start()
    try:
        sup.add_worker(B)
        assert sup.health().running_count == 2
    finally:
        sup.stop()


def test_add_worker_failure_leaves_no_registration(factory: _Factory) -> None:
    factory.fail_start_for = {"b"}
    sup = _supervisor(factory, A)
    sup.start()
    try:
        with pytest.raises(RuntimeError, match="start failed for b"):
            sup.add_worker(B)
        assert [w.stream_name for w in sup.health().workers] == ["a"]
        assert sup.health().ready is True
    finally:
        sup.stop()


def test_add_worker_after_request_shutdown_rejected(factory: _Factory) -> None:
    sup = _supervisor(factory, A)
    sup.start()
    try:
        sup.request_shutdown()
        with pytest.raises(RuntimeError, match="shutting down"):
            sup.add_worker(B)
        assert "b" not in factory.bridges
    finally:
        sup.stop()


def test_add_worker_after_stop_rejected(factory: _Factory) -> None:
    sup = _supervisor(factory, A)
    sup.start()
    sup.stop()
    with pytest.raises(RuntimeError, match="shutting down"):
        sup.add_worker(B)


def test_request_shutdown_signals_every_bridge(factory: _Factory) -> None:
    sup = _supervisor(factory, A, B)
    sup.start()
    try:
        sup.request_shutdown()
        _wait_until(
            lambda: all(w.state is WorkerState.STOPPED for w in sup.health().workers)
        )
    finally:
        sup.stop()


def test_start_rejects_invalid_resolution(factory: _Factory) -> None:
    overlap = _spec("c", b"k", b"p")
    sup = StreamSupervisor(
        _UnvalidatedResolver((A, overlap)),
        bridge_factory=factory,
    )
    with pytest.raises(ValueError, match="overlapping"):
        sup.start()
    assert factory.bridges == {}


class _UnvalidatedResolver:
    def __init__(self, specs: tuple[StreamSpec, ...]) -> None:
        self._specs = specs

    def resolve(self) -> tuple[StreamSpec, ...]:
        return self._specs


def _in_thread(fn: Callable[[], None]) -> tuple[threading.Thread, list[BaseException]]:
    errors: list[BaseException] = []

    def run() -> None:
        try:
            fn()
        except BaseException as exc:
            errors.append(exc)

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    return thread, errors


def test_stop_waits_for_start_in_flight_and_tears_down_under_shared_deadline(
    factory: _Factory,
) -> None:
    gate = _Gate()
    factory.start_gates["b"] = gate
    sup = _supervisor(factory, A)
    sup.start()
    adder, add_errors = _in_thread(lambda: sup.add_worker(B))
    assert gate.entered.wait(2)

    deadline = time.monotonic() + 5.0
    stopper, stop_errors = _in_thread(lambda: sup.stop(deadline=deadline))
    time.sleep(0.1)
    # stop() must not report completion while a start still holds a bridge.
    assert stopper.is_alive()

    gate.release.set()
    stopper.join(3)
    adder.join(3)
    assert not stopper.is_alive()
    assert stop_errors == []
    assert len(add_errors) == 1
    assert isinstance(add_errors[0], RuntimeError)
    assert "shutting down" in str(add_errors[0])
    late = factory.bridges["b"]
    assert late.stopped is True
    assert late.stop_deadlines == [deadline]
    assert sup.health().workers == ()


def test_in_flight_start_never_starts_bridge_after_shutdown(
    factory: _Factory,
) -> None:
    gate = _Gate()
    factory.factory_gates["b"] = gate
    sup = _supervisor(factory, A)
    sup.start()
    adder, add_errors = _in_thread(lambda: sup.add_worker(B))
    assert gate.entered.wait(2)
    sup.request_shutdown()
    gate.release.set()
    adder.join(3)
    assert len(add_errors) == 1
    assert factory.bridges["b"].start_called is False
    sup.stop()
    assert sup.health().workers == ()


def test_stop_times_out_when_in_flight_start_never_resolves(
    factory: _Factory,
) -> None:
    gate = _Gate()
    factory.start_gates["b"] = gate
    sup = _supervisor(factory, A)
    sup.start()
    _in_thread(lambda: sup.add_worker(B))
    assert gate.entered.wait(2)
    began = time.monotonic()
    with pytest.raises(TimeoutError, match="b"):
        sup.stop(deadline=time.monotonic() + 0.2)
    assert time.monotonic() - began < 1.5
    gate.release.set()


def test_remove_worker_cancels_in_flight_start(factory: _Factory) -> None:
    gate = _Gate()
    factory.start_gates["b"] = gate
    sup = _supervisor(factory, A)
    sup.start()
    try:
        adder, add_errors = _in_thread(lambda: sup.add_worker(B))
        assert gate.entered.wait(2)
        remover, remove_errors = _in_thread(lambda: sup.remove_worker(("src", "b")))
        time.sleep(0.1)
        assert remover.is_alive()

        gate.release.set()
        remover.join(3)
        adder.join(3)
        assert not remover.is_alive()
        assert remove_errors == []
        assert len(add_errors) == 1
        assert isinstance(add_errors[0], RuntimeError)
        assert "cancelled" in str(add_errors[0])
        assert factory.bridges["b"].stopped is True
        assert [w.stream_name for w in sup.health().workers] == ["a"]
        assert "bridge-worker-b" not in {t.name for t in threading.enumerate()}
        # The key is free again once the cancelled start has rolled back.
        factory.start_gates.clear()
        sup.add_worker(B)
        assert sup.health().running_count == 2
    finally:
        sup.stop()


def test_remove_worker_times_out_if_in_flight_start_does_not_abort(
    factory: _Factory,
) -> None:
    gate = _Gate()
    factory.start_gates["b"] = gate
    sup = _supervisor(factory, A, timeout=0.2)
    sup.start()
    _in_thread(lambda: sup.add_worker(B))
    assert gate.entered.wait(2)
    began = time.monotonic()
    with pytest.raises(TimeoutError, match="b"):
        sup.remove_worker(("src", "b"))
    assert time.monotonic() - began < 1.5
    gate.release.set()


def test_request_shutdown_continues_past_failing_bridge(factory: _Factory) -> None:
    factory.fail_request_shutdown_for = {"a"}
    sup = _supervisor(factory, A, B)
    sup.start()
    try:
        sup.request_shutdown()
        assert factory.bridges["a"].request_shutdown_calls == 1
        assert factory.bridges["b"].request_shutdown_calls == 1
    finally:
        factory.bridges["a"].fail_request_shutdown = False
        sup.stop()


def test_timed_out_teardown_stays_registered_and_blocks_readd(
    factory: _Factory,
) -> None:
    factory.stop_error_for = {"a": TimeoutError("teardown exceeded budget")}
    sup = _supervisor(factory, A, B)
    before = set(threading.enumerate())
    sup.start()
    try:
        run_threads = [
            t
            for t in set(threading.enumerate()) - before
            if t.name == "bridge-worker-a"
        ]
        assert len(run_threads) == 1
        with pytest.raises(TimeoutError):
            sup.remove_worker(("src", "a"))
        bridge = factory.bridges["a"]
        # run() has exited, so only the bridge teardown outcome marks it stuck.
        _wait_until(lambda: not any(t.is_alive() for t in run_threads))
        by_name = {w.stream_name: w for w in sup.health().workers}
        assert by_name["a"].state is WorkerState.UNHEALTHY
        assert by_name["b"].state is WorkerState.RUNNING
        assert sup.health().ready is False

        with pytest.raises(ValueError, match="duplicate"):
            sup.add_worker(A)
        assert factory.bridges["a"] is bridge

        # Once teardown can finish, a retry removes the handle and frees the key.
        bridge.stop_error = None
        factory.stop_error_for.clear()
        sup.remove_worker(("src", "a"))
        assert [w.stream_name for w in sup.health().workers] == ["b"]
        sup.add_worker(A)
        assert sup.health().running_count == 2
    finally:
        sup.stop()


def test_stop_surfaces_timed_out_teardown_and_keeps_worker(
    factory: _Factory,
) -> None:
    factory.stop_error_for = {"a": TimeoutError("teardown exceeded budget")}
    sup = _supervisor(factory, A, B)
    sup.start()
    with pytest.raises(TimeoutError, match="a"):
        sup.stop()
    assert [w.stream_name for w in sup.health().workers] == ["a"]
    assert sup.health().workers[0].state is WorkerState.UNHEALTHY
    assert factory.bridges["b"].stopped is True
    factory.bridges["a"].stop_error = None
    sup.stop()
    assert sup.health().workers == ()


def test_non_timeout_stop_failure_still_drops_worker(factory: _Factory) -> None:
    factory.stop_error_for = {"a": RuntimeError("close failed")}
    sup = _supervisor(factory, A, B)
    sup.start()
    with pytest.raises(RuntimeError, match="close failed"):
        sup.remove_worker(("src", "a"))
    assert [w.stream_name for w in sup.health().workers] == ["b"]
    sup.stop()
