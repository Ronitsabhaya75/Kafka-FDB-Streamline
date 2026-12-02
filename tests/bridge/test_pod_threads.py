"""Renew and watcher thread bodies, ticked from the test thread over the fake fdb."""

import threading

import pytest

from fdb_kafka_bridge.bridge.pod_threads import (
    RenewDriver,
    SpareProducer,
    WatchDriver,
    WatchSnapshot,
    run_fixed_rate,
)
from fdb_kafka_bridge.bridge.tenure import Tenure
from fdb_kafka_bridge.cdc.lease import Leases, LeaseValue, Watcher, encode_owner
from tests.cdc.fake_fdb import FakeClock, LeaseEnv, make_env
from tests.sim_clock import SimClock


@pytest.fixture
def env(monkeypatch: pytest.MonkeyPatch) -> LeaseEnv:
    return make_env(monkeypatch)


def _claim(leases: Leases, name: bytes = b"s") -> Tenure:
    claimed = leases.claim(name)
    assert claimed is not None
    return Tenure(claimed.lease, threading.Event(), claimed.started)


def _events(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        r.getMessage() for r in caplog.records if r.name == "fdb_kafka_bridge.events"
    ]


class Lost:
    def __init__(self) -> None:
        self.reasons: list[str] = []

    def __call__(self, reason: str) -> None:
        self.reasons.append(reason)


def test_renew_advances_last_ok_start_and_bumps_heartbeats(env: LeaseEnv) -> None:
    leases = env.leases()
    renew = RenewDriver(leases, env.clock)
    pod_hb = env.store.subspace.pack(("pod", leases.instance_id, "hb"))
    renew.tick()  # no leases: the pod heartbeat still bumps
    assert env.get(pod_hb) == (1).to_bytes(8, "little")
    tenure, lost = _claim(leases), Lost()
    renew.add(tenure, lost)
    env.clock.advance(0.5)
    renew.tick()
    assert tenure.last_ok_start == env.clock.now
    assert env.get(env.store.subspace.pack((b"s", "hb"))) == (1).to_bytes(8, "little")
    assert lost.reasons == []


@pytest.mark.parametrize(
    ("owner", "reason"),
    [
        (lambda: encode_owner(9, b"x" * 16, "pod-b"), "lease_lost"),
        (lambda: b"bad", "unreadable"),
    ],
)
def test_renew_signals_lost_or_unreadable_and_forgets_the_lease(
    env: LeaseEnv, owner: object, reason: str
) -> None:
    leases = env.leases()
    renew = RenewDriver(leases, env.clock)
    tenure, lost = _claim(leases), Lost()
    renew.add(tenure, lost)
    env.put(env.store.subspace.pack((b"s", "owner")), owner())  # type: ignore[operator]
    renew.tick()
    renew.tick()
    assert lost.reasons == [reason]
    assert renew.leading() == set()


def test_renew_self_drops_an_overdue_lease_before_the_attempt(env: LeaseEnv) -> None:
    leases = env.leases()
    renew = RenewDriver(leases, env.clock)
    tenure, lost = _claim(leases), Lost()
    renew.add(tenure, lost)
    env.clock.advance(0.81)
    renew.tick()
    assert lost.reasons == ["self_drop"]
    assert env.get(env.store.subspace.pack((b"s", "hb"))) is None
    # A later success never revives it: the lease left the renew map.
    renew.tick()
    assert lost.reasons == ["self_drop"]


def test_removed_lease_is_no_longer_renewed(env: LeaseEnv) -> None:
    leases = env.leases()
    renew = RenewDriver(leases, env.clock)
    tenure, lost = _claim(leases), Lost()
    renew.add(tenure, lost)
    renew.remove(tenure.lease)
    renew.tick()
    assert env.get(env.store.subspace.pack((b"s", "hb"))) is None


def test_late_renew_warns_and_stats_summarise_each_minute(
    env: LeaseEnv, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level("INFO")
    renew = RenewDriver(env.leases(), env.clock)
    renew.tick()
    env.clock.advance(0.6)
    renew.tick()
    assert _events(caplog) == []
    env.clock.advance(0.7)
    renew.tick()
    assert _events(caplog) == ["renew_late gap_ms=700"]
    env.clock.advance(60)
    renew.tick()
    assert _events(caplog)[-2:] == [
        "renew_late gap_ms=60000",
        "renew_stats ticks=4 failed=0 max_lateness_ms=60000 interval_ms=61300",
    ]


def test_run_fixed_rate_ticks_start_to_start_and_skips_overruns() -> None:
    clock = SimClock(start=0.0)
    stop = threading.Event()
    starts: list[float] = []

    def tick() -> None:
        starts.append(clock.monotonic())
        if len(starts) == 2:
            clock.sleep(0.45)  # overruns two periods

    thread = threading.Thread(
        target=run_fixed_rate, args=(clock, 0.2, stop, tick), daemon=True
    )
    thread.start()
    clock.settle(1)
    clock.advance(1.0)
    stop.set()
    clock.advance(1.0)
    thread.join(5)
    assert not thread.is_alive()
    assert starts == pytest.approx([0.0, 0.2, 0.8, 1.0])


class Spare:
    def __init__(self, name: str) -> None:
        self.name = name
        self.fatal = False
        self.closed = False
        self.prewarms: list[str] = []
        self.close_timeouts: list[float] = []

    def prewarm(self, topic: str, timeout: float = 10.0) -> None:
        self.prewarms.append(topic)

    def close(self, timeout: float = 10.0) -> None:
        self.close_timeouts.append(timeout)
        self.closed = True


class Builder:
    def __init__(self) -> None:
        self.built: list[Spare] = []
        self.failures: list[Exception] = []

    def __call__(self) -> Spare:
        if self.failures:
            raise self.failures.pop(0)
        spare = Spare(f"p{len(self.built)}")
        self.built.append(spare)
        return spare


def _spare(clock: FakeClock, builder: Builder) -> SpareProducer:
    return SpareProducer(builder, "topic", 2.0, clock)  # type: ignore[arg-type]


def test_spare_is_taken_once_and_replaced_prewarmed() -> None:
    clock, builder = FakeClock(), Builder()
    spare = _spare(clock, builder)
    assert spare.take() is None
    spare.tick()
    first = spare.take()
    assert first is builder.built[0] and first.prewarms == ["topic"]  # type: ignore[union-attr]
    assert spare.take() is None
    spare.tick()
    assert spare.take() is builder.built[1]


def test_spare_discards_a_dead_producer_and_retries_failed_builds(
    caplog: pytest.LogCaptureFixture,
) -> None:
    clock, builder = FakeClock(), Builder()
    spare = _spare(clock, builder)
    spare.tick()
    builder.built[0].fatal = True
    assert spare.take() is None
    assert builder.built[0].close_timeouts == [0]
    builder.failures.append(RuntimeError("broker down"))
    spare.tick()
    assert "broker down" in caplog.text
    spare.tick()
    assert spare.take() is builder.built[1]


def test_spare_reprewarms_every_minute_and_closes_on_shutdown() -> None:
    clock, builder = FakeClock(), Builder()
    spare = _spare(clock, builder)
    spare.tick()
    clock.advance(59)
    spare.tick()
    assert builder.built[0].prewarms == ["topic"]
    clock.advance(1)
    spare.tick()
    assert builder.built[0].prewarms == ["topic", "topic"]
    spare.close()
    assert builder.built[0].close_timeouts == [0]
    assert spare.take() is None


def test_watch_publishes_each_read_and_nothing_claimable_after_a_failure(
    env: LeaseEnv, monkeypatch: pytest.MonkeyPatch
) -> None:
    leases = env.leases()
    published: list[WatchSnapshot] = []
    watch = WatchDriver(Watcher(leases, [b"s"]), env.clock, published.append)
    watch.tick()
    assert published[-1].ok and published[-1].claimable == {b"s": LeaseValue(None, 0)}
    env.put(env.store.subspace.pack((b"s", "owner")), b"bad")
    watch.tick()
    assert published[-1].unreadable == frozenset({b"s"})
    assert published[-1].claimable == {}

    def fail(*_: object) -> None:
        raise env.fdb.FDBError(1031)

    env.db.on_op = lambda op, *_: fail() if op == "get_range" else None
    watch.tick()
    assert published[-1] == WatchSnapshot(ok=False)
