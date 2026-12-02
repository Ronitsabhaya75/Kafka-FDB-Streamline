"""Pod loop decisions, driven tick by tick on the test thread (seam A)."""

import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any

import pytest

from fdb_kafka_bridge.bridge.config import from_dict
from fdb_kafka_bridge.bridge.pod import (
    Cooldown,
    FailingTracker,
    Pod,
    PodHandles,
    UnownedTracker,
    start_thread,
)
from fdb_kafka_bridge.bridge.pod_threads import SpareProducer
from fdb_kafka_bridge.bridge.startup import StreamSpec
from fdb_kafka_bridge.bridge.tenure import Tenure, TenureOutcome
from fdb_kafka_bridge.cdc.lease import (
    Leases,
    LeaseValue,
    OwnerRecord,
    Watcher,
    decode_owner,
    encode_owner,
)
from tests.cdc.fake_fdb import FakeClock, LeaseEnv, make_env
from tests.sim_clock import SimClock

DROP = TenureOutcome("dropped", "lease_lost", failed=True)
FAILED_RELEASE = TenureOutcome("released", "runtime_failure", failed=True)
SHUTDOWN = TenureOutcome("released", "shutdown", failed=False)
BLOCKED = TenureOutcome("blocked", "unreadable_owner", failed=False)


@pytest.fixture(autouse=True)
def env(monkeypatch: pytest.MonkeyPatch) -> LeaseEnv:
    """Fake fdb bindings; also what ``encode_owner`` packs with."""
    return make_env(monkeypatch)


def test_cooldown_doubles_to_the_cap_after_each_failure() -> None:
    cooldown = Cooldown()
    now = 0.0
    waits = []
    for _ in range(6):
        cooldown.record(DROP, tenure_s=1.0, now=now)
        waits.append(cooldown.until - now)
        assert not cooldown.ready(now + waits[-1] - 0.001)
        assert cooldown.ready(now + waits[-1])
        now += 100
    assert waits == [5, 10, 20, 40, 60, 60]


def test_cooldown_resets_only_after_a_tenure_longer_than_a_minute() -> None:
    cooldown = Cooldown()
    for _ in range(3):
        cooldown.record(FAILED_RELEASE, tenure_s=1.0, now=0.0)
    cooldown.record(FAILED_RELEASE, tenure_s=60.0, now=100.0)
    assert cooldown.until == 140.0
    cooldown.record(FAILED_RELEASE, tenure_s=60.001, now=200.0)
    assert cooldown.until == 205.0


@pytest.mark.parametrize("outcome", [SHUTDOWN, BLOCKED, None])
def test_no_cooldown_after_a_block_a_shutdown_or_a_lost_claim(
    outcome: TenureOutcome | None,
) -> None:
    cooldown = Cooldown()
    cooldown.record(outcome, tenure_s=1.0, now=0.0)
    assert cooldown.ready(0.0)


def _events(caplog: pytest.LogCaptureFixture, name: str | None = None) -> list[str]:
    return [
        r.getMessage()
        for r in caplog.records
        if r.name == "fdb_kafka_bridge.events"
        and (name is None or r.getMessage().split()[0] == name)
    ]


def test_three_failures_in_five_minutes_log_stream_failing(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level("INFO")
    failing = FailingTracker(b"s")
    failing.record(0.0)
    failing.record(100.0)
    assert _events(caplog) == []
    failing.record(299.0)
    assert _events(caplog) == ["stream_failing stream=s failures=3 window_ms=300000"]
    failing.record(400.5)  # 0.0 and 100.0 fell out of the window
    assert len(_events(caplog)) == 1


def test_stream_unowned_after_ten_seconds_then_every_ten(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level("INFO")
    unowned = UnownedTracker(b"s")
    released = LeaseValue(encode_owner(3, None, "pod-a"), 7)
    for t in (0.0, 5.0, 10.0):
        unowned.update(released, leading=False, now=t)
    assert _events(caplog) == []
    for t in (10.1, 15.0, 20.0, 20.2):
        unowned.update(released, leading=False, now=t)
    assert _events(caplog) == [
        "stream_unowned stream=s state=released unowned_ms=10100",
        "stream_unowned stream=s state=released unowned_ms=20200",
    ]
    unowned.update(None, leading=False, now=21.0)  # claimed by someone
    unowned.update(LeaseValue(None, 0), leading=False, now=25.0)
    unowned.update(LeaseValue(None, 0), leading=False, now=35.5)
    assert (
        _events(caplog)[-1] == "stream_unowned stream=s state=absent unowned_ms=10500"
    )


def test_stream_unowned_names_a_stale_holder_and_stops_once_leading(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level("INFO")
    unowned = UnownedTracker(b"s")
    stale = LeaseValue(encode_owner(3, b"o" * 16, "pod-a"), 7)
    unowned.update(stale, leading=False, now=0.0)
    unowned.update(stale, leading=True, now=11.0)
    unowned.update(stale, leading=False, now=12.0)
    assert _events(caplog) == []
    unowned.update(stale, leading=False, now=22.5)
    assert _events(caplog) == ["stream_unowned stream=s state=stale unowned_ms=10500"]


# --- Pod loop (seam A: ticks and inline tenure threads on the test thread)


class Done:
    """Handle of a target that already ran inline."""

    def is_alive(self) -> bool:
        return False

    def join(self, timeout: float | None = None) -> None:
        return None


def inline(name: str, target: Callable[[], None]) -> Done:
    target()
    return Done()


class FakeBridge:
    """Records the cross-thread calls; ``run`` plays the scripted ending."""

    def __init__(self, pod: "PodRig", tenure: Tenure, **kwargs: Any) -> None:
        self.rig = pod
        self.tenure = tenure
        self.kwargs = kwargs
        self.lost: list[str] = []
        self.releases: list[tuple[str, float]] = []
        self.release_requested = threading.Event()

    def signal_lost(self, reason: str) -> None:
        self.lost.append(reason)
        self.tenure.lost.set()

    def request_release(self, reason: str, deadline: float) -> None:
        self.releases.append((reason, deadline))
        self.release_requested.set()

    def run(self) -> TenureOutcome:
        ending = self.rig.endings.pop(0)
        if isinstance(ending, BaseException):
            raise ending
        if callable(ending):
            return ending(self)
        if ending.kind == "released":
            assert self.rig.leases.release(self.tenure.lease)
        return ending


@dataclass
class PodRig:
    env: LeaseEnv
    leases: Leases
    pod: Pod
    builder: list[Any]
    bridges: list[FakeBridge] = field(default_factory=list)
    endings: list[Any] = field(default_factory=list)

    @property
    def clock(self) -> FakeClock:
        return self.env.clock

    def tick(self, advance: float = 0.0) -> None:
        """Advance time, then one watch read and one loop step."""
        self.env.clock.advance(advance)
        self.pod.watch.tick()
        self.pod.step()

    def owner(self) -> OwnerRecord | None:
        return decode_owner(self.env.get(self.env.store.subspace.pack((b"s", "owner"))))


def rig(env: LeaseEnv, *, spawn: Any = inline, spare: bool = True) -> PodRig:
    config = from_dict(
        {
            "cdc": {"stream_name": "s", "checkpoint_path": ["c"]},
            "kafka": {"topic": "topic"},
            "pipeline": {"shutdown_timeout_seconds": 5.0},
        }
    )
    leases = env.leases()
    built: list[Any] = []

    def build() -> Any:
        producer = SimpleNamespace(
            name=f"p{len(built)}",
            fatal=False,
            closed=False,
            prewarm=lambda *_: None,
            close=lambda **_: None,
        )
        built.append(producer)
        return producer

    keeper = SpareProducer(build, "topic", 1.0, env.clock)  # type: ignore[arg-type]
    if spare:
        keeper.tick()
    handles = PodHandles(
        client=SimpleNamespace(),  # type: ignore[arg-type]
        store=env.store,
        leases=leases,
        watcher=Watcher(leases, [b"s"]),
        spare=keeper,
        new_producer=build,
    )
    holder: list[PodRig] = []

    def factory(tenure: Tenure, stream: Any, cfg: Any, **kwargs: Any) -> FakeBridge:
        bridge = FakeBridge(holder[0], tenure, stream=stream, **kwargs)
        holder[0].bridges.append(bridge)
        return bridge

    pod = Pod(config, handles, clock=env.clock, spawn=spawn, bridge_factory=factory)
    holder.append(PodRig(env, leases, pod, built))
    return holder[0]


def test_claimable_stream_is_claimed_with_the_spare_and_released(
    env: LeaseEnv, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level("INFO")
    r = rig(env)
    r.endings += [SHUTDOWN, SHUTDOWN]
    r.tick()
    (bridge,) = r.bridges
    assert bridge.kwargs["producer"] is r.builder[0]
    assert bridge.kwargs["producer_factory"] is r.pod.handles.new_producer
    assert bridge.kwargs["stream"] == StreamSpec(b"s", "topic", None)
    assert bridge.tenure.lease.epoch == 1
    assert [e.split()[0] for e in _events(caplog)] == ["claim_start", "claim_commit"]
    record = r.owner()
    assert record is not None and record.owner_id is None  # released
    r.tick()  # reaps; this read may predate the release, so it claims nothing
    assert len(r.bridges) == 1
    r.tick()  # released → claimable again, no cooldown
    assert len(r.bridges) == 2


def test_without_a_ready_spare_the_tenure_builds_its_own_producer(
    env: LeaseEnv,
) -> None:
    r = rig(env, spare=False)
    r.endings.append(SHUTDOWN)
    r.tick()
    assert r.bridges[0].kwargs["producer"] is None


def test_drop_starts_the_cooldown_and_counts_toward_failing(env: LeaseEnv) -> None:
    r = rig(env)
    r.endings += [DROP, SHUTDOWN]
    r.tick()  # claims, then the tenure drops: the record stays held, then goes stale
    r.tick(0.1)  # reap
    r.tick(1.1)  # stale for STALE_S, but inside the 5 s cooldown
    assert len(r.bridges) == 1
    r.tick(3.7)
    assert len(r.bridges) == 1
    r.tick(0.3)  # 5.2 s after the reap
    assert len(r.bridges) == 2
    assert r.bridges[1].tenure.lease.epoch == 2


def test_lost_claim_race_ends_with_no_bridge(
    env: LeaseEnv,
) -> None:
    r = rig(env)
    other = env.leases("pod-b")
    r.pod.watch.tick()
    env.race(lambda: other.claim(b"s"))
    r.pod.step()
    assert r.bridges == []
    record = r.owner()
    assert record is not None and record.pod_name == "pod-b"


def test_tenure_anchors_self_drop_at_the_claim_attempt_start(
    env: LeaseEnv, monkeypatch: pytest.MonkeyPatch
) -> None:
    r = rig(env)
    r.endings.append(DROP)
    claims: list[Any] = []
    real_claim = r.leases.claim

    def slow_claim(*args: Any) -> Any:
        claimed = real_claim(*args)
        r.clock.advance(1.0)  # commit lands well after the attempt started
        claims.append(claimed)
        return claimed

    monkeypatch.setattr(r.leases, "claim", slow_claim)
    r.tick()
    assert r.bridges[0].tenure.last_ok_start == claims[0].started


def test_escaping_exception_is_a_runtime_failure_release(
    env: LeaseEnv, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level("INFO")
    r = rig(env)
    r.endings.append(KeyboardInterrupt("boom"))
    r.tick()
    record = r.owner()
    assert record is not None and record.owner_id is None
    assert _events(caplog, "stream_released")[0].startswith(
        "stream_released stream=s reason=runtime_failure epoch=1"
    )
    r.tick(0.1)
    assert len(r.bridges) == 1  # cooling down
    r.tick(5.1)
    assert len(r.bridges) == 2


def test_escaping_exception_stops_handles_and_reports_whole_tenure(
    env: LeaseEnv, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level("INFO")
    r = rig(env)

    def late_failure(bridge: FakeBridge) -> TenureOutcome:
        r.clock.advance(3.0)
        bridge.tenure.last_ok_start = r.clock.monotonic()  # renewed just now
        raise KeyboardInterrupt("boom")

    r.endings.append(late_failure)
    r.tick()
    assert r.bridges[0].lost == ["runtime_failure"]
    (event,) = _events(caplog, "stream_released")
    assert "reason=runtime_failure" in event and "tenure_ms=3000" in event


def test_escaping_exception_after_a_lost_lease_drops_without_release(
    env: LeaseEnv, caplog: pytest.LogCaptureFixture
) -> None:
    r = rig(env)

    def lose(bridge: FakeBridge) -> TenureOutcome:
        bridge.signal_lost("lease_lost")
        raise RuntimeError("after loss")

    r.endings.append(lose)
    r.tick()
    record = r.owner()
    assert record is not None and record.owner_id is not None  # never released
    assert _events(caplog, "stream_dropped") == [
        "stream_dropped stream=s reason=lease_lost epoch=1"
    ]


def test_renew_signals_the_running_tenure(env: LeaseEnv) -> None:
    r = rig(env)

    def lose_lease(bridge: FakeBridge) -> TenureOutcome:
        env.put(
            env.store.subspace.pack((b"s", "owner")),
            encode_owner(5, b"x" * 16, "pod-b"),
        )
        r.pod.renew.tick()
        return DROP

    r.endings.append(lose_lease)
    r.tick()
    assert r.bridges[0].lost == ["lease_lost"]
    assert r.pod.renew.leading() == set()


def test_unreadable_owner_is_logged_blocked_every_ten_seconds_never_claimed(
    env: LeaseEnv, caplog: pytest.LogCaptureFixture
) -> None:
    r = rig(env)
    env.put(env.store.subspace.pack((b"s", "owner")), b"bad")
    r.tick()
    r.tick(5)
    r.tick(5)
    assert r.bridges == []
    assert _events(caplog, "stream_blocked") == [
        "stream_blocked stream=s reason=unreadable_owner epoch=none",
        "stream_blocked stream=s reason=unreadable_owner epoch=none",
    ]


def test_tenure_that_ended_blocked_is_not_logged_again_at_once(
    env: LeaseEnv, caplog: pytest.LogCaptureFixture
) -> None:
    r = rig(env)

    def corrupt(bridge: FakeBridge) -> TenureOutcome:
        env.put(env.store.subspace.pack((b"s", "owner")), b"bad")
        return BLOCKED  # the Bridge logged stream_blocked itself

    r.endings.append(corrupt)
    r.tick()
    r.tick(0.1)
    assert _events(caplog, "stream_blocked") == []
    r.tick(10)
    assert len(_events(caplog, "stream_blocked")) == 1


def test_tenure_claimed_as_a_pod_thread_dies_stops_before_running(
    env: LeaseEnv,
) -> None:
    r = rig(env)
    claim = r.leases.claim

    def claim_while_dying(*args: Any) -> Any:
        r.pod.fail()
        return claim(*args)

    env.monkeypatch.setattr(r.leases, "claim", claim_while_dying)
    r.endings.append(DROP)
    r.tick()
    assert r.bridges[0].lost == ["pod_thread_died"]


def test_stopping_pod_claims_nothing(env: LeaseEnv) -> None:
    r = rig(env)
    r.pod.request_stop()
    r.tick()
    assert r.bridges == []


def test_stale_pods_are_collected_once_a_minute(env: LeaseEnv) -> None:
    r = rig(env)
    gone = env.store.subspace.pack(("pod", b"g" * 16, "hb"))
    env.put(gone, (1).to_bytes(8, "little"))
    r.pod.request_stop()  # keep the loop from claiming; GC still runs
    r.tick()
    r.tick(60)  # due, but not stale until STALE_S + 300 s
    assert env.get(gone) is not None
    r.tick(250)
    assert env.get(gone) is None


# --- Threaded shell (seam B: real threads on a SimClock)


class Shell:
    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.clock = SimClock()
        self.env = make_env(monkeypatch, clock=self.clock)
        self.rig = rig(self.env, spawn=start_thread)
        self.result: list[int] = []
        self.thread = threading.Thread(
            target=lambda: self.result.append(self.rig.pod.run()), daemon=True
        )

    def start(self) -> None:
        self.thread.start()
        self.clock.settle(4)  # loop, renew, watcher, spare keeper

    def until(self, cond: Callable[[], bool], limit: float = 30.0) -> None:
        elapsed = 0.0
        while not cond():
            assert elapsed < limit, "condition never held"
            self.clock.advance(0.05)
            # A thread spawned during the advance is not awaited; let it park.
            time.sleep(0.001)
            elapsed += 0.05

    def exit_code(self) -> int:
        self.until(lambda: not self.thread.is_alive())
        self.thread.join(5)
        return self.result[0]

    def pod_keys(self) -> list[bytes | None]:
        sub = self.env.store.subspace
        instance = self.rig.leases.instance_id
        return [self.env.get(sub.pack(("pod", instance, k))) for k in ("hb", "name")]


def _until_released(bridge: FakeBridge) -> TenureOutcome:
    while not bridge.releases:
        bridge.rig.clock.wait(bridge.release_requested, 1.0)
    assert bridge.rig.leases.release(bridge.tenure.lease)
    return SHUTDOWN


def test_sigterm_releases_then_stops_renewing_then_clears_the_pod(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level("INFO")
    shell = Shell(monkeypatch)
    shell.rig.endings.append(_until_released)
    shell.start()
    shell.until(lambda: bool(shell.rig.bridges))
    shell.until(lambda: shell.pod_keys()[0] is not None)  # renewing
    shell.rig.pod.request_stop()
    assert shell.exit_code() == 0
    record = shell.rig.owner()
    assert record is not None and record.owner_id is None
    # Renew stopped before clear_pod, so no tick recreated the heartbeat.
    assert shell.pod_keys() == [None, None]
    (bridge,) = shell.rig.bridges
    assert bridge.releases == [("shutdown", bridge.releases[0][1])]
    assert _events(caplog)[-1] == "pod_exit code=0 reason=shutdown"


def test_release_overrunning_the_budget_drops_and_still_exits_zero(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    shell = Shell(monkeypatch)

    def stuck(bridge: FakeBridge) -> TenureOutcome:
        bridge.rig.clock.wait(bridge.tenure.lost, 1000.0)
        return DROP

    shell.rig.endings.append(stuck)
    shell.start()
    shell.until(lambda: bool(shell.rig.bridges))
    stop_at = shell.clock.monotonic()
    shell.rig.pod.request_stop()
    assert shell.exit_code() == 0
    assert shell.clock.monotonic() - stop_at == pytest.approx(5.0, abs=0.2)
    (bridge,) = shell.rig.bridges
    assert bridge.lost == ["budget_overrun"]
    record = shell.rig.owner()
    assert record is not None and record.owner_id is not None  # never released
    assert "stream_dropped stream=s reason=budget_overrun epoch=1" in _events(caplog)


@pytest.mark.parametrize("thread", ["renew", "watcher", "pod"])
def test_pod_thread_death_exits_one_without_release(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, thread: str
) -> None:
    shell = Shell(monkeypatch)

    def stuck(bridge: FakeBridge) -> TenureOutcome:
        bridge.rig.clock.wait(bridge.tenure.lost, 1000.0)
        return DROP

    shell.rig.endings.append(stuck)
    pod = shell.rig.pod
    shell.start()
    shell.until(lambda: bool(shell.rig.bridges))
    target, method = {
        "renew": (shell.rig.leases, "renew"),
        "watcher": (pod.handles.watcher, "poll"),
        "pod": (pod, "step"),
    }[thread]

    def die(*_: object) -> None:
        raise RuntimeError("thread bug")

    monkeypatch.setattr(target, method, die)
    assert shell.exit_code() == 1
    (bridge,) = shell.rig.bridges
    assert bridge.lost == ["pod_thread_died"]
    record = shell.rig.owner()
    assert record is not None and record.owner_id is not None
    died = _events(caplog, "pod_thread_died")
    assert died == [f'pod_thread_died thread={thread} error="RuntimeError: thread bug"']
    assert _events(caplog)[-1] == "pod_exit code=1 reason=thread_died"
