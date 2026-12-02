"""The ``Pod``: one bridge process and its main-thread loop.

The loop reads this pod's own watcher and decides locally whether to claim; FDB is
the only lease authority and pods never talk to each other.
"""

import logging
import threading
import time
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field
from functools import partial
from typing import Protocol, TypeVar

from fdb_kafka_bridge.bridge.config import BridgeConfig
from fdb_kafka_bridge.bridge.events import log_event
from fdb_kafka_bridge.bridge.pipeline import Bridge
from fdb_kafka_bridge.bridge.pod_threads import (
    RenewDriver,
    SpareProducer,
    WatchDriver,
    WatchSnapshot,
    run_fixed_rate,
)
from fdb_kafka_bridge.bridge.startup import StreamSpec, prepare_pod, register_streams
from fdb_kafka_bridge.bridge.tenure import Tenure, TenureOutcome, release_or_classify
from fdb_kafka_bridge.cdc.checkpoint import (
    CheckpointOverlapError,
    CheckpointStore,
    SinkIdentity,
)
from fdb_kafka_bridge.cdc.client import FDBClient
from fdb_kafka_bridge.cdc.errors import CDCError
from fdb_kafka_bridge.cdc.lease import (
    BLOCKED_RECHECK_S,
    POD_GC_PERIOD_S,
    RECLAIM_COOLDOWN_MAX_S,
    RECLAIM_COOLDOWN_RESET_S,
    RECLAIM_COOLDOWN_S,
    RENEW_PERIOD_S,
    SELF_DROP_S,
    WATCH_PERIOD_S,
    Clock,
    Lease,
    Leases,
    LeaseValue,
    Watcher,
    decode_owner,
)
from fdb_kafka_bridge.kafka.producer import MutationProducer

logger = logging.getLogger(__name__)

_T = TypeVar("_T")

FAILING_WINDOW_S = 300.0
FAILING_THRESHOLD = 3
UNOWNED_LOG_S = 10.0
# Real seconds: a renew attempt runs to at most SELF_DROP_S before it returns.
THREAD_JOIN_S = 2.0


class Cooldown:
    """Re-claim cooldown for one stream after failed tenures.

    Attributes:
        until: Monotonic time before which the stream is not claimed.
    """

    def __init__(self) -> None:
        """Start ready, with the first wait at ``RECLAIM_COOLDOWN_S``."""
        self.until = float("-inf")
        self._wait = RECLAIM_COOLDOWN_S

    def record(
        self, outcome: TenureOutcome | None, *, tenure_s: float, now: float
    ) -> None:
        """Account for a finished tenure.

        Args:
            outcome: How it ended, or None if the claim did not commit.
            tenure_s: Time from claim commit to end.
            now: Current monotonic time.
        """
        if outcome is None or not outcome.failed:
            return
        if tenure_s > RECLAIM_COOLDOWN_RESET_S:
            self._wait = RECLAIM_COOLDOWN_S
        self.until = now + self._wait
        self._wait = min(2 * self._wait, RECLAIM_COOLDOWN_MAX_S)

    def ready(self, now: float) -> bool:
        """Return whether the stream may be claimed at ``now``."""
        return now >= self.until


class FailingTracker:
    """Logs ``stream_failing`` once a stream fails three tenures within 5 minutes."""

    def __init__(self, stream: bytes) -> None:
        """Track failures of ``stream``."""
        self._stream = stream
        self._failures: deque[float] = deque()

    def record(self, now: float) -> None:
        """Count one failed tenure ending at ``now``."""
        self._failures.append(now)
        while now - self._failures[0] > FAILING_WINDOW_S:
            self._failures.popleft()
        if len(self._failures) >= FAILING_THRESHOLD:
            log_event(
                "stream_failing",
                level=logging.ERROR,
                stream=self._stream,
                failures=len(self._failures),
                window_ms=int(FAILING_WINDOW_S * 1000),
            )


class UnownedTracker:
    """Logs ``stream_unowned`` while a stream stays claimable and not led here.

    Includes time in this pod's own cooldown: with one pod, that is the signal.
    """

    def __init__(self, stream: bytes) -> None:
        """Track how long ``stream`` has been unowned."""
        self._stream = stream
        self._since: float | None = None
        self._next_log = 0.0

    def update(
        self, claimable: LeaseValue | None, *, leading: bool, now: float
    ) -> None:
        """Observe the latest watch result.

        Args:
            claimable: The stream's claimable value, or None if it is not claimable.
            leading: Whether this pod runs a tenure for the stream.
            now: Current monotonic time.
        """
        if claimable is None or leading:
            self._since = None
            return
        if self._since is None:
            self._since = now
            self._next_log = now + UNOWNED_LOG_S
        elapsed = now - self._since
        if elapsed > UNOWNED_LOG_S and now >= self._next_log:
            self._next_log = now + UNOWNED_LOG_S
            log_event(
                "stream_unowned",
                level=logging.WARNING,
                stream=self._stream,
                state=_unowned_state(claimable),
                unowned_ms=round(elapsed * 1000),
            )


def _unowned_state(value: LeaseValue) -> str:
    if value.owner is None:
        return "absent"
    record = decode_owner(value.owner)
    return "released" if record is None or record.owner_id is None else "stale"


class PodStartRefusedError(Exception):
    """Pod start refused; the process exits 3 and needs operator action.

    Attributes:
        reason: ``fdb_open`` (FDB or native CDC unavailable) or ``overlap`` (the
            checkpoint store sits inside a captured range).
    """

    def __init__(self, reason: str, message: str) -> None:
        """Store the ``pod_exit`` reason and the message."""
        super().__init__(message)
        self.reason = reason


class _StartStoppedError(Exception):
    """Shutdown was requested while pod start was retrying."""


def stream_spec(config: BridgeConfig) -> StreamSpec:
    """Return the one stream the old ``cdc``/``kafka`` keys configure.

    Args:
        config: Validated config.

    Returns:
        The stream, with no range when ``begin_key``/``end_key`` are omitted.
    """
    cdc = config.cdc
    key_range = (cdc.begin_key, cdc.end_key) if cdc.begin_key or cdc.end_key else None
    return StreamSpec(cdc.stream_name.encode("utf-8"), config.kafka.topic, key_range)


class _Retry:
    """Retries one pod-start step with the pipeline backoff until ``stop``."""

    def __init__(
        self, config: BridgeConfig, clock: Clock, stop: threading.Event
    ) -> None:
        self._pipeline = config.pipeline
        self._clock = clock
        self._stop = stop

    def __call__(
        self,
        what: str,
        step: Callable[[], _T],
        refuse: Callable[[Exception], bool] = lambda _: False,
    ) -> _T:
        backoff = self._pipeline.backoff_base_seconds
        while True:
            if self._stop.is_set():
                raise _StartStoppedError(what)
            try:
                return step()
            except Exception as exc:
                if refuse(exc):
                    raise
                logger.warning("Pod start: %s failed, retrying: %s", what, exc)
            self._clock.wait(self._stop, backoff)
            backoff = min(backoff * 1.5, self._pipeline.backoff_max_seconds)


def pod_start(
    config: BridgeConfig,
    *,
    clock: Clock,
    stop: threading.Event,
    open_client: Callable[[], FDBClient] | None = None,
    new_producer: Callable[[], MutationProducer] | None = None,
) -> "PodHandles | None":
    """Open the pod's per-process handles before any claim.

    Order: FDB open, overlap guard, sink ``cluster_id`` (on what becomes the first
    spare producer), store, stream registration, pod registration. Only the first
    two can refuse; every other step retries with the pipeline backoff, so a
    Kafka or FDB outage at boot delays the pod instead of crash-looping it.

    Args:
        config: Validated config.
        clock: Time source for backoff waits.
        stop: Set on SIGTERM; abandons start at the next retry.
        open_client: Builds an unopened FDB client; defaults to the configured one.
        new_producer: Builds a fresh non-transactional producer.

    Returns:
        The handles, or None if ``stop`` was set first.

    Raises:
        PodStartRefusedError: If FDB cannot be opened or the checkpoint store
            overlaps a captured range.
    """
    if open_client is None:
        open_client = partial(
            FDBClient,
            cluster_file=config.fdb.cluster_file,
            api_version=config.fdb.api_version,
        )
    if new_producer is None:
        new_producer = partial(MutationProducer, config.kafka.bootstrap_servers)
    spec = stream_spec(config)
    path = config.cdc.checkpoint_path
    try:
        client = open_client()
        client.open()
    except Exception as exc:
        raise PodStartRefusedError("fdb_open", f"FDB open failed: {exc}") from exc

    retry = _Retry(config, clock, stop)
    leases: Leases | None = None

    def overlap(exc: Exception) -> bool:
        return isinstance(exc, CheckpointOverlapError)

    try:
        try:
            captured = retry(
                "overlap guard", lambda: prepare_pod(client, path, [spec]), overlap
            )
        except CheckpointOverlapError as exc:
            raise PodStartRefusedError("overlap", str(exc)) from exc
        producers = [new_producer()]

        def fetch_cluster_id() -> str:
            producer = producers[0]
            if producer.fatal or producer.closed:
                _close_producer(producer)
                producers[0] = new_producer()
            return producers[0].cluster_id(config.pipeline.flush_timeout_seconds)

        cluster_id = retry("cluster_id", fetch_cluster_id)
        store = CheckpointStore(
            client,
            sink=SinkIdentity(cluster_id, spec.topic),
            path=path,
            timeout_s=config.cdc.checkpoint_timeout_seconds,
            retry_limit=config.cdc.checkpoint_retry_limit,
        )
        store.open(forbidden_ranges=captured)
        retry("stream registration", lambda: _register(client, spec))
        leases = Leases(store, pod_name=config.pod.name, clock=clock)
        retry("pod registration", leases.register_pod)
    except _StartStoppedError:
        if leases is not None:
            _clear_pod(leases)
        return None
    spare = SpareProducer(
        new_producer,
        spec.topic,
        config.pipeline.flush_timeout_seconds,
        clock,
        initial=producers[0],
    )
    return PodHandles(
        client=client,
        store=store,
        leases=leases,
        watcher=Watcher(leases, [spec.name]),
        spare=spare,
        new_producer=new_producer,
    )


def _register(client: FDBClient, spec: StreamSpec) -> None:
    try:
        register_streams(client, [spec])
    except CDCError as exc:
        # Deterministic: retrying cannot help. The tenure's checks block the stream.
        log_event(
            "stream_register_failed", level=logging.ERROR, stream=spec.name, error=exc
        )


def _clear_pod(leases: Leases) -> None:
    try:
        leases.clear_pod()
    except Exception:
        logger.warning("Clearing the pod keys failed", exc_info=True)


def _close_producer(producer: MutationProducer) -> None:
    try:
        producer.close(timeout=0)
    except Exception:
        logger.exception("Error closing producer")


class Handle(Protocol):
    """A started thread, as returned by a ``spawn`` function."""

    def is_alive(self) -> bool:
        """Return whether the target is still running."""
        ...

    def join(self, timeout: float | None = None) -> None:
        """Wait for the target to finish."""
        ...


Spawn = Callable[[str, Callable[[], None]], Handle]


def start_thread(name: str, target: Callable[[], None]) -> Handle:
    """Start ``target`` on a daemon thread, so exit never waits for it.

    Args:
        name: Thread name.
        target: Thread body.

    Returns:
        The started thread.
    """
    thread = threading.Thread(target=target, name=name, daemon=True)
    thread.start()
    return thread


@dataclass(frozen=True)
class PodHandles:
    """Per-process handles opened at pod start; shared by every tenure.

    Attributes:
        client: Open FDB client.
        store: Open checkpoint store bound to the cached sink identity.
        leases: This pod's lease transactions.
        watcher: Watcher over the configured streams.
        spare: Spare-producer keeper.
        new_producer: Builds a fresh producer for in-tenure rebuilds.
    """

    client: FDBClient
    store: CheckpointStore
    leases: Leases
    watcher: Watcher
    spare: SpareProducer
    new_producer: Callable[[], MutationProducer]


@dataclass(eq=False)
class _TenureSlot:
    done: threading.Event = field(default_factory=threading.Event)
    bridge: Bridge | None = None
    lease: Lease | None = None
    committed_at: float = 0.0
    outcome: TenureOutcome | None = None


class Pod:
    """Main-thread loop of one pod at M = 1: claim, run one tenure, cool down.

    ``step`` holds every decision and is driven directly by tests; ``run`` adds
    the renew, watcher and spare-keeper threads and the shutdown and pod-thread
    death paths.
    """

    def __init__(
        self,
        config: BridgeConfig,
        handles: PodHandles,
        *,
        clock: Clock,
        spawn: Spawn = start_thread,
        bridge_factory: Callable[..., Bridge] = Bridge,
    ) -> None:
        """Bind the loop to the pod's handles; starts nothing.

        Args:
            config: Validated config naming the one stream.
            handles: Handles from pod start.
            clock: Time source for every wait and deadline.
            spawn: Starts a named thread; tests run targets inline.
            bridge_factory: Builds each tenure's ``Bridge``.
        """
        self.config = config
        self.handles = handles
        self.clock = clock
        self._spawn = spawn
        self._bridge_factory = bridge_factory
        self.stream = stream_spec(config)
        self.renew = RenewDriver(handles.leases, clock)
        self.watch = WatchDriver(handles.watcher, clock, self._publish)
        self.wake = threading.Event()
        self._lock = threading.Lock()
        self._snapshot: WatchSnapshot | None = None
        self._seq = 0
        self._min_seq = 0
        self._slot: _TenureSlot | None = None
        self._stop_at: float | None = None
        self._fatal = False
        self._threads_stop = threading.Event()
        self._threads: list[Handle] = []
        self._cooldown = Cooldown()
        self._failing = FailingTracker(self.stream.name)
        self._unowned = UnownedTracker(self.stream.name)
        self._next_blocked_log: float | None = None
        self._next_gc = clock.monotonic() + POD_GC_PERIOD_S
        self._gc: Handle | None = None

    def _publish(self, snapshot: WatchSnapshot) -> None:
        with self._lock:
            self._snapshot = snapshot
            self._seq += 1
        self.wake.set()

    def request_stop(self) -> None:
        """Begin shutdown; safe from a signal handler. Later calls are ignored."""
        # No lock: a handler runs on the main thread, which may already hold it.
        if self._stop_at is None:
            self._stop_at = self.clock.monotonic()
        self.wake.set()

    def fail(self) -> None:
        """Mark a pod-level thread dead; ``run`` exits 1 without releasing."""
        self._fatal = True
        self.wake.set()

    @property
    def _shutdown_deadline(self) -> float | None:
        if self._stop_at is None:
            return None
        return self._stop_at + self.config.pipeline.shutdown_timeout_seconds

    def step(self) -> None:
        """Reap a finished tenure, then act on the latest watch read."""
        now = self.clock.monotonic()
        self._reap(now)
        with self._lock:
            snapshot, seq = self._snapshot, self._seq
        if snapshot is None or not snapshot.ok:
            return
        name = self.stream.name
        leading = self._slot is not None
        if name in snapshot.unreadable and not leading:
            if self._next_blocked_log is None or now >= self._next_blocked_log:
                self._next_blocked_log = now + BLOCKED_RECHECK_S
                log_event(
                    "stream_blocked",
                    level=logging.ERROR,
                    stream=name,
                    reason="unreadable_owner",
                    epoch=None,
                )
        elif name not in snapshot.unreadable:
            self._next_blocked_log = None
        claimable = snapshot.claimable.get(name)
        if (
            claimable is not None
            and not leading
            and seq >= self._min_seq
            and self._stop_at is None
            and self._cooldown.ready(now)
        ):
            slot = _TenureSlot()
            self._slot = slot
            self._spawn(
                f"tenure-{name.hex()}", lambda: self._run_tenure(slot, claimable)
            )
        self._unowned.update(claimable, leading=self._slot is not None, now=now)
        if snapshot.stale_pods and now >= self._next_gc:
            self._next_gc = now + POD_GC_PERIOD_S
            if self._gc is None or not self._gc.is_alive():
                stale = snapshot.stale_pods
                self._gc = self._spawn("pod-gc", lambda: self._collect(stale))

    def _reap(self, now: float) -> None:
        slot = self._slot
        if slot is None or not slot.done.is_set():
            return
        self._slot = None
        # A read taken before the tenure ended may predate its release.
        with self._lock:
            self._min_seq = self._seq + 1
        outcome = slot.outcome
        if outcome is None:
            return
        self._cooldown.record(outcome, tenure_s=now - slot.committed_at, now=now)
        if outcome.failed:
            self._failing.record(now)
        if outcome.reason == "unreadable_owner":
            # The Bridge already logged this transition.
            self._next_blocked_log = now + BLOCKED_RECHECK_S

    def _collect(self, stale: tuple[bytes, ...]) -> None:
        try:
            self.handles.leases.gc_pods(stale)
        except Exception:
            logger.warning("Pod GC failed", exc_info=True)

    def _run_tenure(self, slot: _TenureSlot, seen: LeaseValue) -> None:
        try:
            if self._stop_at is None:
                self._take(slot, seen)
        finally:
            slot.done.set()
            self.wake.set()

    def _take(self, slot: _TenureSlot, seen: LeaseValue) -> None:
        leases, name = self.handles.leases, self.stream.name
        log_event("claim_start", stream=name, mono=time.monotonic())
        claimed = leases.claim(name, seen)
        if claimed is None:
            return
        lease = claimed.lease
        slot.lease = lease
        slot.committed_at = self.clock.monotonic()
        log_event(
            "claim_commit",
            stream=name,
            epoch=lease.epoch,
            owner=lease.owner_id.hex(),
            mono=time.monotonic(),
        )
        tenure = Tenure(lease, threading.Event(), claimed.started)
        try:
            bridge = self._bridge_factory(
                tenure,
                self.stream,
                self.config,
                client=self.handles.client,
                store=self.handles.store,
                leases=leases,
                producer=self.handles.spare.take(),
                producer_factory=self.handles.new_producer,
                clock=self.clock,
            )
            self.renew.add(tenure, bridge.signal_lost)
            # Under the lock that _die and _shutdown read the slot with, so one
            # side always sees the other.
            with self._lock:
                slot.bridge = bridge
                fatal, deadline = self._fatal, self._shutdown_deadline
            if fatal:
                bridge.signal_lost("pod_thread_died")
            elif deadline is not None:
                bridge.request_release("shutdown", deadline)
            slot.outcome = bridge.run()
        except BaseException as exc:
            slot.outcome = self._runtime_failure(slot, tenure, exc)
        finally:
            self.renew.remove(lease)

    def _runtime_failure(
        self, slot: _TenureSlot, tenure: Tenure, exc: BaseException
    ) -> TenureOutcome:
        lease = tenure.lease
        logger.error("Tenure for %r failed", lease.stream_name, exc_info=exc)
        now = self.clock.monotonic()
        overdue = now - tenure.last_ok_start > SELF_DROP_S
        if tenure.lost.is_set() or overdue:
            reason = "self_drop" if overdue else "lease_lost"
            log_event(
                "stream_dropped",
                level=logging.WARNING,
                stream=lease.stream_name,
                reason=reason,
                epoch=lease.epoch,
            )
            return TenureOutcome("dropped", reason, failed=True)
        # A parked consume or queued records must not outlive the release.
        if slot.bridge is not None:
            slot.bridge.signal_lost("runtime_failure")
        return release_or_classify(
            self.handles.leases,
            lease,
            "runtime_failure",
            failed=True,
            tenure_ms=round((now - slot.committed_at) * 1000),
            error=exc,
        )

    def run(self) -> int:
        """Start the pod threads and run the loop until shutdown or a thread dies.

        Returns:
            0 after a shutdown (whatever each stream's outcome), 1 after a
            pod-level thread died.
        """
        leases = self.handles.leases
        log_event(
            "pod_start",
            pod=leases.pod_name,
            instance=leases.instance_id.hex(),
            streams=1,
        )
        stop = self._threads_stop
        self._threads = [
            self._spawn(
                "renew",
                self._guard(
                    "renew",
                    lambda: run_fixed_rate(
                        self.clock, RENEW_PERIOD_S, stop, self.renew.tick
                    ),
                ),
            ),
            self._spawn(
                "watcher",
                self._guard(
                    "watcher",
                    lambda: run_fixed_rate(
                        self.clock, WATCH_PERIOD_S, stop, self.watch.tick
                    ),
                ),
            ),
            self._spawn("spare", self._keep_spare),
        ]
        try:
            while True:
                self.wake.clear()
                if self._fatal:
                    return self._die()
                if self._stop_at is not None:
                    return self._shutdown()
                self.step()
                self.clock.wait(self.wake, WATCH_PERIOD_S)
        except Exception as exc:
            log_event(
                "pod_thread_died",
                level=logging.ERROR,
                exc_info=True,
                thread="pod",
                error=exc,
            )
            return self._die()

    def _guard(self, name: str, body: Callable[[], None]) -> Callable[[], None]:
        def guarded() -> None:
            try:
                body()
            except BaseException as exc:
                log_event(
                    "pod_thread_died",
                    level=logging.ERROR,
                    exc_info=True,
                    thread=name,
                    error=exc,
                )
                self.fail()

        return guarded

    def _keep_spare(self) -> None:
        # Not pod-critical: without a spare each claim builds its own producer.
        try:
            self.handles.spare.run(self._threads_stop)
        except Exception:
            logger.exception("Spare producer keeper died")

    def _stop_threads(self) -> None:
        self._threads_stop.set()
        self.handles.spare.wake.set()
        for thread in self._threads:
            thread.join(THREAD_JOIN_S)

    def _die(self) -> int:
        """Stop consuming at once and exit 1; no release, so the leases go stale."""
        self._threads_stop.set()
        with self._lock:
            slot = self._slot
        if slot is not None and slot.bridge is not None:
            slot.bridge.signal_lost("pod_thread_died")
        log_event("pod_exit", level=logging.ERROR, code=1, reason="thread_died")
        return 1

    def _shutdown(self) -> int:
        """Release the led stream within the budget, then clear the pod keys."""
        deadline = self._shutdown_deadline
        assert deadline is not None
        with self._lock:
            slot = self._slot
            bridge = None if slot is None else slot.bridge
        if bridge is not None:
            bridge.request_release("shutdown", deadline)
        if slot is not None:
            while not slot.done.is_set():
                if self._fatal:
                    return self._die()
                remaining = deadline - self.clock.monotonic()
                if remaining <= 0:
                    break
                self.clock.wait(slot.done, min(remaining, WATCH_PERIOD_S))
            if not slot.done.is_set():
                if slot.bridge is not None:
                    slot.bridge.signal_lost("budget_overrun")
                log_event(
                    "stream_dropped",
                    level=logging.WARNING,
                    stream=self.stream.name,
                    reason="budget_overrun",
                    epoch=None if slot.lease is None else slot.lease.epoch,
                )
        # Renew stops first: a later tick would recreate the cleared heartbeat.
        self._stop_threads()
        _clear_pod(self.handles.leases)
        self.handles.spare.close()
        log_event("pod_exit", code=0, reason="shutdown")
        return 0
