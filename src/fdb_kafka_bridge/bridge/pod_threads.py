"""Bodies of the pod's renew, watcher and spare-producer threads.

Each body is a ``tick()`` the thread runs under ``run_fixed_rate``; tests call the
ticks directly. No asyncio: every wait goes through the injected ``Clock``.
"""

import logging
import math
import threading
from collections.abc import Callable
from dataclasses import dataclass, field

from fdb_kafka_bridge.bridge.events import log_event
from fdb_kafka_bridge.bridge.tenure import Tenure
from fdb_kafka_bridge.cdc.lease import (
    RENEW_PERIOD_S,
    SELF_DROP_S,
    Clock,
    Lease,
    Leases,
    LeaseValue,
    Watcher,
)
from fdb_kafka_bridge.kafka.producer import MutationProducer

logger = logging.getLogger(__name__)

RENEW_LATE_MS = round((SELF_DROP_S - RENEW_PERIOD_S) * 1000)
STATS_PERIOD_S = 60.0
SPARE_PREWARM_S = 60.0
SPARE_RETRY_S = 1.0
WATCH_FAILED_LOG_S = 10.0


def run_fixed_rate(
    clock: Clock, period: float, stop: threading.Event, tick: Callable[[], None]
) -> None:
    """Call ``tick`` every ``period`` seconds, start to start, until ``stop``.

    A tick that overruns skips the periods it missed rather than queueing them.

    Args:
        clock: Time source.
        period: Seconds between tick starts.
        stop: Ends the loop; checked before every tick and wakes the wait.
        tick: One unit of work.
    """
    scheduled = clock.monotonic()
    while not stop.is_set():
        tick()
        end = clock.monotonic()
        scheduled += period
        if end >= scheduled:
            scheduled += (math.floor((end - scheduled) / period) + 1) * period
        clock.wait(stop, scheduled - end)


@dataclass(eq=False)
class _Held:
    tenure: Tenure
    on_lost: Callable[[str], None]


class RenewDriver:
    """Renews every held lease and the pod heartbeat once per tick.

    A lease that is lost, unreadable or past its self-drop deadline is signalled
    once and leaves the renew map, so a later successful renew never revives it.
    Thread-safe: tenure threads ``add``/``remove`` while the renew thread ticks.
    """

    def __init__(self, leases: Leases, clock: Clock) -> None:
        """Bind to the pod's lease transactions.

        Args:
            leases: The pod's lease library.
            clock: Time source.
        """
        self._leases = leases
        self._clock = clock
        self._lock = threading.Lock()
        self._held: dict[Lease, _Held] = {}
        self._last_started: float | None = None
        self._stats_since = clock.monotonic()
        self._ticks = 0
        self._failed = 0
        self._max_gap_ms = 0

    def add(self, tenure: Tenure, on_lost: Callable[[str], None]) -> None:
        """Start renewing a freshly claimed tenure.

        Args:
            tenure: The claimed tenure; its ``last_ok_start`` is written only here.
            on_lost: Called once, from the renew thread, with ``lease_lost``,
                ``unreadable`` or ``self_drop``.
        """
        with self._lock:
            self._held[tenure.lease] = _Held(tenure, on_lost)

    def remove(self, lease: Lease) -> None:
        """Stop renewing ``lease``; a no-op if it already left the map."""
        with self._lock:
            self._held.pop(lease, None)

    def leading(self) -> set[Lease]:
        """Return the leases currently renewed."""
        with self._lock:
            return set(self._held)

    def _signal(self, lease: Lease, reason: str) -> None:
        with self._lock:
            held = self._held.pop(lease, None)
        if held is not None:
            held.on_lost(reason)

    def tick(self) -> None:
        """Run one renew transaction and act on its outcome."""
        now = self._clock.monotonic()
        with self._lock:
            snapshot = {
                lease: held.tenure.last_ok_start for lease, held in self._held.items()
            }
        for lease, last_ok_start in list(snapshot.items()):
            if now - last_ok_start > SELF_DROP_S:
                del snapshot[lease]
                self._signal(lease, "self_drop")
        result = self._leases.renew(snapshot)
        for lease in result.expired:
            self._signal(lease, "self_drop")
        for lease in result.lost:
            self._signal(lease, "lease_lost")
        for lease in result.unreadable:
            self._signal(lease, "unreadable")
        if result.started is not None:
            with self._lock:
                for lease in result.renewed:
                    held = self._held.get(lease)
                    if held is not None:
                        held.tenure.last_ok_start = result.started
        self._record(result.started)

    def _record(self, started: float | None) -> None:
        self._ticks += 1
        if started is None:
            self._failed += 1
        else:
            if self._last_started is not None:
                # Whole ms, so float noise on an exact 600 ms gap never warns.
                gap_ms = round((started - self._last_started) * 1000)
                self._max_gap_ms = max(self._max_gap_ms, gap_ms)
                if gap_ms > RENEW_LATE_MS:
                    log_event("renew_late", level=logging.WARNING, gap_ms=gap_ms)
            self._last_started = started
        now = self._clock.monotonic()
        if now - self._stats_since >= STATS_PERIOD_S:
            late = self._max_gap_ms > RENEW_LATE_MS
            log_event(
                "renew_stats",
                level=logging.WARNING if late else logging.INFO,
                ticks=self._ticks,
                failed=self._failed,
                max_lateness_ms=self._max_gap_ms,
                interval_ms=round((now - self._stats_since) * 1000),
            )
            self._stats_since = now
            self._ticks = self._failed = 0
            self._max_gap_ms = 0


@dataclass(frozen=True)
class WatchSnapshot:
    """One watch read, as published to the ``Pod`` loop.

    Attributes:
        ok: Whether the read succeeded; nothing is claimable after a failure.
        claimable: Claimable streams, each with the value to claim against.
        unreadable: Streams whose owner record cannot be decoded.
        stale_pods: Pods due for garbage collection.
    """

    ok: bool
    claimable: dict[bytes, LeaseValue] = field(default_factory=dict)
    unreadable: frozenset[bytes] = frozenset()
    stale_pods: tuple[bytes, ...] = ()


class WatchDriver:
    """Polls the watcher and publishes each read; the only user of ``Watcher``."""

    def __init__(
        self,
        watcher: Watcher,
        clock: Clock,
        publish: Callable[[WatchSnapshot], None],
    ) -> None:
        """Bind the watcher to the loop's publish hook.

        Args:
            watcher: The pod's watcher (not thread-safe; only this driver uses it).
            clock: Time source.
            publish: Receives every snapshot.
        """
        self._watcher = watcher
        self._clock = clock
        self._publish = publish
        self._failures = 0
        self._next_log = float("-inf")

    def tick(self) -> None:
        """Run one watch read and publish it."""
        if not self._watcher.poll():
            self._failures += 1
            now = self._clock.monotonic()
            if now >= self._next_log:
                self._next_log = now + WATCH_FAILED_LOG_S
                logger.warning("Watch read failed (%d in a row)", self._failures)
            self._publish(WatchSnapshot(ok=False))
            return
        self._failures = 0
        self._publish(
            WatchSnapshot(
                ok=True,
                claimable=self._watcher.claimable(),
                unreadable=self._watcher.unreadable(),
                stale_pods=tuple(self._watcher.stale_pods()),
            )
        )


class SpareProducer:
    """Keeps one pre-warmed producer ready for the next claim.

    A spare is never reused across tenures: ``take`` hands it over and the keeper
    builds a replacement. Losing the keeper costs takeover latency, not safety.
    """

    def __init__(
        self,
        build: Callable[[], MutationProducer],
        topic: str,
        timeout: float,
        clock: Clock,
        initial: MutationProducer | None = None,
    ) -> None:
        """Configure the keeper; nothing is built until ``tick``.

        Args:
            build: Builds a fresh producer.
            topic: Topic whose metadata each spare pre-warms.
            timeout: Metadata request timeout in seconds.
            clock: Time source.
            initial: An already built producer to hold as the first spare.
        """
        self._build = build
        self._topic = topic
        self._timeout = timeout
        self._clock = clock
        self._lock = threading.Lock()
        self._spare = initial
        self._closed = False
        self._next_prewarm = float("-inf")
        self.wake = threading.Event()

    def take(self) -> MutationProducer | None:
        """Hand over the spare, or None if none is ready; wakes the keeper."""
        with self._lock:
            spare, self._spare = self._spare, None
        self.wake.set()
        if spare is not None and (spare.fatal or spare.closed):
            _close_quietly(spare)
            return None
        return spare

    def tick(self) -> None:
        """Build a missing spare, or re-prewarm the held one when due."""
        with self._lock:
            spare = self._spare
        now = self._clock.monotonic()
        try:
            if spare is None:
                spare = self._build()
                try:
                    spare.prewarm(self._topic, self._timeout)
                except BaseException:
                    _close_quietly(spare)
                    raise
                with self._lock:
                    closed = self._closed
                    if not closed:
                        self._spare = spare
                if closed:
                    _close_quietly(spare)
            elif now >= self._next_prewarm:
                spare.prewarm(self._topic, self._timeout)
            else:
                return
            self._next_prewarm = now + SPARE_PREWARM_S
        except Exception as exc:
            logger.warning("Spare producer not ready: %s", exc)

    def run(self, stop: threading.Event) -> None:
        """Keeper thread body: tick when woken or every second until ``stop``.

        Args:
            stop: Ends the loop; set ``wake`` too so it notices at once.
        """
        while not stop.is_set():
            self.wake.clear()
            self.tick()
            self._clock.wait(self.wake, SPARE_RETRY_S)

    def close(self) -> None:
        """Close the held spare without flushing; later builds are discarded."""
        with self._lock:
            spare, self._spare = self._spare, None
            self._closed = True
        if spare is not None:
            _close_quietly(spare)


def _close_quietly(producer: MutationProducer) -> None:
    try:
        producer.close(timeout=0)
    except Exception:
        logger.exception("Error closing spare producer")
