"""Virtual clock for driving real threads deterministically.

``sleep`` and ``wait`` park the calling thread until virtual time reaches its
deadline (or, for ``wait``, its event is set). The test thread calls ``settle(n)``
to block until ``n`` threads are parked, then ``advance(dt)``, which moves time
deadline by deadline and, after each wake, blocks until every woken thread has
parked again or exited. So a woken thread's work up to its next clock call happens
before the next deadline fires.

Precondition: threads under test block only in clock calls (or briefly on locks).
A thread that blocks anywhere else stalls ``settle``/``advance``; both fail after a
real-time guard and dump all thread stacks.
"""

import faulthandler
import sys
import threading
import time
from dataclasses import dataclass

# Event.set() cannot notify our Condition, so event waiters poll at this period.
_EVENT_POLL_S = 0.002


@dataclass(eq=False)
class _Parked:
    deadline: float
    event: threading.Event | None
    thread: threading.Thread

    def released(self, now: float) -> bool:
        return now >= self.deadline or (self.event is not None and self.event.is_set())


class SimClock:
    """``Clock`` whose time moves only on ``advance``."""

    def __init__(self, start: float = 1000.0) -> None:
        self.start = start
        self._now = start
        self._cond = threading.Condition()
        self._parked: list[_Parked] = []

    def monotonic(self) -> float:
        with self._cond:
            return self._now

    def sleep(self, seconds: float) -> None:
        self._park(seconds, None)

    def wait(self, event: threading.Event, timeout: float) -> bool:
        if not event.is_set():
            self._park(timeout, event)
        return event.is_set()

    def _park(self, timeout: float, event: threading.Event | None) -> None:
        if timeout <= 0:
            return
        with self._cond:
            entry = _Parked(self._now + timeout, event, threading.current_thread())
            self._parked.append(entry)
            self._cond.notify_all()
            try:
                while not entry.released(self._now):
                    self._cond.wait(_EVENT_POLL_S if event is not None else None)
            finally:
                self._parked.remove(entry)
                self._cond.notify_all()

    def _parked_count(self) -> int:
        return sum(1 for p in self._parked if not p.released(self._now))

    def settle(self, n: int, timeout: float = 5.0) -> None:
        """Block until at least ``n`` threads are parked on this clock.

        Raises:
            AssertionError: If that does not happen within ``timeout`` real seconds.
        """
        guard = time.monotonic() + timeout
        with self._cond:
            while self._parked_count() < n:
                remaining = guard - time.monotonic()
                if remaining <= 0:
                    _dump()
                    raise AssertionError(
                        f"expected {n} parked thread(s), {self._parked_count()} parked"
                    )
                self._cond.wait(min(remaining, _EVENT_POLL_S))

    def advance(self, seconds: float, timeout: float = 5.0) -> None:
        """Move time forward, waking parked threads in deadline order.

        Raises:
            AssertionError: If a woken thread neither parks again nor exits within
                ``timeout`` real seconds.
        """
        with self._cond:
            target = self._now + seconds
            while True:
                due = [p.deadline for p in self._parked if p.deadline <= target]
                self._now = max(self._now, min(due)) if due else target
                woken = [p.thread for p in self._parked if p.released(self._now)]
                self._cond.notify_all()
                self._await_quiescent(woken, timeout)
                if not due:
                    return

    def _await_quiescent(self, threads: list[threading.Thread], timeout: float) -> None:
        guard = time.monotonic() + timeout
        for thread in threads:
            while thread.is_alive() and not any(
                p.thread is thread and not p.released(self._now) for p in self._parked
            ):
                if time.monotonic() >= guard:
                    _dump()
                    raise AssertionError(f"{thread.name} did not park again or exit")
                self._cond.wait(_EVENT_POLL_S)


def _dump() -> None:
    faulthandler.dump_traceback(file=sys.stderr, all_threads=True)
