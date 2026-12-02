import threading

import pytest

from tests.sim_clock import SimClock


def _start(target: object) -> threading.Thread:
    thread = threading.Thread(target=target, daemon=True)  # type: ignore[arg-type]
    thread.start()
    return thread


def test_sleep_parks_until_virtual_time_reaches_the_deadline() -> None:
    clock = SimClock(start=100.0)
    woke: list[float] = []
    thread = _start(lambda: (clock.sleep(2.0), woke.append(clock.monotonic())))

    clock.settle(1)
    clock.advance(1.5)
    clock.settle(1)
    assert woke == []
    clock.advance(0.5)
    thread.join(5)
    assert woke == [102.0]


def test_advance_wakes_sleepers_in_deadline_order_at_their_deadline() -> None:
    clock = SimClock()
    woke: list[tuple[str, float]] = []
    lock = threading.Lock()

    def sleeper(name: str, seconds: float) -> None:
        clock.sleep(seconds)
        with lock:
            woke.append((name, clock.monotonic()))

    threads = [_start(lambda n=n, s=s: sleeper(n, s)) for n, s in [("b", 2), ("a", 1)]]
    clock.settle(2)
    clock.advance(3)
    for thread in threads:
        thread.join(5)
    assert woke == [("a", clock.start + 1), ("b", clock.start + 2)]
    assert clock.monotonic() == clock.start + 3


def test_wait_returns_true_as_soon_as_the_event_is_set() -> None:
    clock = SimClock()
    event = threading.Event()
    result: list[bool] = []
    thread = _start(lambda: result.append(clock.wait(event, 10.0)))

    clock.settle(1)
    event.set()
    thread.join(5)
    assert result == [True]
    assert clock.monotonic() == clock.start


def test_wait_times_out_on_virtual_time() -> None:
    clock = SimClock()
    event = threading.Event()
    result: list[bool] = []
    thread = _start(lambda: result.append(clock.wait(event, 1.0)))

    clock.settle(1)
    clock.advance(1.0)
    thread.join(5)
    assert result == [False]


def test_non_positive_waits_do_not_park() -> None:
    clock = SimClock()
    clock.sleep(0)
    assert clock.wait(threading.Event(), -1.0) is False
    event = threading.Event()
    event.set()
    assert clock.wait(event, 5.0) is True


def test_settle_fails_when_threads_never_park() -> None:
    clock = SimClock()
    with pytest.raises(AssertionError, match="1 parked"):
        clock.settle(1, timeout=0.05)


def test_advance_fails_when_a_woken_thread_blocks_outside_the_clock() -> None:
    clock = SimClock()
    gate = threading.Event()
    thread = _start(lambda: (clock.sleep(1.0), gate.wait()))
    clock.settle(1)
    with pytest.raises(AssertionError, match="did not park again"):
        clock.advance(1.0, timeout=0.05)
    gate.set()
    thread.join(5)
